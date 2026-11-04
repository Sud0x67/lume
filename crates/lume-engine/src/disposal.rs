//! Savepoint release under the owning writer's maintenance lease, or an offline
//! writer lease. Source/output data and the latest durable decision are retained.
use crate::{
    checkpoint::{self, Kind, Lineage},
    columnar::arrow_error,
    maintenance_log::{self, Candidate, Intent, Receipt},
    retention,
    sink::PreparedSink,
    storage,
};
use lume_application::*;
use lume_core::*;
use std::{
    collections::BTreeSet,
    ffi::OsString,
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Weak},
};
struct Handle {
    lineage: Weak<Lineage>,
    directory: String,
}
impl CheckpointMaintenance for Handle {
    fn lineage(&self) -> &str {
        &self.directory
    }
    fn dispose(&self, location: &str, key: &str) -> Result<SavepointDisposal> {
        let (directory, target) = target(location)?;
        if directory.to_string_lossy() != self.directory {
            return Err(Error::new(
                ErrorCode::Conflict,
                "maintenance handle belongs to another checkpoint lineage",
            ));
        }
        if let Some(receipt) = completed(&directory, &target, key)? {
            if let Some(lineage) = self.lineage.upgrade()
                && let Ok(_guard) = lineage.maintenance.try_lock()
            {
                cleanup_completed(&directory, key);
            }
            return Ok(receipt);
        }
        if let Some(lineage) = self.lineage.upgrade() {
            let _guard = lineage.maintenance.lock().map_err(|_| {
                Error::new(ErrorCode::Internal, "checkpoint maintenance lock poisoned")
            })?;
            dispose_locked(&directory, &target, key)
        } else {
            dispose(location, key)
        }
    }
}
pub fn handle(lineage: &Arc<Lineage>) -> Result<Arc<dyn CheckpointMaintenance>> {
    Ok(Arc::new(Handle {
        lineage: Arc::downgrade(lineage),
        directory: fs::canonicalize(&lineage.directory)
            .map_err(arrow_error)?
            .to_string_lossy()
            .into_owned(),
    }))
}
fn target(location: &str) -> Result<(PathBuf, String)> {
    let p = Path::new(location);
    let name = p
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| Error::validation("savepoint path has no manifest name"))?;
    if retention::manifest_id(name).is_none() {
        return Err(Error::validation(
            "disposal requires a canonical checkpoint manifest name",
        ));
    }
    let parent = p
        .parent()
        .ok_or_else(|| Error::validation("savepoint has no lineage"))?;
    let directory = fs::canonicalize(parent).map_err(arrow_error)?;
    Ok((directory, name.into()))
}
pub fn lineage(location: &str, allowed_roots: &[String]) -> Result<String> {
    let (directory, _) = target(location)?;
    for root in allowed_roots {
        if let Ok(root) = fs::canonicalize(root)
            && directory.starts_with(root)
        {
            return Ok(directory.to_string_lossy().into_owned());
        }
    }
    Err(Error::new(
        ErrorCode::Conflict,
        "savepoint is outside managed or restored checkpoint lineages",
    ))
}
pub fn dispose(location: &str, key: &str) -> Result<SavepointDisposal> {
    maintenance_log::validate_key(key)?;
    let (directory, target) = target(location)?;
    if let Some(receipt) = completed(&directory, &target, key)? {
        // Reading an immutable completed fact needs no writer ownership. Any
        // optional scratch cleanup still requires the exclusive writer lease.
        if let Ok(_lineage) = Lineage::acquire_for_disposal(&directory) {
            cleanup_completed(&directory, key);
        }
        return Ok(receipt);
    }
    let _lineage = Lineage::acquire_for_disposal(&directory)?;
    dispose_locked(&directory, &target, key)
}
fn protected_inputs(
    directory: &Path,
    snapshot: &checkpoint::Snapshot,
) -> Result<BTreeSet<OsString>> {
    let mut refs = BTreeSet::new();
    for (_, state) in snapshot.source_states() {
        for f in &state.files {
            retention::protect(directory, &f.path, &mut refs)?;
        }
    }
    for f in &snapshot.state.output_files {
        retention::protect(directory, f, &mut refs)?;
    }
    if let Some(PreparedSink::File(f)) = &snapshot.prepared_sink {
        retention::protect(directory, &f.pending, &mut refs)?;
        retention::protect(directory, &f.published, &mut refs)?;
    }
    Ok(refs)
}
fn retained(directory: &Path) -> Result<BTreeSet<OsString>> {
    let mut refs = BTreeSet::new();
    for (path, _, _) in retention::snapshots(directory)? {
        let snapshot = checkpoint::read(&path.to_string_lossy())?;
        if let Some(joined) = &snapshot.join_state {
            retention::protect(directory, &joined.state.path, &mut refs)?;
        }
        if let Some(state) = &snapshot.disk_state {
            retention::protect(directory, &state.path, &mut refs)?;
        }
        if let Some(PreparedSink::Kafka(k)) = &snapshot.prepared_sink {
            retention::protect(directory, &k.journal, &mut refs)?;
        }
        refs.extend(protected_inputs(directory, &snapshot)?);
    }
    for (_, intent) in maintenance_log::intents(directory)? {
        refs.extend(intent.protected.into_iter().map(OsString::from));
    }
    Ok(refs)
}
fn completed(directory: &Path, target: &str, key: &str) -> Result<Option<SavepointDisposal>> {
    maintenance_log::validate_key(key)?;
    let hash = storage::hash_bytes(key.as_bytes());
    let intent_path = directory.join(format!("savepoint-disposal-{hash}.intent.json"));
    let complete_path = directory.join(format!("savepoint-disposal-{hash}.complete.json"));
    if !intent_path.try_exists().map_err(arrow_error)? {
        if complete_path.try_exists().map_err(arrow_error)? {
            return Err(Error::validation("disposal receipt has no intent"));
        }
        return Ok(None);
    }
    let intent: Intent = maintenance_log::read(&intent_path)?;
    intent.validate(directory, &hash)?;
    if intent.key != key || intent.target != target {
        return Err(Error::new(
            ErrorCode::Conflict,
            "disposal key was already bound to another savepoint",
        ));
    }
    if !complete_path.try_exists().map_err(arrow_error)? {
        return Ok(None);
    }
    let intent_sha256 = maintenance_log::digest(&intent)?;
    let point = directory.join(target);
    let receipt: Receipt = maintenance_log::read(&complete_path)?;
    if receipt.intent_sha256 != intent_sha256
        || receipt.key != key
        || receipt.location != point.to_string_lossy()
        || receipt.checkpoint_id != intent.checkpoint_id
        || receipt.completed_at == 0
        || receipt.retained_files.iter().collect::<BTreeSet<_>>().len()
            != receipt.retained_files.len()
        || receipt
            .retained_files
            .iter()
            .any(|n| !intent.candidates.iter().any(|c| &c.name == n))
        || receipt.reclaimed_files
            != 1 + intent
                .candidates
                .iter()
                .filter(|c| !receipt.retained_files.contains(&c.name))
                .count() as u64
        || receipt.reclaimed_bytes
            != intent
                .candidates
                .iter()
                .filter(|c| !receipt.retained_files.contains(&c.name))
                .fold(intent.manifest_bytes, |b, c| b.saturating_add(c.bytes))
    {
        return Err(Error::validation(
            "disposal receipt differs from original intent",
        ));
    }
    // A publisher may have died after linking the completed receipt.
    retention::sync(directory)?;
    Ok(Some(receipt.into()))
}
fn cleanup_completed(directory: &Path, key: &str) {
    if let Ok(refs) = retained(directory) {
        let _ =
            maintenance_log::clear_pending(directory, &storage::hash_bytes(key.as_bytes()), &refs);
    }
}
fn dispose_locked(directory: &Path, target: &str, key: &str) -> Result<SavepointDisposal> {
    maintenance_log::validate_key(key)?;
    let hash = storage::hash_bytes(key.as_bytes());
    let intent_path = directory.join(format!("savepoint-disposal-{hash}.intent.json"));
    let complete_path = directory.join(format!("savepoint-disposal-{hash}.complete.json"));
    let point = directory.join(target);
    let intent = if intent_path.try_exists().map_err(arrow_error)? {
        let intent: Intent = maintenance_log::read(&intent_path)?;
        intent.validate(directory, &hash)?;
        if intent.target != target || intent.key != key {
            return Err(Error::new(
                ErrorCode::Conflict,
                "disposal key was already bound to another savepoint",
            ));
        }
        intent
    } else {
        if complete_path.try_exists().map_err(arrow_error)? {
            return Err(Error::validation("disposal receipt has no intent"));
        }
        if maintenance_log::intents(directory)?.len() >= 4096 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "savepoint disposal journal capacity reached",
            ));
        }
        let all = retention::snapshots(directory)?;
        let (_, id, kind) = all.iter().find(|(p, _, _)| p == &point).ok_or_else(|| {
            Error::new(
                ErrorCode::NotFound,
                "savepoint manifest does not exist; retry using its original disposal key",
            )
        })?;
        if all.last().map(|(_, n, _)| n) == Some(id) {
            return Err(Error::new(
                ErrorCode::Conflict,
                "the latest recovery decision cannot be disposed",
            ));
        }
        let kind = match kind {
            Kind::Savepoint => "savepoint",
            Kind::Stop => "stop",
            _ => {
                return Err(Error::validation(
                    "only manual Savepoint and Stop manifests can be disposed",
                ));
            }
        };
        let snapshot = checkpoint::read(&point.to_string_lossy())?;
        let mut candidates = vec![];
        for (path, expected) in snapshot
            .disk_state
            .as_ref()
            .map(|s| (&s.path, &s.sha256))
            .into_iter()
            .chain(
                snapshot
                    .join_state
                    .as_ref()
                    .map(|j| (&j.state.path, &j.state.sha256)),
            )
            .chain(match &snapshot.prepared_sink {
                Some(PreparedSink::Kafka(k)) => Some((&k.journal, &k.sha256)),
                _ => None,
            })
        {
            let path = Path::new(path);
            if path
                .parent()
                .is_some_and(|p| fs::canonicalize(p).ok().as_deref() == Some(directory))
            {
                let name = path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .ok_or_else(|| Error::validation("invalid recovery file name"))?;
                if !maintenance_log::recovery_file(name)
                    || !name.ends_with(&format!("-{expected}.jsonl"))
                {
                    return Err(Error::validation(
                        "manual disposal refuses recovery data outside its owned namespace",
                    ));
                }
                match fs::symlink_metadata(path) {
                    Ok(meta) => {
                        if !meta.is_file() {
                            return Err(Error::validation(
                                "disposal refuses non-regular recovery files",
                            ));
                        }
                        if storage::hash_file(path)? != *expected {
                            return Err(Error::validation(
                                "disposal recovery data checksum mismatch",
                            ));
                        }
                        candidates.push(Candidate {
                            name: name.into(),
                            sha256: expected.clone(),
                            bytes: meta.len(),
                        });
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(arrow_error(e)),
                }
            }
        }
        let protected = protected_inputs(directory, &snapshot)?
            .into_iter()
            .map(|n| n.to_string_lossy().into_owned())
            .collect();
        let intent = Intent {
            key: key.into(),
            directory: directory.to_string_lossy().into_owned(),
            target: target.into(),
            checkpoint_id: *id,
            manifest_sha256: storage::hash_file(&point)?,
            manifest_bytes: fs::metadata(&point).map_err(arrow_error)?.len(),
            kind: kind.into(),
            candidates,
            protected,
        };
        intent.validate(directory, &hash)?;
        maintenance_log::write(&intent_path, &intent)?;
        intent
    };
    // A prior publisher may have died after linking the intent but before its
    // directory sync. Make that authorization durable before any unlink.
    retention::sync(directory)?;
    let intent_sha256 = maintenance_log::digest(&intent)?;
    if let Some(receipt) = completed(directory, target, key)? {
        cleanup_completed(directory, key);
        return Ok(receipt);
    }
    let all = retention::snapshots(directory)?;
    // Revalidate the cut even when resuming an intent. Never remove the highest ID.
    if all
        .last()
        .is_none_or(|(_, id, _)| *id <= intent.checkpoint_id)
    {
        return Err(Error::new(
            ErrorCode::Conflict,
            "disposal requires a newer durable recovery decision",
        ));
    }
    if point.try_exists().map_err(arrow_error)? {
        if !fs::symlink_metadata(&point).map_err(arrow_error)?.is_file()
            || storage::hash_file(&point)? != intent.manifest_sha256
        {
            return Err(Error::validation("savepoint changed after disposal intent"));
        }
        fs::remove_file(&point).map_err(arrow_error)?;
    }
    // Also run after a crash/retry where unlink happened before directory fsync.
    retention::sync(directory)?;
    let refs = retained(directory)?;
    let mut receipt = Receipt {
        intent_sha256,
        key: key.into(),
        location: point.to_string_lossy().into_owned(),
        checkpoint_id: intent.checkpoint_id,
        completed_at: 0,
        reclaimed_files: 1,
        reclaimed_bytes: intent.manifest_bytes,
        retained_files: vec![],
    };
    for c in &intent.candidates {
        if refs.contains(&OsString::from(&c.name)) {
            receipt.retained_files.push(c.name.clone());
            continue;
        }
        let path = directory.join(&c.name);
        match fs::symlink_metadata(&path) {
            Ok(meta) => {
                if !meta.is_file()
                    || meta.len() != c.bytes
                    || storage::hash_file(&path)? != c.sha256
                {
                    return Err(Error::validation(
                        "recovery file changed during savepoint disposal",
                    ));
                }
                fs::remove_file(&path).map_err(arrow_error)?;
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(arrow_error(e)),
        }
        receipt.reclaimed_files += 1;
        receipt.reclaimed_bytes = receipt.reclaimed_bytes.saturating_add(c.bytes);
    }
    retention::sync(directory)?;
    receipt.completed_at = storage::now();
    maintenance_log::write(&complete_path, &receipt)?;
    let _ = maintenance_log::clear_pending(directory, &hash, &refs);
    Ok(receipt.into())
}
pub fn disposed(context: &ExecutionContext) -> Result<Vec<String>> {
    let path = if let Some(location) = &context.restore_from {
        Path::new(location)
            .parent()
            .ok_or_else(|| Error::validation("restore has no lineage"))?
            .to_owned()
    } else {
        if context.job_id.is_empty()
            || context.job_id.contains(['/', '\\'])
            || context.job_id == ".."
        {
            return Err(Error::validation("invalid disposal lineage job ID"));
        }
        match context.checkpoint_root.as_deref() {
            Some(root) => Path::new(root).join(&context.job_id),
            None => return Ok(vec![]),
        }
    };
    if !path.try_exists().map_err(arrow_error)? {
        return Ok(vec![]);
    }
    let directory = fs::canonicalize(path).map_err(arrow_error)?;
    let mut disposed = vec![];
    for (_, intent) in maintenance_log::intents(&directory)? {
        let path = directory.join(&intent.target);
        if !path.try_exists().map_err(arrow_error)? {
            disposed.push(path.to_string_lossy().into_owned());
        }
    }
    Ok(disposed)
}

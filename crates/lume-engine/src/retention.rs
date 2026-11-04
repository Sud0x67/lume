//! Local recovery ownership and reachability. The caller holds the lineage lease.
//! Manifests are unlinked and directory-synced before unreachable recovery data.
use crate::{
    checkpoint::{self, Kind, Lineage},
    columnar::arrow_error,
    sink::PreparedSink,
};
use lume_application::{CheckpointCleanup, CheckpointRetention};
use lume_core::*;
use std::{
    collections::BTreeSet,
    ffi::OsString,
    fs::{self, File},
    path::{Path, PathBuf},
};

pub(crate) fn manifest_id(name: &str) -> Option<u64> {
    let id = name
        .strip_prefix("checkpoint-")?
        .strip_suffix(".json")?
        .parse()
        .ok()?;
    (name == format!("checkpoint-{id:020}.json")).then_some(id)
}
use crate::maintenance_log::recovery_file;
fn working_file(name: &str) -> bool {
    name.strip_prefix("attempt-")
        .and_then(|n| n.strip_suffix(".redb"))
        .is_some_and(|id| id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()))
}
pub(crate) fn snapshots(directory: &Path) -> Result<Vec<(PathBuf, u64, Kind)>> {
    let mut result = Vec::new();
    for entry in fs::read_dir(directory).map_err(arrow_error)? {
        let entry = entry.map_err(arrow_error)?;
        let name = entry.file_name();
        let Some(id) = name.to_str().and_then(manifest_id) else {
            if name.to_str().is_some_and(|name| {
                name.strip_prefix("checkpoint-")
                    .and_then(|name| name.strip_suffix(".json"))
                    .is_some_and(|id| id.parse::<u64>().is_ok())
            }) {
                return Err(Error::validation(
                    "checkpoint cleanup refuses ambiguous manifest names",
                ));
            }
            continue;
        };
        // Never follow a symlink or silently omit a malformed owned manifest.
        if !entry.file_type().map_err(arrow_error)?.is_file() {
            return Err(Error::validation(
                "checkpoint cleanup refuses non-regular manifests",
            ));
        }
        let snapshot = checkpoint::read(&entry.path().to_string_lossy())?;
        if snapshot.id != id {
            return Err(Error::validation("checkpoint cleanup manifest ID mismatch"));
        }
        result.push((entry.path(), snapshot.id, snapshot.kind));
    }
    result.sort_by_key(|(_, id, _)| *id);
    Ok(result)
}
fn unlink(path: &Path, report: &mut CheckpointCleanup) -> Result<()> {
    let metadata = fs::symlink_metadata(path).map_err(arrow_error)?;
    if !metadata.is_file() {
        return Err(Error::validation("cleanup refuses non-regular files"));
    }
    fs::remove_file(path).map_err(arrow_error)?;
    report.unlinked_files = report.unlinked_files.saturating_add(1);
    report.unlinked_bytes = report.unlinked_bytes.saturating_add(metadata.len());
    Ok(())
}
pub(crate) fn sync(directory: &Path) -> Result<()> {
    File::open(directory)
        .and_then(|f| f.sync_all())
        .map_err(arrow_error)
}
pub(crate) fn protect(
    directory: &Path,
    location: &str,
    referenced: &mut BTreeSet<OsString>,
) -> Result<()> {
    let path = Path::new(location);
    // Missing already-committed Kafka journals are legal. Resolve the parent,
    // not the referenced file, and never unlink outside this lineage.
    if let (Some(parent), Some(name)) = (path.parent(), path.file_name()) {
        match fs::canonicalize(parent) {
            Ok(p) if p == directory => {
                referenced.insert(name.to_owned());
            }
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(arrow_error(e)),
        }
    }
    Ok(())
}
impl Lineage {
    /// Run only after the new checkpoint's external commit has acknowledged.
    /// Maintenance failure is reported separately from the durable job decision.
    pub fn collect(&self, policy: CheckpointRetention, completed_id: u64) -> CheckpointCleanup {
        let _guard = match self.maintenance.lock() {
            Ok(g) => g,
            Err(_) => {
                return CheckpointCleanup {
                    error: Some(Error::new(
                        ErrorCode::Internal,
                        "checkpoint maintenance lock poisoned",
                    )),
                    ..Default::default()
                };
            }
        };
        self.collect_locked(policy, completed_id)
    }
    pub(crate) fn collect_locked(
        &self,
        policy: CheckpointRetention,
        completed_id: u64,
    ) -> CheckpointCleanup {
        let mut report = CheckpointCleanup::default();
        if let Err(error) = self.collect_inner(policy, completed_id, &mut report) {
            report.error = Some(error);
        }
        report
    }
    fn collect_inner(
        &self,
        policy: CheckpointRetention,
        completed_id: u64,
        report: &mut CheckpointCleanup,
    ) -> Result<()> {
        let all = snapshots(&self.directory)?;
        if all.last().map(|(_, id, _)| *id) != Some(completed_id) {
            return Err(Error::validation(
                "cleanup requires the latest acknowledged checkpoint",
            ));
        }
        let canonical = fs::canonicalize(&self.directory).map_err(arrow_error)?;
        let disposal_intents = crate::maintenance_log::intents(&canonical)?;
        let keep: BTreeSet<u64> = all
            .iter()
            .rev()
            .filter(|(_, _, kind)| matches!(kind, Kind::Checkpoint))
            .take(policy.periodic.get())
            .map(|(_, id, _)| *id)
            .collect();
        for (path, id, kind) in &all {
            if *id != completed_id && matches!(kind, Kind::Checkpoint) && !keep.contains(id) {
                let location = fs::canonicalize(path)
                    .map_err(arrow_error)?
                    .to_string_lossy()
                    .into_owned();
                unlink(path, report)?;
                report.removed_locations.push(location);
            }
        }
        // Crash here may leak files. It cannot remove data referenced by a
        // durable manifest, even if an unlink reappears after machine failure.
        sync(&self.directory)?;
        let mut referenced = BTreeSet::new();
        for (path, _, _) in snapshots(&self.directory)? {
            let snapshot = checkpoint::read(&path.to_string_lossy())?;
            if let Some(joined) = &snapshot.join_state {
                protect(&canonical, &joined.state.path, &mut referenced)?;
            }
            if let Some(state) = snapshot.disk_state {
                protect(&canonical, &state.path, &mut referenced)?;
            }
            match snapshot.prepared_sink {
                Some(PreparedSink::Kafka(prepared)) => {
                    protect(&canonical, &prepared.journal, &mut referenced)?
                }
                Some(PreparedSink::File(prepared)) => {
                    protect(&canonical, &prepared.pending, &mut referenced)?;
                    protect(&canonical, &prepared.published, &mut referenced)?;
                }
                None => {}
            }
            // Even an unusual Source or output placed in the reserved directory
            // must not become collateral damage from a filename-only sweep.
            for input in snapshot.state.source.files {
                protect(&canonical, &input.path, &mut referenced)?;
            }
            if let Some(cut) = snapshot.relation_cut {
                for leaf in cut.inputs {
                    for input in leaf.state.files {
                        protect(&canonical, &input.path, &mut referenced)?;
                    }
                }
            }
            if let Some(cut) = snapshot.stream_cut {
                for leaf in cut.inputs {
                    for input in leaf.state.files {
                        protect(&canonical, &input.path, &mut referenced)?;
                    }
                }
            }
            for output in snapshot.state.output_files {
                protect(&canonical, &output, &mut referenced)?;
            }
        }
        for (_, intent) in disposal_intents {
            referenced.extend(intent.protected.into_iter().map(OsString::from));
        }
        for entry in fs::read_dir(&self.directory).map_err(arrow_error)? {
            let entry = entry.map_err(arrow_error)?;
            if entry.file_type().map_err(arrow_error)?.is_file()
                && entry.file_name().to_str().is_some_and(recovery_file)
                && !referenced.contains(&entry.file_name())
            {
                unlink(&entry.path(), report)?;
            }
        }
        sync(&self.directory)
    }
    /// Before opening this attempt's state: only the lease-owned default cache
    /// directory is eligible. Custom/shared state roots are deliberately excluded.
    pub fn clear_orphan_working_state(&self) -> CheckpointCleanup {
        let mut report = CheckpointCleanup::default();
        let directory = self.directory.join("working-state");
        let result = (|| {
            let metadata = match fs::symlink_metadata(&directory) {
                Ok(m) => m,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
                Err(e) => return Err(arrow_error(e)),
            };
            if metadata.file_type().is_symlink() || !metadata.is_dir() {
                return Err(Error::validation(
                    "orphan cleanup refuses a redirected working directory",
                ));
            }
            for entry in fs::read_dir(&directory).map_err(arrow_error)? {
                let entry = entry.map_err(arrow_error)?;
                if entry.file_type().map_err(arrow_error)?.is_file()
                    && entry.file_name().to_str().is_some_and(working_file)
                {
                    unlink(&entry.path(), &mut report)?;
                }
            }
            sync(&directory)
        })();
        if let Err(error) = result {
            report.error = Some(error);
        }
        report
    }
}

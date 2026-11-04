//! Retention and manual disposal for keyed global SQL decisions.
//! Protected: the latest decision, manual Savepoint/Stop decisions, state
//! files referenced by any retained decision, the frozen root change log and
//! every Source selection. Dropped periodic decisions leave strict tombstones
//! so a later `Lineage::acquire` can distinguish maintenance from corruption.
use crate::{
    columnar::arrow_error,
    keyed_sql_commit,
    maintenance_log::{self, recovery_file, validate_key},
    retention, storage,
};
use lume_application::{
    CheckpointCleanup, CheckpointMaintenance, CheckpointRetention, ExecutionControl,
    SavepointDisposal,
};
use lume_core::*;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    fs::{self, File},
    path::{Component, Path, PathBuf},
    sync::Arc,
};
const PREFIX: &str = "keyed-sql-";
const RETIRED_PREFIX: &str = "keyed-retired-";
const DISPOSAL_PREFIX: &str = "keyed-disposal-";
const RELEASE_PREFIX: &str = "keyed-sql-release-";
const MAINTENANCE_LOCK: &str = "keyed-maintenance.lock";
struct NoCancel;
impl ExecutionControl for NoCancel {
    fn cancelled(&self) -> bool {
        false
    }
}
fn error(e: impl std::fmt::Display) -> Error {
    Error::validation(e.to_string())
}
fn decision_name(epoch: u64) -> String {
    format!("{PREFIX}{epoch:020}.json")
}
fn retired_name(epoch: u64) -> String {
    format!("{RETIRED_PREFIX}{epoch:020}.json")
}
fn release_name(epoch: u64) -> String {
    format!("{RELEASE_PREFIX}{epoch:020}.json")
}
fn number(name: &str, prefix: &str) -> Option<u64> {
    let body = name.strip_prefix(prefix)?.strip_suffix(".json")?;
    let epoch: u64 = body.parse().ok()?;
    (name == format!("{prefix}{epoch:020}.json")).then_some(epoch)
}
/// Scan every durable global decision in a keyed lineage directory. Reading
/// uses metadata validation only; state artifacts are never hashed here.
pub fn decisions(directory: &Path) -> Result<Vec<(PathBuf, u64, String)>> {
    let mut all = vec![];
    for entry in fs::read_dir(directory).map_err(arrow_error)? {
        let entry = entry.map_err(arrow_error)?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let Some(epoch) = number(&name, PREFIX) else {
            continue;
        };
        if !entry.file_type().map_err(arrow_error)?.is_file() {
            return Err(error("keyed decision is not a regular file"));
        }
        let d = keyed_sql_commit::read_metadata(&entry.path().to_string_lossy(), &NoCancel)?;
        if d.round.epoch != epoch {
            return Err(error("keyed decision filename does not match its epoch"));
        }
        all.push((entry.path(), epoch, d.round.kind.clone()));
    }
    all.sort_by_key(|(_, epoch, _)| *epoch);
    Ok(all)
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Retired {
    version: u32,
    profile: String,
    epoch: u64,
    kind: String,
    manifest_sha256: String,
    manifest_bytes: u64,
    completed_at: u64,
}
fn retired(directory: &Path, epoch: u64) -> Result<Option<Retired>> {
    let path = directory.join(retired_name(epoch));
    if !path.try_exists().map_err(arrow_error)? {
        return Ok(None);
    }
    let r: Retired = maintenance_log::read(&path)?;
    if r.version != 1
        || r.profile != "sql_keyed_change_stages_retired"
        || r.epoch != epoch
        || !matches!(r.kind.as_str(), "checkpoint" | "savepoint" | "stop")
        || !maintenance_log::hex(&r.manifest_sha256)
        || r.manifest_bytes == 0
        || r.completed_at == 0
    {
        return Err(error("invalid keyed retirement tombstone"));
    }
    Ok(Some(r))
}
/// Publish a strict tombstone before any manifest unlink, so a crash between
/// the two can never look like a corrupted decision chain. Reusing an existing
/// valid tombstone is idempotent; the manifest wins if it reappeared.
fn write_tombstone(
    directory: &Path,
    epoch: u64,
    kind: &str,
    manifest_sha256: String,
    manifest_bytes: u64,
) -> Result<()> {
    let tombstone = directory.join(retired_name(epoch));
    if tombstone.try_exists().map_err(arrow_error)? {
        retired(directory, epoch)?;
    } else {
        maintenance_log::write(
            &tombstone,
            &Retired {
                version: 1,
                profile: "sql_keyed_change_stages_retired".into(),
                epoch,
                kind: kind.into(),
                manifest_sha256,
                manifest_bytes,
                completed_at: storage::now(),
            },
        )?;
    }
    // The tombstone is durable before the manifest disappears.
    retention::sync(directory)
}
/// Whether a strict, valid retirement tombstone exists for this epoch. A
/// manifest that reappeared after a crash between tombstone and unlink wins:
/// the decision chain stays complete and maintenance simply retries later.
pub(crate) fn tombstone_valid(directory: &Path, epoch: u64) -> Result<bool> {
    retired(directory, epoch).map(|r| r.is_some())
}
struct Maintenance {
    _lease: File,
}
fn maintenance(directory: &Path) -> Result<Maintenance> {
    let lease = File::options()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(directory.join(MAINTENANCE_LOCK))
        .map_err(arrow_error)?;
    lease.try_lock().map_err(|e| {
        Error::new(
            ErrorCode::Conflict,
            format!("keyed maintenance writer is busy: {e}"),
        )
    })?;
    Ok(Maintenance { _lease: lease })
}
fn unlink(path: &Path, report: &mut CheckpointCleanup) -> Result<()> {
    let bytes = fs::symlink_metadata(path).map_err(arrow_error)?.len();
    match fs::remove_file(path) {
        Ok(()) => {
            report.unlinked_files += 1;
            report.unlinked_bytes = report.unlinked_bytes.saturating_add(bytes);
            Ok(())
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(arrow_error(e)),
    }
}
/// State artifacts referenced by retained decisions, plus everything a pending
/// disposal intent protects. Paths are canonical and absolute.
fn referenced(directory: &Path) -> Result<BTreeSet<PathBuf>> {
    let mut refs = BTreeSet::new();
    for (path, _, _) in decisions(directory)? {
        let d = keyed_sql_commit::read_metadata(&path.to_string_lossy(), &NoCancel)?;
        for state in d.state_refs() {
            refs.insert(PathBuf::from(&state.path));
        }
    }
    for (_, intent) in keyed_intents(directory)? {
        for name in intent.protected {
            refs.insert(directory.join(name));
        }
    }
    Ok(refs)
}
/// Epoch encoded in a recovery artifact name (`state-<epoch>-<hash>.jsonl`).
fn recovery_epoch(name: &str) -> Option<u64> {
    let body = ["state-", "kafka-journal-"]
        .iter()
        .find_map(|prefix| name.strip_prefix(prefix))?
        .strip_suffix(".jsonl")?;
    let (id, _) = body.split_once('-')?;
    (id.len() == 20).then(|| id.parse().ok()).flatten()
}

/// Remove `state-*.jsonl` artifacts no retained decision references, then drop
/// directories the sweep emptied. Only canonical recovery file names inside
/// this lineage are eligible; links and unknown names are preserved. Artifacts
/// of an epoch newer than the acknowledged cut belong to an in-flight round
/// (recovery may request the first snapshot before the retention pass) and must
/// survive even though no decision references them yet.
fn sweep(directory: &Path, completed: u64, report: &mut CheckpointCleanup) -> Result<()> {
    let refs = referenced(directory)?;
    fn walk(
        directory: &Path,
        refs: &BTreeSet<PathBuf>,
        completed: u64,
        cleanup_tasks: bool,
        report: &mut CheckpointCleanup,
    ) -> Result<bool> {
        let mut empty = true;
        for entry in fs::read_dir(directory).map_err(arrow_error)? {
            let entry = entry.map_err(arrow_error)?;
            let path = entry.path();
            if entry.file_type().map_err(arrow_error)?.is_dir() {
                // Empty directories are only removed inside the Worker task
                // namespace this sweep owns. The lineage also holds the output
                // root, its private staging directory and lease directories,
                // which are legitimately empty between rounds and must survive.
                let tasks =
                    cleanup_tasks || entry.file_name().to_string_lossy() == "keyed-worker-tasks";
                if !path.is_symlink() && walk(&path, refs, completed, tasks, report)? {
                    if !tasks {
                        empty = false;
                        continue;
                    }
                    match fs::remove_dir(&path) {
                        Ok(()) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        // A directory that gained an entry during the sweep is
                        // live state, not a maintenance failure.
                        Err(e) if e.kind() == std::io::ErrorKind::DirectoryNotEmpty => {}
                        Err(e) => return Err(arrow_error(e)),
                    }
                } else {
                    empty = false;
                }
                continue;
            }
            if !entry.file_type().map_err(arrow_error)?.is_file() || path.is_symlink() {
                empty = false;
                continue;
            }
            let name = entry.file_name().to_string_lossy().into_owned();
            if !recovery_file(&name) {
                // The root change log, decisions, receipts and maintenance
                // facts are outside this sweep's namespace.
                empty = false;
                continue;
            }
            if recovery_epoch(&name).is_some_and(|epoch| epoch > completed) {
                // Prepared by a round the coordinator has not published yet:
                // an in-flight artifact, not an orphan.
                empty = false;
                continue;
            }
            match fs::canonicalize(&path) {
                Ok(canonical) => {
                    if refs.contains(&canonical) {
                        empty = false;
                    } else {
                        unlink(&path, report)?;
                    }
                }
                // The file disappeared while scanning: it cannot be reclaimed
                // twice and must not fail the whole maintenance pass.
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(arrow_error(e)),
            }
        }
        Ok(empty)
    }
    walk(directory, &refs, completed, false, report)?;
    retention::sync(directory)
}
/// Retire periodic decisions beyond the retention window. Manual Savepoint,
/// Stop and Final decisions are retained until explicit disposal. The latest
/// acknowledged decision is never removed.
pub fn collect(directory: &Path, policy: CheckpointRetention, completed: u64) -> CheckpointCleanup {
    let mut report = CheckpointCleanup::default();
    let result = (|| {
        let _guard = maintenance(directory)?;
        let all = decisions(directory)?;
        if all.last().map(|(_, epoch, _)| *epoch) != Some(completed) {
            return Err(error(
                "keyed cleanup requires the latest acknowledged decision",
            ));
        }
        let keep: BTreeSet<u64> = all
            .iter()
            .rev()
            .filter(|(_, _, kind)| kind == "checkpoint")
            .take(policy.periodic.get())
            .map(|(_, epoch, _)| *epoch)
            .collect();
        for (path, epoch, kind) in &all {
            if *epoch == completed || kind != "checkpoint" || keep.contains(epoch) {
                continue;
            }
            let location = path.to_string_lossy().into_owned();
            write_tombstone(
                directory,
                *epoch,
                kind,
                storage::hash_file(path)?,
                fs::metadata(path).map_err(arrow_error)?.len(),
            )?;
            unlink(path, &mut report)?;
            let release = directory.join(release_name(*epoch));
            if release.try_exists().map_err(arrow_error)? {
                unlink(&release, &mut report)?;
            }
            report.removed_locations.push(location);
        }
        retention::sync(directory)?;
        sweep(directory, completed, &mut report)
    })();
    if let Err(e) = result {
        report.error = Some(e);
    }
    report
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct KeyedCandidate {
    path: String,
    sha256: String,
    bytes: u64,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct KeyedIntent {
    version: u32,
    profile: String,
    key: String,
    directory: String,
    target: String,
    checkpoint_id: u64,
    manifest_sha256: String,
    manifest_bytes: u64,
    kind: String,
    candidates: Vec<KeyedCandidate>,
    protected: Vec<String>,
}
/// Directory and file names maintenance may address inside a keyed lineage:
/// the Worker task namespaces (`role`/`attempt`/`cut-{epoch}`/`group-{n}`), the
/// content-addressed state artifacts inside them, and the root change log.
/// The state file name and checksum checks remain the actual safety net.
fn path_part(part: &str) -> bool {
    maintenance_log::hex(part)
        || recovery_file(part)
        || part.starts_with("group-")
        || part.starts_with("stage-")
        || part.starts_with("cut-")
        || part.starts_with("source-")
        || part.starts_with("owner-")
        || part.starts_with("participant-")
        || part.starts_with("attempt-")
        || part.starts_with("a32-")
        || part.starts_with("change-")
        || part == "keyed-worker-tasks"
        || part == "change-output"
}
/// A canonical path inside the lineage directory, as a relative POSIX path.
/// `None` means the referenced file lives outside this lineage and is not
/// eligible for maintenance; only owned namespaces are ever reclaimed.
fn relative(directory: &Path, path: &str) -> Result<Option<String>> {
    let Ok(canonical) = fs::canonicalize(Path::new(path)) else {
        return Ok(None);
    };
    let Ok(root) = fs::canonicalize(directory) else {
        return Ok(None);
    };
    let Ok(relative) = canonical.strip_prefix(&root) else {
        return Ok(None);
    };
    let mut result = PathBuf::new();
    for component in relative.components() {
        let Component::Normal(part) = component else {
            return Err(error("keyed maintenance path is not canonical"));
        };
        let part = part.to_str().ok_or_else(|| error("invalid keyed path"))?;
        if !path_part(part) {
            return Ok(None);
        }
        result.push(part);
    }
    Ok(Some(result.to_string_lossy().into_owned()))
}
impl KeyedIntent {
    fn validate(&self, directory: &Path, hash: &str) -> Result<()> {
        validate_key(&self.key)?;
        if !maintenance_log::hex(hash)
            || storage::hash_bytes(self.key.as_bytes()) != hash
            || self.version != 1
            || self.profile != "sql_keyed_change_stages_disposal"
            || self.directory != directory.to_string_lossy()
            || self.target != decision_name(self.checkpoint_id)
            || !maintenance_log::hex(&self.manifest_sha256)
            || self.manifest_bytes == 0
            || !matches!(self.kind.as_str(), "savepoint" | "stop")
            || self.candidates.len() > 4096
            || self.protected.len() > 4096
        {
            return Err(error("invalid keyed disposal intent"));
        }
        let mut seen = BTreeSet::new();
        for c in &self.candidates {
            if !recovery_file(
                Path::new(&c.path)
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or_default(),
            ) || !maintenance_log::hex(&c.sha256)
                || !c.path.ends_with(&format!("-{}.jsonl", c.sha256))
                || !path_parts(&c.path)
                || !seen.insert(&c.path)
            {
                return Err(error("invalid keyed disposal recovery file"));
            }
        }
        for p in &self.protected {
            if !path_parts(p) {
                return Err(error("invalid keyed disposal protected path"));
            }
        }
        Ok(())
    }
}
fn path_parts(path: &str) -> bool {
    !path.is_empty()
        && Path::new(path)
            .components()
            .all(|c| matches!(c, Component::Normal(part) if path_part(&part.to_string_lossy())))
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct KeyedReceipt {
    intent_sha256: String,
    profile: String,
    key: String,
    location: String,
    checkpoint_id: u64,
    completed_at: u64,
    reclaimed_files: u64,
    reclaimed_bytes: u64,
    retained_files: Vec<String>,
}
impl From<KeyedReceipt> for SavepointDisposal {
    fn from(r: KeyedReceipt) -> Self {
        Self {
            key: r.key,
            location: r.location,
            checkpoint_id: r.checkpoint_id,
            completed_at: r.completed_at,
            reclaimed_files: r.reclaimed_files,
            reclaimed_bytes: r.reclaimed_bytes,
            retained_files: r.retained_files,
        }
    }
}
fn intent_path(directory: &Path, hash: &str) -> PathBuf {
    directory.join(format!("{DISPOSAL_PREFIX}{hash}.intent.json"))
}
fn complete_path(directory: &Path, hash: &str) -> PathBuf {
    directory.join(format!("{DISPOSAL_PREFIX}{hash}.complete.json"))
}
fn keyed_intents(directory: &Path) -> Result<Vec<(String, KeyedIntent)>> {
    let mut all = vec![];
    for entry in fs::read_dir(directory).map_err(arrow_error)? {
        let entry = entry.map_err(arrow_error)?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let Some(hash) = name
            .strip_prefix(DISPOSAL_PREFIX)
            .and_then(|n| n.strip_suffix(".intent.json"))
        else {
            continue;
        };
        let intent: KeyedIntent = maintenance_log::read(&entry.path())?;
        intent.validate(directory, hash)?;
        all.push((hash.to_owned(), intent));
        if all.len() > 4096 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "keyed disposal journal exceeds capacity",
            ));
        }
    }
    Ok(all)
}
fn completed(directory: &Path, target: &str, key: &str) -> Result<Option<SavepointDisposal>> {
    validate_key(key)?;
    let hash = storage::hash_bytes(key.as_bytes());
    let hash = hash.as_str();
    let intent_file = intent_path(directory, hash);
    let complete_file = complete_path(directory, hash);
    if !intent_file.try_exists().map_err(arrow_error)? {
        if complete_file.try_exists().map_err(arrow_error)? {
            return Err(error("keyed disposal receipt has no intent"));
        }
        return Ok(None);
    }
    let intent: KeyedIntent = maintenance_log::read(&intent_file)?;
    intent.validate(directory, hash)?;
    if intent.key != key || intent.target != target {
        return Err(Error::new(
            ErrorCode::Conflict,
            "disposal key was already bound to another keyed decision",
        ));
    }
    if !complete_file.try_exists().map_err(arrow_error)? {
        return Ok(None);
    }
    let intent_sha256 = maintenance_log::digest(&intent)?;
    let point = directory.join(target);
    let receipt: KeyedReceipt = maintenance_log::read(&complete_file)?;
    if receipt.intent_sha256 != intent_sha256
        || receipt.profile != "sql_keyed_change_stages_disposal"
        || receipt.key != key
        || receipt.location != point.to_string_lossy()
        || receipt.checkpoint_id != intent.checkpoint_id
        || receipt.completed_at == 0
        || receipt.retained_files.iter().collect::<BTreeSet<_>>().len()
            != receipt.retained_files.len()
        || receipt
            .retained_files
            .iter()
            .any(|n| !intent.candidates.iter().any(|c| &c.path == n))
        || receipt.reclaimed_files
            != 1 + intent
                .candidates
                .iter()
                .filter(|c| !receipt.retained_files.contains(&c.path))
                .count() as u64
        || receipt.reclaimed_bytes
            != intent
                .candidates
                .iter()
                .filter(|c| !receipt.retained_files.contains(&c.path))
                .fold(intent.manifest_bytes, |b, c| b.saturating_add(c.bytes))
    {
        return Err(error("keyed disposal receipt differs from original intent"));
    }
    // A publisher may have died after linking the completed receipt.
    retention::sync(directory)?;
    Ok(Some(receipt.into()))
}
fn dispose_locked(directory: &Path, target: &str, key: &str) -> Result<SavepointDisposal> {
    validate_key(key)?;
    let hash = storage::hash_bytes(key.as_bytes());
    let hash = hash.as_str();
    let intent_file = intent_path(directory, hash);
    let complete_file = complete_path(directory, hash);
    let point = directory.join(target);
    let intent = if intent_file.try_exists().map_err(arrow_error)? {
        let intent: KeyedIntent = maintenance_log::read(&intent_file)?;
        intent.validate(directory, hash)?;
        if intent.target != target || intent.key != key {
            return Err(Error::new(
                ErrorCode::Conflict,
                "disposal key was already bound to another keyed decision",
            ));
        }
        intent
    } else {
        if complete_file.try_exists().map_err(arrow_error)? {
            return Err(error("keyed disposal receipt has no intent"));
        }
        if keyed_intents(directory)?.len() >= 4096 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "keyed disposal journal capacity reached",
            ));
        }
        let all = decisions(directory)?;
        let (_, epoch, kind) = all.iter().find(|(p, _, _)| p == &point).ok_or_else(|| {
            Error::new(
                ErrorCode::NotFound,
                "keyed decision does not exist; retry using its original disposal key",
            )
        })?;
        if all.last().map(|(_, n, _)| *n) == Some(*epoch) {
            return Err(Error::new(
                ErrorCode::Conflict,
                "the latest keyed recovery decision cannot be disposed",
            ));
        }
        let kind = match kind.as_str() {
            "savepoint" => "savepoint",
            "stop" => "stop",
            _ => {
                return Err(error(
                    "only manual Savepoint and Stop keyed decisions can be disposed",
                ));
            }
        };
        let decision = keyed_sql_commit::read_metadata(&point.to_string_lossy(), &NoCancel)?;
        let mut candidates = vec![];
        for state in decision.state_refs() {
            if let Some(path) = relative(directory, &state.path)? {
                let name = Path::new(&path)
                    .file_name()
                    .and_then(|n| n.to_str())
                    .ok_or_else(|| error("invalid keyed recovery file name"))?;
                if !recovery_file(name) || !name.ends_with(&format!("-{}.jsonl", state.sha256)) {
                    return Err(error(
                        "keyed disposal refuses recovery data outside its owned namespace",
                    ));
                }
                match fs::symlink_metadata(Path::new(&state.path)) {
                    Ok(meta) => {
                        if !meta.is_file() {
                            return Err(error("keyed disposal refuses non-regular recovery files"));
                        }
                        if storage::hash_file(Path::new(&state.path))? != state.sha256 {
                            return Err(error("keyed recovery data checksum mismatch"));
                        }
                        candidates.push(KeyedCandidate {
                            path,
                            sha256: state.sha256.clone(),
                            bytes: meta.len(),
                        });
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(arrow_error(e)),
                }
            }
        }
        let mut protected = vec![];
        for file in &decision.output()?.files {
            if let Some(path) = relative(directory, &file.path)? {
                protected.push(path);
            }
        }
        let cut = decision.source_cut()?;
        for input in &cut.inputs {
            for file in &input.state.files {
                if let Some(path) = relative(directory, &file.path)? {
                    protected.push(path);
                }
            }
        }
        let intent = KeyedIntent {
            version: 1,
            profile: "sql_keyed_change_stages_disposal".into(),
            key: key.into(),
            directory: directory.to_string_lossy().into_owned(),
            target: target.into(),
            checkpoint_id: *epoch,
            manifest_sha256: storage::hash_file(&point)?,
            manifest_bytes: fs::metadata(&point).map_err(arrow_error)?.len(),
            kind: kind.into(),
            candidates,
            protected,
        };
        intent.validate(directory, hash)?;
        maintenance_log::write(&intent_file, &intent)?;
        intent
    };
    // A prior publisher may have died after linking the intent but before its
    // directory sync. Make that authorization durable before any unlink.
    retention::sync(directory)?;
    let intent_sha256 = maintenance_log::digest(&intent)?;
    if let Some(receipt) = completed(directory, target, key)? {
        return Ok(receipt);
    }
    let all = decisions(directory)?;
    // Revalidate the cut even when resuming an intent. Never remove the latest.
    if all
        .last()
        .is_none_or(|(_, epoch, _)| *epoch <= intent.checkpoint_id)
    {
        return Err(Error::new(
            ErrorCode::Conflict,
            "keyed disposal requires a newer durable recovery decision",
        ));
    }
    if point.try_exists().map_err(arrow_error)? {
        if !fs::symlink_metadata(&point).map_err(arrow_error)?.is_file()
            || storage::hash_file(&point)? != intent.manifest_sha256
        {
            return Err(error("keyed decision changed after disposal intent"));
        }
        // Disposal leaves the same strict tombstone as periodic retention: a
        // gap in the acquired chain without one is corruption, never cleanup.
        write_tombstone(
            directory,
            intent.checkpoint_id,
            &intent.kind,
            intent.manifest_sha256.clone(),
            intent.manifest_bytes,
        )?;
        fs::remove_file(&point).map_err(arrow_error)?;
        // Its release receipt names the removed decision and can never import
        // again; leaving it would only produce a misleading I/O error.
        let release = directory.join(release_name(intent.checkpoint_id));
        if release.try_exists().map_err(arrow_error)?
            && !fs::symlink_metadata(&release)
                .map_err(arrow_error)?
                .is_file()
        {
            return Err(error("keyed release receipt is not a regular file"));
        }
        let _ = fs::remove_file(&release);
    }
    // Also runs after a crash/retry where the unlink preceded directory fsync.
    retention::sync(directory)?;
    let refs = referenced(directory)?;
    let mut receipt = KeyedReceipt {
        intent_sha256,
        profile: "sql_keyed_change_stages_disposal".into(),
        key: key.into(),
        location: point.to_string_lossy().into_owned(),
        checkpoint_id: intent.checkpoint_id,
        completed_at: 0,
        reclaimed_files: 1,
        reclaimed_bytes: intent.manifest_bytes,
        retained_files: vec![],
    };
    for candidate in &intent.candidates {
        let path = directory.join(&candidate.path);
        let canonical = match fs::canonicalize(&path) {
            Ok(canonical) => canonical,
            // Already reclaimed by an earlier attempt or by retention.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => path.clone(),
            Err(e) => return Err(arrow_error(e)),
        };
        if refs.contains(&canonical) {
            receipt.retained_files.push(candidate.path.clone());
            continue;
        }
        match fs::symlink_metadata(&path) {
            Ok(meta) => {
                if !meta.is_file()
                    || meta.len() != candidate.bytes
                    || storage::hash_file(&path)? != candidate.sha256
                {
                    return Err(error("keyed recovery file changed during disposal"));
                }
                fs::remove_file(&path).map_err(arrow_error)?;
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(arrow_error(e)),
        }
        receipt.reclaimed_files += 1;
        receipt.reclaimed_bytes = receipt.reclaimed_bytes.saturating_add(candidate.bytes);
    }
    retention::sync(directory)?;
    receipt.completed_at = storage::now();
    maintenance_log::write(&complete_file, &receipt)?;
    let _ = clear_pending(directory, hash);
    Ok(receipt.into())
}
/// Only this key's atomic_publish scratch names, under the maintenance lease.
/// Unknown names and links are preserved.
fn clear_pending(directory: &Path, hash: &str) -> Result<()> {
    if !maintenance_log::hex(hash) {
        return Err(error("invalid keyed maintenance pending owner"));
    }
    let prefixes = [
        format!(".{DISPOSAL_PREFIX}{hash}.intent.json.pending-"),
        format!(".{DISPOSAL_PREFIX}{hash}.complete.json.pending-"),
    ];
    for entry in fs::read_dir(directory).map_err(arrow_error)? {
        let entry = entry.map_err(arrow_error)?;
        let name = entry.file_name();
        let Some(text) = name.to_str() else { continue };
        if entry.file_type().map_err(arrow_error)?.is_file()
            && prefixes.iter().any(|p| text.starts_with(p))
        {
            fs::remove_file(entry.path()).map_err(arrow_error)?;
        }
    }
    retention::sync(directory)
}
/// Resolve a keyed decision manifest into its lineage directory, checking the
/// location is under a managed or restored root.
pub fn lineage(location: &str, allowed_roots: &[String]) -> Result<String> {
    let path = Path::new(location);
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| error("keyed decision path has no manifest name"))?;
    if number(name, PREFIX).is_none() {
        return Err(error("keyed disposal requires a canonical decision name"));
    }
    let parent = path
        .parent()
        .ok_or_else(|| error("keyed decision has no lineage"))?;
    let directory = fs::canonicalize(parent).map_err(arrow_error)?;
    for root in allowed_roots {
        if let Ok(root) = fs::canonicalize(root)
            && directory.starts_with(root)
        {
            return Ok(directory.to_string_lossy().into_owned());
        }
    }
    Err(Error::new(
        ErrorCode::Conflict,
        "keyed decision is outside managed or restored checkpoint lineages",
    ))
}
struct KeyedHandle {
    directory: PathBuf,
    name: String,
}
impl CheckpointMaintenance for KeyedHandle {
    fn lineage(&self) -> &str {
        &self.name
    }
    fn dispose(&self, location: &str, key: &str) -> Result<SavepointDisposal> {
        let path = Path::new(location);
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| error("keyed decision path has no manifest name"))?;
        let epoch = number(name, PREFIX)
            .ok_or_else(|| error("keyed disposal requires a canonical decision name"))?;
        if fs::canonicalize(path.parent().unwrap_or(Path::new("/"))).map_err(arrow_error)?
            != self.directory
        {
            return Err(Error::new(
                ErrorCode::Conflict,
                "maintenance handle belongs to another keyed lineage",
            ));
        }
        let _guard = maintenance(&self.directory)?;
        dispose_locked(&self.directory, &decision_name(epoch), key)
    }
}
/// A live keyed coordinator registers this handle while it owns the writer
/// lease. Disposal runs under the lineage maintenance lock, never the writer
/// lease, so it cannot interfere with an in-flight global round.
pub fn handle(directory: &Path) -> Result<Arc<dyn CheckpointMaintenance>> {
    let directory = fs::canonicalize(directory).map_err(arrow_error)?;
    Ok(Arc::new(KeyedHandle {
        name: directory.to_string_lossy().into_owned(),
        directory,
    }))
}
/// Offline disposal requires the previous keyed writer to have retired. The
/// sweep only removes files no retained decision references, so a Worker still
/// importing the latest state never loses data.
pub fn dispose(location: &str, key: &str) -> Result<SavepointDisposal> {
    let path = Path::new(location);
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| error("keyed decision path has no manifest name"))?;
    let epoch = number(name, PREFIX)
        .ok_or_else(|| error("keyed disposal requires a canonical decision name"))?;
    let directory =
        fs::canonicalize(path.parent().unwrap_or(Path::new("/"))).map_err(arrow_error)?;
    let _writer = keyed_sql_commit::acquire_for_disposal(&directory)?;
    let _guard = maintenance(&directory)?;
    if let Some(receipt) = completed(&directory, &decision_name(epoch), key)? {
        let _ = clear_pending(&directory, &storage::hash_bytes(key.as_bytes()));
        return Ok(receipt);
    }
    dispose_locked(&directory, &decision_name(epoch), key)
}
/// Locations already disposed in the keyed lineage of an execution context.
pub fn disposed(context: &lume_application::ExecutionContext) -> Result<Vec<String>> {
    let directory = match keyed_sql_commit::directory(context) {
        Ok(directory) => directory,
        Err(_) => return Ok(vec![]),
    };
    let directory = match fs::canonicalize(&directory) {
        Ok(directory) => directory,
        Err(_) => return Ok(vec![]),
    };
    let mut locations = vec![];
    for entry in fs::read_dir(&directory).map_err(arrow_error)? {
        let entry = entry.map_err(arrow_error)?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let Some(hash) = name
            .strip_prefix(DISPOSAL_PREFIX)
            .and_then(|n| n.strip_suffix(".complete.json"))
        else {
            continue;
        };
        let receipt: KeyedReceipt = maintenance_log::read(&entry.path())?;
        if receipt.profile != "sql_keyed_change_stages_disposal" || !maintenance_log::hex(hash) {
            return Err(error("invalid keyed disposal receipt"));
        }
        locations.push(receipt.location);
    }
    locations.sort();
    Ok(locations)
}
/// Probe whether a manifest belongs to the keyed global decision format.
pub fn is_keyed(location: &str) -> bool {
    if fs::metadata(location).map_or(true, |m| m.len() > 16 * 1024 * 1024) {
        return false;
    }
    let Ok(value) = decode_value(Path::new(location)) else {
        return false;
    };
    value.get("profile").and_then(|v| v.as_str()) == Some("sql_keyed_change_stages")
}
fn decode_value(path: &Path) -> Result<serde_json::Value> {
    let bytes = fs::read(path).map_err(arrow_error)?;
    if bytes.len() > 16 * 1024 * 1024 {
        return Err(Error::validation("keyed manifest exceeds 16 MiB"));
    }
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Envelope {
        version: u32,
        profile: String,
        sha256: String,
        payload: String,
    }
    let e: Envelope = serde_json::from_slice(&bytes).map_err(arrow_error)?;
    if e.version != 1
        || e.profile != "sql_keyed_change_stages_manifest"
        || storage::hash_bytes(e.payload.as_bytes()) != e.sha256
    {
        return Err(Error::validation("keyed manifest checksum mismatch"));
    }
    serde_json::from_str(&e.payload).map_err(arrow_error)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn numbers_reject_foreign_keyed_files() {
        assert_eq!(
            number("keyed-sql-00000000000000000042.json", PREFIX),
            Some(42)
        );
        assert_eq!(number("keyed-sql-identity.json", PREFIX), None);
        assert_eq!(number("keyed-sql-0000000000000000042.json", PREFIX), None);
        assert_eq!(
            number("keyed-retired-00000000000000000042.json", PREFIX),
            None
        );
        assert_eq!(
            number("keyed-sql-release-00000000000000000042.json", PREFIX),
            None
        );
        assert_eq!(number("keyed-disposal-abc.intent.json", PREFIX), None);
        assert_eq!(
            number("keyed-retired-00000000000000000042.json", RETIRED_PREFIX),
            Some(42)
        );
    }
    #[test]
    fn tombstones_validate_and_reject_tampering() {
        let dir = std::env::temp_dir().join(format!("lume-keyed-tomb-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        maintenance_log::write(
            &dir.join(retired_name(3)),
            &Retired {
                version: 1,
                profile: "sql_keyed_change_stages_retired".into(),
                epoch: 3,
                kind: "checkpoint".into(),
                manifest_sha256: storage::hash_bytes(b"x"),
                manifest_bytes: 12,
                completed_at: 1,
            },
        )
        .unwrap();
        assert!(tombstone_valid(&dir, 3).unwrap());
        assert!(!tombstone_valid(&dir, 4).unwrap());
        maintenance_log::write(
            &dir.join(retired_name(4)),
            &Retired {
                version: 1,
                profile: "sql_keyed_change_stages_retired".into(),
                epoch: 5,
                kind: "checkpoint".into(),
                manifest_sha256: storage::hash_bytes(b"x"),
                manifest_bytes: 12,
                completed_at: 1,
            },
        )
        .unwrap();
        assert!(tombstone_valid(&dir, 4).is_err());
        let _ = fs::remove_dir_all(&dir);
    }
    #[test]
    fn sweep_keeps_in_flight_recovery_artifacts_of_newer_epochs() {
        let dir = std::env::temp_dir().join(format!("lume-keyed-inflight-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let hash = "b".repeat(64);
        let old = dir.join("keyed-worker-tasks/stage-0/a32-x/cut-2/group-1");
        let live = dir.join("keyed-worker-tasks/stage-0/a32-x/cut-6/group-1");
        fs::create_dir_all(&old).unwrap();
        fs::create_dir_all(&live).unwrap();
        let stale = old.join(format!("state-00000000000000000002-{hash}.jsonl"));
        let inflight = live.join(format!("state-00000000000000000006-{hash}.jsonl"));
        fs::write(&stale, b"{}").unwrap();
        fs::write(&inflight, b"{}").unwrap();
        let mut report = CheckpointCleanup::default();
        // The acknowledged cut is epoch 5; cut-6 state was prepared by a round
        // that recovery requested before this retention pass and is not an
        // orphan even though no decision references it yet.
        sweep(&dir, 5, &mut report).unwrap();
        assert!(!stale.is_file());
        assert!(inflight.is_file());
        assert!(live.is_dir());
        assert_eq!(report.unlinked_files, 1);
        let _ = fs::remove_dir_all(&dir);
    }
    #[test]
    fn sweep_preserves_empty_output_and_staging_directories() {
        let dir = std::env::temp_dir().join(format!("lume-keyed-output-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let output = dir.join("change-output");
        let staging = output.join(".lume-staging-0123456789abcdef0123456789abcdef");
        fs::create_dir_all(&staging).unwrap();
        let stale = dir.join("keyed-worker-tasks/stage-0/a32-x/cut-2/group-1");
        fs::create_dir_all(&stale).unwrap();
        let hash = "c".repeat(64);
        fs::write(
            stale.join(format!("state-00000000000000000002-{hash}.jsonl")),
            b"{}",
        )
        .unwrap();
        let mut report = CheckpointCleanup::default();
        // The empty output root and its private staging directory are live
        // Sink state, not maintenance scratch, and must survive the sweep.
        sweep(&dir, 5, &mut report).unwrap();
        assert!(output.is_dir());
        assert!(staging.is_dir());
        assert!(!stale.parent().unwrap().is_dir());
        assert_eq!(report.unlinked_files, 1);
        let _ = fs::remove_dir_all(&dir);
    }
    #[test]
    fn sweep_only_removes_unreferenced_recovery_files() {
        let dir = std::env::temp_dir().join(format!("lume-keyed-sweep-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let nested = dir.join("keyed-worker-tasks/owner-0/a32-x/cut-2/group-1");
        fs::create_dir_all(&nested).unwrap();
        let hash = "a".repeat(64);
        let gone = nested.join(format!("state-00000000000000000001-{hash}.jsonl"));
        fs::write(&gone, b"{}").unwrap();
        fs::write(nested.join("log.txt"), b"{}").unwrap();
        fs::write(dir.join("keyed-sql-identity.json"), b"{}").unwrap();
        let mut report = CheckpointCleanup::default();
        // No decisions exist: every recovery file is unreferenced and only
        // canonical recovery names inside the lineage are reclaimed.
        sweep(&dir, 1, &mut report).unwrap();
        assert!(!gone.is_file());
        assert!(nested.join("log.txt").is_file());
        assert!(dir.join("keyed-sql-identity.json").is_file());
        assert_eq!(report.unlinked_files, 1);
        let _ = fs::remove_dir_all(&dir);
    }
}

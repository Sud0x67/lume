//! Single durable decision and idempotent reconciliation for staged SQL.
//! Holding this local lineage lock is not a consensus/HA fencing mechanism.
use crate::{
    change_stages_checkpoint::{Collector, Decision, Participant, Round, Spec},
    change_task_checkpoint as old,
    columnar::arrow_error,
    storage,
};
use lume_application::*;
use lume_core::*;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    fs::{self, File},
    path::{Path, PathBuf},
};
const LIMIT: u64 = 16 * 1024 * 1024;
const PREFIX: &str = "change-stages-";
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    version: u32,
    profile: String,
    sha256: String,
    payload: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Identity {
    version: u32,
    fingerprint: String,
}
fn encode(value: &impl Serialize) -> Result<Vec<u8>> {
    let payload = serde_json::to_string(value).map_err(arrow_error)?;
    let bytes = serde_json::to_vec(&Envelope {
        version: 1,
        profile: "sql_change_stages_manifest".into(),
        sha256: storage::hash_bytes(payload.as_bytes()),
        payload,
    })
    .map_err(arrow_error)?;
    if bytes.len() as u64 > LIMIT {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "global change manifest exceeds 16 MiB",
        ));
    }
    Ok(bytes)
}
fn decode<T: DeserializeOwned>(path: &Path) -> Result<T> {
    if fs::metadata(path).map_err(arrow_error)?.len() > LIMIT {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "global change manifest exceeds 16 MiB",
        ));
    }
    let e: Envelope =
        serde_json::from_slice(&fs::read(path).map_err(arrow_error)?).map_err(arrow_error)?;
    if e.version != 1
        || e.profile != "sql_change_stages_manifest"
        || storage::hash_bytes(e.payload.as_bytes()) != e.sha256
    {
        return Err(Error::validation(
            "global change manifest profile/checksum mismatch",
        ));
    }
    serde_json::from_str(&e.payload).map_err(arrow_error)
}
fn path(directory: &Path, epoch: u64) -> PathBuf {
    directory.join(format!("{PREFIX}{epoch:020}.json"))
}
pub fn read(location: &str, control: &dyn ExecutionControl) -> Result<Decision> {
    let path = fs::canonicalize(location).map_err(arrow_error)?;
    let decision: Decision = decode(&path)?;
    decision.validate(path.parent().unwrap(), control)?;
    Ok(decision)
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReleaseReceipt {
    version: u32,
    profile: String,
    epoch: u64,
    round_sha256: String,
    decision_sha256: String,
}
pub fn release_location(directory: &Path, epoch: u64) -> PathBuf {
    directory.join(format!("change-stage-release-{epoch:020}.json"))
}
/// Import an on-disk release receipt in another process. The receipt is only
/// published after all global callbacks succeed, and binds the exact immutable
/// decision. A decision file alone never authorizes input release.
pub fn read_committed(location: &str, control: &dyn ExecutionControl) -> Result<CommittedRound> {
    let location = fs::canonicalize(location).map_err(arrow_error)?;
    let receipt: ReleaseReceipt = decode(&location)?;
    let directory = location.parent().unwrap();
    if receipt.version != 1
        || receipt.profile != "sql_change_stages_release"
        || location != release_location(directory, receipt.epoch)
    {
        return Err(Error::validation("invalid global release receipt identity"));
    }
    let decision_path = path(directory, receipt.epoch);
    if storage::hash_file(&decision_path)? != receipt.decision_sha256 {
        return Err(Error::validation(
            "global release receipt names another decision",
        ));
    }
    let decision = read(&decision_path.to_string_lossy(), control)?;
    if decision.round.epoch != receipt.epoch
        || decision.round.fingerprint(&decision.spec)? != receipt.round_sha256
    {
        return Err(Error::validation("global release receipt round mismatch"));
    }
    for file in &decision.output()?.files {
        if !Path::new(&file.path).is_file()
            || storage::hash_file(Path::new(&file.path))? != file.sha256
        {
            return Err(Error::validation(
                "global release precedes external output commit",
            ));
        }
    }
    Ok(CommittedRound {
        epoch: receipt.epoch,
        round_sha256: receipt.round_sha256,
    })
}
/// Successful callbacks and external commit produce the only release token.
/// Receivers still have to compare its round to their held Barrier/Ready.
#[derive(Clone, Debug)]
pub struct CommittedRound {
    epoch: u64,
    round_sha256: String,
}
impl CommittedRound {
    pub fn epoch(&self) -> u64 {
        self.epoch
    }
    pub fn round_sha256(&self) -> &str {
        &self.round_sha256
    }
}
pub struct Lineage {
    pub directory: PathBuf,
    spec: Spec,
    latest: Option<Decision>,
    committed: u64,
    uncertain: bool,
    _lease: File,
}
impl Lineage {
    /// Explicit restore must name the latest epoch. Reconciliation is required
    /// on every new lease, including a previously completed terminal decision.
    pub fn acquire(
        directory: &Path,
        spec: Spec,
        restore: Option<u64>,
        control: &dyn ExecutionControl,
    ) -> Result<Self> {
        let fingerprint = spec.fingerprint()?;
        fs::create_dir_all(directory).map_err(arrow_error)?;
        let directory = fs::canonicalize(directory).map_err(arrow_error)?;
        let lease = File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(directory.join("change-stages-writer.lock"))
            .map_err(arrow_error)?;
        lease.try_lock().map_err(|e| {
            Error::new(
                ErrorCode::Conflict,
                format!("global SQL writer has not retired: {e}"),
            )
        })?;
        let owner = directory.join("change-stages-identity.json");
        if owner.try_exists().map_err(arrow_error)? {
            let identity: Identity = decode(&owner)?;
            if identity.version != 1 || identity.fingerprint != fingerprint {
                return Err(Error::validation("global SQL lineage changed identity"));
            }
        } else {
            if restore.is_some()
                || fs::read_dir(&directory).map_err(arrow_error)?.any(|e| {
                    e.is_ok_and(|e| {
                        (e.file_name().to_string_lossy().starts_with(PREFIX)
                            || e.file_name()
                                .to_string_lossy()
                                .starts_with("change-stage-release-"))
                            && e.file_name() != "change-stages-writer.lock"
                    })
                })
            {
                return Err(Error::validation("global SQL lineage lost its identity"));
            }
            storage::atomic_publish(
                &owner,
                &encode(&Identity {
                    version: 1,
                    fingerprint: fingerprint.clone(),
                })?,
            )?;
        }
        let mut entries = vec![];
        for entry in fs::read_dir(&directory).map_err(arrow_error)? {
            let entry = entry.map_err(arrow_error)?;
            let name = entry.file_name().to_string_lossy().into_owned();
            let Some(number) = name
                .strip_prefix(PREFIX)
                .and_then(|s| s.strip_suffix(".json"))
            else {
                continue;
            };
            if number == "identity" {
                continue;
            }
            let epoch: u64 = number.parse().map_err(arrow_error)?;
            if name != format!("{PREFIX}{epoch:020}.json")
                || !entry.file_type().map_err(arrow_error)?.is_file()
            {
                return Err(Error::validation("invalid global decision filename/type"));
            }
            entries.push((epoch, entry.path()));
        }
        entries.sort_by_key(|(id, _)| *id);
        let mut latest = None;
        for (epoch, location) in entries {
            let d = read(&location.to_string_lossy(), control)?;
            if d.round.epoch != epoch || d.spec.fingerprint()? != fingerprint {
                return Err(Error::validation(
                    "global decision filename/identity mismatch",
                ));
            }
            d.follows(latest.as_ref())?;
            latest = Some(d);
        }
        if latest.as_ref().map(|d| d.round.epoch) != restore {
            return Err(Error::validation(
                "global SQL restore must name the latest durable epoch",
            ));
        }
        Ok(Self {
            directory,
            spec,
            latest,
            committed: 0,
            uncertain: false,
            _lease: lease,
        })
    }
    pub fn latest(&self) -> Option<&Decision> {
        self.latest.as_ref()
    }
    pub fn begin(
        &self,
        command: &SnapshotCommand,
        coordinator_id: String,
        participants: Vec<Participant>,
    ) -> Result<Collector> {
        if self.uncertain
            || self
                .latest
                .as_ref()
                .is_some_and(|d| d.round.epoch != self.committed || d.round.kind == "final")
        {
            return Err(Error::validation(
                "global SQL decision requires reconciliation or is terminal",
            ));
        }
        let epoch = self
            .latest
            .as_ref()
            .map_or(0, |d| d.round.epoch)
            .checked_add(1)
            .ok_or_else(|| Error::validation("global epoch overflow"))?;
        Collector::new(
            self.spec.clone(),
            Round::new(epoch, command, coordinator_id, participants),
        )
    }
    pub fn publish(
        &mut self,
        collector: Collector,
        control: &dyn ExecutionControl,
    ) -> Result<CheckpointInfo> {
        self.publish_observed(collector, control, || {})
    }
    /// Once publication is attempted, any error requires dropping the lease and
    /// rediscovering disk state. It cannot authorize participant release.
    pub fn publish_observed(
        &mut self,
        collector: Collector,
        control: &dyn ExecutionControl,
        before_publish: impl FnOnce(),
    ) -> Result<CheckpointInfo> {
        if self.uncertain
            || self
                .latest
                .as_ref()
                .is_some_and(|d| d.round.epoch != self.committed)
        {
            return Err(Error::validation("global decision is not reconciled"));
        }
        let decision = collector.finish()?;
        if decision.spec.fingerprint()? != self.spec.fingerprint()? {
            return Err(Error::validation("foreign global SQL collector"));
        }
        decision.follows(self.latest.as_ref())?;
        decision.validate(&self.directory, control)?;
        let bytes = encode(&decision)?;
        let location = path(&self.directory, decision.round.epoch);
        before_publish();
        self.uncertain = true;
        storage::atomic_publish(&location, &bytes)?;
        self.latest = Some(decision);
        self.uncertain = false;
        describe(self.latest.as_ref().unwrap(), &location)
    }
    pub fn reconcile(
        &mut self,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
    ) -> Result<CommittedRound> {
        if self.uncertain {
            return Err(Error::validation(
                "uncertain global publication requires reopening lineage",
            ));
        }
        let decision = self
            .latest
            .as_ref()
            .ok_or_else(|| Error::validation("no durable global SQL decision"))?;
        decision.validate(&self.directory, control)?;
        let info = describe(decision, &path(&self.directory, decision.round.epoch))?;
        observer.checkpoint_decided(&info)?;
        decision.output()?.commit()?;
        observer.checkpoint_committed(&info)?;
        observer.checkpoint_reported(&info)?;
        let token = CommittedRound {
            epoch: decision.round.epoch,
            round_sha256: decision.round.fingerprint(&decision.spec)?,
        };
        let receipt = ReleaseReceipt {
            version: 1,
            profile: "sql_change_stages_release".into(),
            epoch: token.epoch,
            round_sha256: token.round_sha256.clone(),
            decision_sha256: storage::hash_file(&path(&self.directory, token.epoch))?,
        };
        let bytes = encode(&receipt)?;
        let receipt_path = release_location(&self.directory, token.epoch);
        if receipt_path.try_exists().map_err(arrow_error)? {
            if fs::read(&receipt_path).map_err(arrow_error)? != bytes {
                return Err(Error::validation("conflicting global release receipt"));
            }
            File::open(&self.directory)
                .and_then(|f| f.sync_all())
                .map_err(arrow_error)?;
        } else {
            storage::atomic_publish(&receipt_path, &bytes)?;
        }
        self.committed = token.epoch;
        Ok(token)
    }
}
pub fn describe(d: &Decision, location: &Path) -> Result<CheckpointInfo> {
    let metadata_bytes = fs::metadata(location).map_err(arrow_error)?.len();
    let state_bytes = d.state_refs().iter().try_fold(0u64, |n, s| {
        n.checked_add(s.bytes)
            .ok_or_else(|| Error::validation("global state size overflow"))
    })?;
    let sink_bytes = d
        .output()?
        .prepared
        .as_ref()
        .map(|p| {
            fs::metadata(&p.published)
                .or_else(|_| fs::metadata(&p.pending))
                .map(|m| m.len())
                .map_err(arrow_error)
        })
        .transpose()?
        .unwrap_or(0);
    let bytes = metadata_bytes
        .checked_add(state_bytes)
        .and_then(|n| n.checked_add(sink_bytes))
        .ok_or_else(|| Error::validation("global snapshot size overflow"))?;
    Ok(CheckpointInfo {
        id: d.round.epoch,
        location: location.to_string_lossy().into_owned(),
        kind: old::snapshot_kind(&d.round.kind)?,
        source_offset: d.source_cut()?.input_rows,
        source_partitions: vec![],
        bytes,
        metadata_bytes,
        state_bytes,
        sink_bytes,
        created_at: d.created_at,
        is_latest: true,
    })
}

/// Shared path contract for staged SQL admission, discovery and explicit restore.
pub fn directory(context: &ExecutionContext) -> Result<PathBuf> {
    if let Some(location) = &context.restore_from {
        return Path::new(location)
            .parent()
            .filter(|p| p.is_absolute())
            .map(Path::to_owned)
            .ok_or_else(|| Error::validation("staged restore requires an absolute decision path"));
    }
    if context.job_id.is_empty()
        || context.job_id.contains(['/', '\\'])
        || matches!(context.job_id.as_str(), "." | "..")
    {
        return Err(Error::validation("staged execution requires a safe Job ID"));
    }
    let root = Path::new(
        context
            .checkpoint_root
            .as_deref()
            .ok_or_else(|| Error::validation("staged execution requires checkpoint root"))?,
    );
    Ok(root.join(&context.job_id).join("staged-change-task"))
}
/// A new owner may discover a cut only after the previous global owner and all
/// task writers have released their local leases. Missing latest cuts are not
/// silently replaced by an older one; callers compare their durable last_point.
pub fn latest_sql(
    context: &ExecutionContext,
    control: &dyn ExecutionControl,
) -> Result<Option<(String, CheckpointInfo)>> {
    let directory = directory(context)?;
    fs::create_dir_all(&directory).map_err(arrow_error)?;
    let directory = fs::canonicalize(directory).map_err(arrow_error)?;
    let mut leases = Vec::new();
    let mut paths = vec![directory.join("change-stages-writer.lock")];
    let tasks = directory.join("worker-tasks");
    if tasks.try_exists().map_err(arrow_error)? {
        for entry in fs::read_dir(&tasks).map_err(arrow_error)? {
            let entry = entry.map_err(arrow_error)?;
            if entry.file_type().map_err(arrow_error)?.is_dir() {
                paths.push(entry.path().join("writer.lock"));
            }
        }
    }
    paths.sort();
    for path in paths {
        if control.cancelled() {
            return Err(Error::new(
                ErrorCode::Cancelled,
                "staged recovery cancelled",
            ));
        }
        let file = File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)
            .map_err(arrow_error)?;
        file.try_lock().map_err(|e| {
            Error::new(
                ErrorCode::Conflict,
                format!("previous staged writer has not retired: {e}"),
            )
        })?;
        leases.push(file);
    }
    let mut latest = None;
    for entry in fs::read_dir(&directory).map_err(arrow_error)? {
        let entry = entry.map_err(arrow_error)?;
        if let Some(epoch) = entry
            .file_name()
            .to_str()
            .and_then(|n| n.strip_prefix(PREFIX))
            .and_then(|n| n.strip_suffix(".json"))
            .and_then(|n| n.parse::<u64>().ok())
            && latest.as_ref().is_none_or(|(old, _)| epoch > *old)
        {
            latest = Some((epoch, entry.path()));
        }
    }
    latest
        .map(|(epoch, path)| {
            let location = path.to_string_lossy().into_owned();
            let d = read(&location, control)?;
            if d.round.epoch != epoch || d.spec.submission.sql != context.sql {
                return Err(Error::validation(
                    "discovered staged decision changed epoch or SQL",
                ));
            }
            Ok((location, describe(&d, &path)?))
        })
        .transpose()
}

//! Single durable decision and idempotent reconciliation for partitioned SQL.
//! Holding this local lineage lock is not a consensus/HA fencing mechanism.
use crate::{
    change_task_checkpoint as old,
    columnar::arrow_error,
    keyed_sql_checkpoint::{Collector, Decision, Round, Spec, TaskParticipant as Participant},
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
const PREFIX: &str = "keyed-sql-";
pub fn directory(context: &ExecutionContext) -> Result<PathBuf> {
    if let Some(location) = &context.restore_from {
        return Path::new(location)
            .parent()
            .filter(|p| p.is_absolute())
            .map(Path::to_owned)
            .ok_or_else(|| Error::validation("keyed restore requires an absolute decision path"));
    }
    if context.job_id.is_empty()
        || context.job_id.contains(['/', '\\'])
        || matches!(context.job_id.as_str(), "." | "..")
    {
        return Err(Error::validation("keyed execution requires a safe Job ID"));
    }
    let root = context
        .checkpoint_root
        .as_deref()
        .ok_or_else(|| Error::validation("keyed execution requires checkpoint root"))?;
    Ok(Path::new(root)
        .join(&context.job_id)
        .join("keyed-change-task"))
}
/// Discover only after the previous global writer and all stable role/group
/// writers have exited. Unreachable RPC alone is never proof of retirement.
pub fn latest_sql(
    context: &ExecutionContext,
    c: &dyn ExecutionControl,
) -> Result<Option<(String, CheckpointInfo)>> {
    let directory = directory(context)?;
    fs::create_dir_all(&directory).map_err(arrow_error)?;
    let directory = fs::canonicalize(directory).map_err(arrow_error)?;
    let mut paths = vec![directory.join("keyed-sql-writer.lock")];
    let roles = directory.join("keyed-worker-leases");
    if roles.try_exists().map_err(arrow_error)? {
        for entry in fs::read_dir(roles).map_err(arrow_error)? {
            let entry = entry.map_err(arrow_error)?;
            if !entry.file_type().map_err(arrow_error)?.is_file() {
                return Err(Error::validation(
                    "keyed writer lease is not a regular file",
                ));
            }
            paths.push(entry.path());
        }
    }
    paths.sort();
    let mut leases = vec![];
    for path in paths {
        if c.cancelled() {
            return Err(Error::new(ErrorCode::Cancelled, "keyed recovery cancelled"));
        }
        if path.try_exists().map_err(arrow_error)?
            && !fs::symlink_metadata(&path).map_err(arrow_error)?.is_file()
        {
            return Err(Error::validation(
                "keyed writer lease is not a regular file",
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
                format!("previous keyed writer has not retired: {e}"),
            )
        })?;
        leases.push(file);
    }
    let mut latest = None;
    for entry in fs::read_dir(&directory).map_err(arrow_error)? {
        let entry = entry.map_err(arrow_error)?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some(number) = name
            .strip_prefix(PREFIX)
            .and_then(|s| s.strip_suffix(".json"))
        {
            if number == "identity" || number.starts_with("release-") {
                continue;
            }
            let epoch: u64 = number.parse().map_err(arrow_error)?;
            if name != format!("{PREFIX}{epoch:020}.json")
                || !entry.file_type().map_err(arrow_error)?.is_file()
            {
                return Err(Error::validation("invalid keyed decision filename/type"));
            }
            if latest.as_ref().is_none_or(|(old, _)| epoch > *old) {
                latest = Some((epoch, entry.path()));
            }
        }
    }
    latest
        .map(|(epoch, path)| {
            let location = path.to_string_lossy().into_owned();
            let d = read(&location, c)?;
            if d.round.epoch != epoch || d.spec.submission.sql != context.sql {
                return Err(Error::validation(
                    "discovered keyed decision changed epoch or SQL",
                ));
            }
            Ok((location, describe(&d, &path)?))
        })
        .transpose()
}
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
        profile: "sql_keyed_change_stages_manifest".into(),
        sha256: storage::hash_bytes(payload.as_bytes()),
        payload,
    })
    .map_err(arrow_error)?;
    if bytes.len() as u64 > LIMIT {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "keyed SQL manifest exceeds 16 MiB",
        ));
    }
    Ok(bytes)
}
fn decode<T: DeserializeOwned>(path: &Path) -> Result<T> {
    if fs::metadata(path).map_err(arrow_error)?.len() > LIMIT {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "keyed SQL manifest exceeds 16 MiB",
        ));
    }
    let e: Envelope =
        serde_json::from_slice(&fs::read(path).map_err(arrow_error)?).map_err(arrow_error)?;
    if e.version != 1
        || e.profile != "sql_keyed_change_stages_manifest"
        || storage::hash_bytes(e.payload.as_bytes()) != e.sha256
    {
        return Err(Error::validation(
            "keyed SQL manifest profile/checksum mismatch",
        ));
    }
    serde_json::from_str(&e.payload).map_err(arrow_error)
}
fn path(directory: &Path, epoch: u64) -> PathBuf {
    directory.join(format!("{PREFIX}{epoch:020}.json"))
}
/// Role admission uses metadata plus its own state import. This does not
/// replace the coordinator's complete state/output audit in read/Lineage.
/// Offline maintenance needs proof the previous keyed writer retired. The
/// maintenance sweep only removes files no retained decision references, so
/// it never needs the per-role Worker leases.
pub fn acquire_for_disposal(directory: &Path) -> Result<File> {
    let directory = fs::canonicalize(directory).map_err(arrow_error)?;
    let lease = File::options()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(directory.join("keyed-sql-writer.lock"))
        .map_err(arrow_error)?;
    lease.try_lock().map_err(|e| {
        Error::new(
            ErrorCode::Conflict,
            format!("keyed SQL writer has not retired: {e}"),
        )
    })?;
    Ok(lease)
}
pub fn read_metadata(location: &str, c: &dyn ExecutionControl) -> Result<Decision> {
    if c.cancelled() {
        return Err(Error::new(
            ErrorCode::Cancelled,
            "keyed metadata read cancelled",
        ));
    }
    let path = fs::canonicalize(location).map_err(arrow_error)?;
    let d: Decision = decode(&path)?;
    if path.file_name() != self::path(path.parent().unwrap(), d.round.epoch).file_name() {
        return Err(Error::validation("keyed metadata filename mismatch"));
    }
    d.validate_metadata()?;
    Ok(d)
}
/// A task verifies the exact global receipt and committed output without
/// opening another Owner's state files. Its local preparation is checked again
/// by the task control before releasing any input.
pub fn read_prepared_commit(
    location: &str,
    c: &dyn ExecutionControl,
) -> Result<(CommittedRound, Decision)> {
    let location = fs::canonicalize(location).map_err(arrow_error)?;
    let r: ReleaseReceipt = decode(&location)?;
    let dir = location.parent().unwrap();
    if r.version != 1
        || r.profile != "sql_keyed_change_stages_release"
        || location != release_location(dir, r.epoch)
    {
        return Err(Error::validation(
            "keyed release metadata identity mismatch",
        ));
    }
    let point = path(dir, r.epoch);
    if storage::hash_file(&point)? != r.decision_sha256 {
        return Err(Error::validation(
            "keyed release metadata decision mismatch",
        ));
    }
    let d = read_metadata(&point.to_string_lossy(), c)?;
    if d.round.fingerprint(&d.spec)? != r.round_sha256 {
        return Err(Error::validation("keyed release metadata round mismatch"));
    }
    for f in &d.output()?.files {
        if c.cancelled() {
            return Err(Error::new(
                ErrorCode::Cancelled,
                "keyed output verification cancelled",
            ));
        }
        if storage::hash_file(Path::new(&f.path))? != f.sha256 {
            return Err(Error::validation("keyed release output not committed"));
        }
    }
    Ok((
        CommittedRound {
            epoch: r.epoch,
            round_sha256: r.round_sha256,
        },
        d,
    ))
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
    directory.join(format!("keyed-sql-release-{epoch:020}.json"))
}
/// Import an on-disk release receipt in another process. The receipt is only
/// published after all global callbacks succeed, and binds the exact immutable
/// decision. A decision file alone never authorizes input release.
pub fn read_committed(location: &str, control: &dyn ExecutionControl) -> Result<CommittedRound> {
    read_committed_decision(location, control).map(|(token, _)| token)
}
pub fn read_committed_decision(
    location: &str,
    control: &dyn ExecutionControl,
) -> Result<(CommittedRound, Decision)> {
    let location = fs::canonicalize(location).map_err(arrow_error)?;
    let receipt: ReleaseReceipt = decode(&location)?;
    let directory = location.parent().unwrap();
    if receipt.version != 1
        || receipt.profile != "sql_keyed_change_stages_release"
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
    Ok((
        CommittedRound {
            epoch: receipt.epoch,
            round_sha256: receipt.round_sha256,
        },
        decision,
    ))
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
            .open(directory.join("keyed-sql-writer.lock"))
            .map_err(arrow_error)?;
        lease.try_lock().map_err(|e| {
            Error::new(
                ErrorCode::Conflict,
                format!("keyed SQL writer has not retired: {e}"),
            )
        })?;
        let owner = directory.join("keyed-sql-identity.json");
        if owner.try_exists().map_err(arrow_error)? {
            let identity: Identity = decode(&owner)?;
            if identity.version != 1 || identity.fingerprint != fingerprint {
                return Err(Error::validation("keyed SQL lineage changed identity"));
            }
        } else {
            if restore.is_some()
                || fs::read_dir(&directory).map_err(arrow_error)?.any(|e| {
                    e.is_ok_and(|e| {
                        let name = e.file_name();
                        // Locks alone are not evidence that decisions existed;
                        // tombstones and disposal facts are.
                        (name.to_string_lossy().starts_with(PREFIX)
                            || name.to_string_lossy().starts_with("keyed-sql-release-")
                            || name.to_string_lossy().starts_with("keyed-retired-")
                            || name.to_string_lossy().starts_with("keyed-disposal-"))
                            && name != "keyed-sql-writer.lock"
                            && name != "keyed-maintenance.lock"
                    })
                })
            {
                return Err(Error::validation("keyed SQL lineage lost its identity"));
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
            if number == "identity" || number.starts_with("release-") {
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
        // Maintenance may retire periodic decisions anywhere in the chain,
        // including before the earliest survivor. Every skipped epoch needs a
        // strict tombstone; anything else is a corrupted chain.
        let mut expected = 1_u64;
        for (epoch, location) in entries {
            let d = read(&location.to_string_lossy(), control)?;
            if d.round.epoch != epoch || d.spec.fingerprint()? != fingerprint {
                return Err(Error::validation(
                    "global decision filename/identity mismatch",
                ));
            }
            let retired = epoch > expected;
            if retired
                && (expected..epoch).any(|gap| {
                    !matches!(
                        crate::keyed_disposal::tombstone_valid(&directory, gap),
                        Ok(true)
                    )
                })
            {
                return Err(Error::validation(
                    "keyed history skips an epoch without a retirement tombstone",
                ));
            }
            d.follows(latest.as_ref(), retired)?;
            expected = epoch + 1;
            latest = Some(d);
        }
        if latest.as_ref().map(|d| d.round.epoch) != restore {
            return Err(Error::validation(
                "keyed SQL restore must name the latest durable epoch",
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
        parallelism: u16,
        participants: Vec<Participant>,
    ) -> Result<Collector> {
        if self.uncertain
            || self
                .latest
                .as_ref()
                .is_some_and(|d| d.round.epoch != self.committed || d.round.kind == "final")
        {
            return Err(Error::validation(
                "keyed SQL decision requires reconciliation or is terminal",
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
            Round::new(epoch, command, coordinator_id, parallelism, participants),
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
            return Err(Error::validation("foreign keyed SQL collector"));
        }
        decision.follows(self.latest.as_ref(), false)?;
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
            .ok_or_else(|| Error::validation("no durable keyed SQL decision"))?;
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
            profile: "sql_keyed_change_stages_release".into(),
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
    let source_cut = d.source_cut()?;
    let mut source_partitions = vec![];
    for source in &source_cut.inputs {
        if let Some(kafka) = &source.state.kafka {
            source_partitions.extend(kafka.partitions.iter().map(|p| SourcePartitionOffset {
                source: format!("{}:{}", source.path, kafka.topic),
                partition: p.partition,
                next_offset: p.next_offset,
                stop_offset: p.stop_offset,
            }));
        }
    }
    Ok(CheckpointInfo {
        id: d.round.epoch,
        location: location.to_string_lossy().into_owned(),
        kind: old::snapshot_kind(&d.round.kind)?,
        source_offset: source_cut.input_rows,
        source_partitions,
        bytes,
        metadata_bytes,
        state_bytes,
        sink_bytes,
        created_at: d.created_at,
        is_latest: true,
    })
}

//! Local change-task decisions: graph state, external Source positions and
//! staged change-log publication. This is not a legacy CPF extension.
use crate::{
    change_graph::{ChangeGraphRuntime, ChangeGraphSnapshot, OperatorSnapshot},
    change_task_wire,
    columnar::arrow_error,
    file_staging::Owner,
    plan_wire,
    sink::PreparedFile,
    storage,
    stream_state::StreamCut,
    wire::v1,
};
use lume_application::*;
use lume_core::*;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    fs::{self, File},
    path::{Path, PathBuf},
};
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StateConfig {
    pub backend: String,
    pub cache_bytes: usize,
    pub local_directory: Option<String>,
}
impl StateConfig {
    pub fn encode(c: &lume_application::StateConfig) -> Self {
        Self {
            backend: match c.backend {
                StateBackend::Memory => "memory",
                StateBackend::Disk => "disk",
            }
            .into(),
            cache_bytes: c.cache_bytes,
            local_directory: c.local_directory.clone(),
        }
    }
    pub fn decode(&self) -> Result<lume_application::StateConfig> {
        Ok(lume_application::StateConfig {
            backend: match self.backend.as_str() {
                "memory" => StateBackend::Memory,
                "disk" => StateBackend::Disk,
                _ => return Err(Error::unsupported("unknown change-task state backend")),
            },
            cache_bytes: self.cache_bytes,
            local_directory: self.local_directory.clone(),
        })
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogFile {
    pub epoch: u64,
    pub path: String,
    pub sha256: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Submission {
    pub plan: plan_wire::Plan,
    pub sql: String,
}
impl Submission {
    pub fn graph(&self) -> Result<ChangeGraph> {
        if !matches!(self.plan, plan_wire::Plan::V9(_)) {
            return Err(Error::validation("SQL change task requires Plan9"));
        }
        let p = self.plan.clone().decode()?;
        if p.sink.as_ref().is_some_and(|t| {
            !matches!(
                t.options.get("connector").map(String::as_str),
                Some("print" | "blackhole")
            )
        }) {
            return Err(Error::unsupported(
                "SQL change task currently supports SELECT/print/blackhole; updating external Sinks need their own changelog contract",
            ));
        }
        plan_wire::v9::graph(&p)
    }
}
fn submission<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<Submission>, D::Error> {
    Submission::deserialize(d).map(Some)
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Decision {
    pub version: u32,
    pub profile: String,
    #[serde(
        default,
        deserialize_with = "submission",
        skip_serializing_if = "Option::is_none"
    )]
    pub submission: Option<Submission>,
    pub id: u64,
    pub created_at: u64,
    pub job_id: String,
    pub kind: String,
    pub fingerprint: String,
    pub graph: change_task_wire::Graph,
    pub config: v1::SessionConfig,
    pub state_config: StateConfig,
    pub sources: StreamCut,
    pub relation: ChangeGraphSnapshot,
    pub sink_root: String,
    pub prepared: Option<PreparedFile>,
    pub files: Vec<LogFile>,
    pub batches: u64,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    version: u32,
    sha256: String,
    payload: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Identity {
    version: u32,
    job_id: String,
    fingerprint: String,
}
pub(crate) struct Lineage {
    pub directory: PathBuf,
    _lease: File,
}
pub fn fingerprint(
    graph: &change_task_wire::Graph,
    sink_root: &str,
    timezone: &str,
) -> Result<String> {
    Ok(storage::hash_bytes(
        &serde_json::to_vec(&(1u32, "local_change_task", graph, sink_root, timezone))
            .map_err(arrow_error)?,
    ))
}
pub(crate) fn bound_fingerprint(
    graph: &change_task_wire::Graph,
    sink_root: &str,
    timezone: &str,
    submission: Option<&Submission>,
) -> Result<String> {
    let base = fingerprint(graph, sink_root, timezone)?;
    match submission {
        None => Ok(base),
        Some(s) => Ok(storage::hash_bytes(
            &serde_json::to_vec(&(2u32, "sql_change_task", base, s)).map_err(arrow_error)?,
        )),
    }
}
/// Probe only the declared profile; complete validation follows before use.
pub(crate) fn is_sql(location: &str) -> bool {
    // A probe must preserve the legacy reader's limits and diagnostics. It is
    // not the validator; malformed/large/absent documents go to that reader.
    if fs::metadata(location).map_or(true, |m| m.len() > 16 * 1024 * 1024) {
        return false;
    }
    let Ok(value) = decode::<serde_json::Value>(Path::new(location)) else {
        return false;
    };
    value.get("profile").and_then(|v| v.as_str()) == Some("sql_change_task")
}

pub fn kind(k: SnapshotKind) -> &'static str {
    match k {
        SnapshotKind::Checkpoint => "checkpoint",
        SnapshotKind::Savepoint => "savepoint",
        SnapshotKind::Stop => "stop",
        SnapshotKind::Final => "final",
    }
}
/// The native lineage is independent of legacy CPF checkpoint directories.
pub fn directory(context: &ExecutionContext) -> Result<PathBuf> {
    if let Some(location) = &context.restore_from {
        return Path::new(location)
            .parent()
            .map(Path::to_owned)
            .ok_or_else(|| Error::validation("native SQL snapshot has no directory"));
    }
    if context.job_id.is_empty() || context.job_id.contains(['/', '\\']) || context.job_id == ".." {
        return Err(Error::validation("native SQL lineage needs a safe job id"));
    }
    Ok(Path::new(
        context
            .checkpoint_root
            .as_deref()
            .ok_or_else(|| Error::validation("native SQL lineage needs durable storage"))?,
    )
    .join(&context.job_id)
    .join("local-change-task"))
}
/// Read after retirement under the same native writer lock, including the
/// pre-genesis case. No decision means a durable initializer may resume pinning.
pub fn latest_sql(context: &ExecutionContext) -> Result<Option<(String, CheckpointInfo)>> {
    let directory = directory(context)?;
    fs::create_dir_all(&directory).map_err(arrow_error)?;
    let lock = File::options()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(directory.join("change-task-writer.lock"))
        .map_err(arrow_error)?;
    lock.try_lock().map_err(|e| {
        Error::new(
            ErrorCode::Conflict,
            format!("native SQL writer has not retired: {e}"),
        )
    })?;
    let list = decisions(&directory)?;
    list.last()
        .map(|(path, d)| {
            if d.submission.is_none() {
                return Err(Error::validation(
                    "native SQL lineage contains a standalone task",
                ));
            }
            let path = fs::canonicalize(path).map_err(arrow_error)?;
            let point = describe(d, &path)?;
            Ok((path.to_string_lossy().into_owned(), point))
        })
        .transpose()
}
pub fn snapshot_kind(k: &str) -> Result<SnapshotKind> {
    Ok(match k {
        "checkpoint" => SnapshotKind::Checkpoint,
        "savepoint" => SnapshotKind::Savepoint,
        "stop" => SnapshotKind::Stop,
        "final" => SnapshotKind::Final,
        _ => return Err(Error::validation("invalid change-task decision kind")),
    })
}
fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    let payload = serde_json::to_string(value).map_err(arrow_error)?;
    let bytes = serde_json::to_vec(&Envelope {
        version: 1,
        sha256: storage::hash_bytes(payload.as_bytes()),
        payload,
    })
    .map_err(arrow_error)?;
    if bytes.len() > 16 * 1024 * 1024 {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "change-task manifest exceeds 16 MiB",
        ));
    }
    Ok(bytes)
}
fn decode<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T> {
    if fs::metadata(path).map_err(arrow_error)?.len() > 16 * 1024 * 1024 {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "change-task manifest exceeds 16 MiB",
        ));
    }
    let e: Envelope =
        serde_json::from_slice(&fs::read(path).map_err(arrow_error)?).map_err(arrow_error)?;
    if e.version != 1 || storage::hash_bytes(e.payload.as_bytes()) != e.sha256 {
        return Err(Error::validation(
            "change-task manifest checksum/version mismatch",
        ));
    }
    serde_json::from_str(&e.payload).map_err(arrow_error)
}
pub fn read(location: &str) -> Result<Decision> {
    let path = fs::canonicalize(location).map_err(arrow_error)?;
    let d: Decision = decode(&path)?;
    validate(&d, path.parent().unwrap())?;
    Ok(d)
}
fn state_refs(d: &Decision) -> Vec<&crate::state::StateSnapshot> {
    std::iter::once(&d.relation.ledger)
        .chain(d.relation.operators.values().map(|s| match s {
            OperatorSnapshot::Join(j) => &j.state,
            OperatorSnapshot::Aggregate(a) => &a.state,
        }))
        .collect()
}
pub fn validate(d: &Decision, directory: &Path) -> Result<()> {
    let graph = d.graph.clone().decode()?;
    let config: SessionConfig = d.config.clone().into();
    d.state_config.decode()?;
    let kind = snapshot_kind(&d.kind)?;
    if !matches!(
        (d.version, d.profile.as_str(), d.submission.is_some()),
        (1, "local_change_task", false) | (2, "sql_change_task", true)
    ) || d.id == 0
        || d.job_id.is_empty()
        || config.mode != ExecutionMode::Streaming
        || config.parallelism != 1
        || config.memory_limit_bytes < 2 * 1024 * 1024
        || config.checkpoint_interval_ms == Some(0)
        || d.fingerprint
            != bound_fingerprint(
                &d.graph,
                &d.sink_root,
                &config.timezone,
                d.submission.as_ref(),
            )?
        || d.relation.ports.len() != graph.ports.len()
        || d.relation.outputs.len() != graph.nodes.len()
    {
        return Err(Error::validation(
            "change-task decision identity/profile mismatch",
        ));
    }
    if let Some(submission) = &d.submission {
        let expected = change_task_wire::Graph::encode(&submission.graph()?)?;
        if serde_json::to_vec(&expected).map_err(arrow_error)?
            != serde_json::to_vec(&d.graph).map_err(arrow_error)?
        {
            return Err(Error::validation(
                "SQL submission differs from the task graph",
            ));
        }
    }
    let sources = graph
        .ports
        .iter()
        .map(|p| (p.path.clone(), &p.source))
        .collect::<Vec<_>>();
    d.sources.validate_sources(&sources)?;
    for (raw, logical) in d.sources.inputs.iter().zip(&d.relation.ports) {
        if raw.delivered != raw.state.offset
            || raw.state.offset != logical.sequence
            || raw.ended != logical.ended
            || logical.tally.removed != 0
            || logical.tally.added != raw.state.offset
        {
            return Err(Error::validation(
                "change-task raw position differs from graph port cut",
            ));
        }
    }
    if kind == SnapshotKind::Final && d.sources.inputs.iter().any(|s| !s.ended)
        || d.relation.emitted != d.relation.outputs[graph.root].total()?
    {
        return Err(Error::validation("change-task final/cursor mismatch"));
    }
    let directory = fs::canonicalize(directory).map_err(arrow_error)?;
    let root = fs::canonicalize(&d.sink_root).map_err(arrow_error)?;
    if root.to_string_lossy() != d.sink_root {
        return Err(Error::validation("change-task sink root was redirected"));
    }
    for s in state_refs(d) {
        let path = fs::canonicalize(&s.path).map_err(arrow_error)?;
        if !path.starts_with(&directory)
            || fs::metadata(&path).map_err(arrow_error)?.len() != s.bytes
            || storage::hash_file(&path)? != s.sha256
        {
            return Err(Error::validation(
                "change-task immutable graph state reference mismatch",
            ));
        }
    }
    let owner = Owner::load(&directory)?
        .ok_or_else(|| Error::validation("change-task sink staging has no owner"))?;
    // Commit may remove a leftover pending alias before Sources are reopened.
    // Validate the owned staging directory before any such effect, even when
    // this decision's output has already been published.
    owner.existing_stage()?;
    if owner.stage().parent() != Some(root.as_path()) {
        return Err(Error::validation(
            "change-task sink staging belongs to another root",
        ));
    }
    if let Some(p) = &d.prepared
        && (Path::new(&p.pending).parent() != Some(owner.stage().as_path())
            || Path::new(&p.published).parent() != Some(root.as_path())
            || d.files
                .last()
                .is_none_or(|f| f.epoch != d.id || f.path != p.published || f.sha256 != p.sha256))
    {
        return Err(Error::validation(
            "change-task prepared sink identity mismatch",
        ));
    }
    let mut epoch = 0;
    let mut paths = BTreeSet::new();
    for file in &d.files {
        let path = &file.path;
        let hash = &file.sha256;
        if file.epoch <= epoch
            || file.epoch > d.id
            || !paths.insert(path)
            || Path::new(path).parent() != Some(root.as_path())
            || hash.len() != 64
            || !hash.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(Error::validation(
                "invalid ordered change-task output reference",
            ));
        }
        epoch = file.epoch;
        let pending = d.prepared.as_ref().filter(|p| p.published == *path);
        let actual = if Path::new(path).exists() {
            storage::hash_file(Path::new(path))?
        } else if let Some(p) = pending {
            storage::hash_file(Path::new(&p.pending))?
        } else {
            return Err(Error::validation("change-task committed output is missing"));
        };
        if actual != *hash {
            return Err(Error::validation("change-task output checksum mismatch"));
        }
    }

    Ok(())
}
pub fn validate_relation(
    d: &Decision,
    directory: &Path,
    control: &dyn ExecutionControl,
) -> Result<()> {
    let mut config: SessionConfig = d.config.clone().into();
    config.state = d.state_config.decode()?;
    config.memory_limit_bytes = config.memory_limit_bytes / 4 * 3;
    ChangeGraphRuntime::open(
        d.graph.clone().decode()?,
        &config,
        Some(directory),
        Some(&d.relation),
        control,
    )?;
    Ok(())
}
pub(crate) fn decisions(directory: &Path) -> Result<Vec<(PathBuf, Decision)>> {
    let mut list = vec![];
    for entry in fs::read_dir(directory).map_err(arrow_error)? {
        let entry = entry.map_err(arrow_error)?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some(id) = name
            .strip_prefix("change-task-")
            .and_then(|s| s.strip_suffix(".json"))
        {
            let n = id.parse::<u64>().map_err(arrow_error)?;
            if name != format!("change-task-{n:020}.json")
                || !entry.file_type().map_err(arrow_error)?.is_file()
            {
                return Err(Error::validation("invalid change-task decision filename"));
            }
            let d = read(&entry.path().to_string_lossy())?;
            if d.id != n {
                return Err(Error::validation("change-task filename/id mismatch"));
            }
            list.push((entry.path(), d));
        }
    }
    list.sort_by_key(|(_, d)| d.id);
    for (index, (_, current)) in list.iter().enumerate() {
        if current.id != index as u64 + 1 {
            return Err(Error::validation("change-task decision history has a gap"));
        }
        if index == 0 {
            if current.kind != "checkpoint"
                || current.sources.input_rows != 0
                || current.relation.emitted != 0
                || !current.files.is_empty()
            {
                return Err(Error::validation(
                    "change task is missing its initial zero cut",
                ));
            }
        } else {
            let previous = &list[index - 1].1;
            if previous.kind == "final"
                || previous.job_id != current.job_id
                || previous.fingerprint != current.fingerprint
                || previous.files.len() > current.files.len()
                || serde_json::to_vec(&previous.files).map_err(arrow_error)?
                    != serde_json::to_vec(&current.files[..previous.files.len()])
                        .map_err(arrow_error)?
                || previous.relation.emitted > current.relation.emitted
            {
                return Err(Error::validation(
                    "change-task decision history forks its identity/output prefix",
                ));
            }
            for (before, after) in previous.sources.inputs.iter().zip(&current.sources.inputs) {
                if before.state.offset > after.state.offset
                    || before.ended && !after.ended
                    || serde_json::to_vec(&before.state.files).map_err(arrow_error)?
                        != serde_json::to_vec(&after.state.files).map_err(arrow_error)?
                {
                    return Err(Error::validation(
                        "change-task Source history changed its fixed input boundary",
                    ));
                }
            }
        }
    }
    Ok(list)
}
impl Lineage {
    pub fn acquire(
        directory: &Path,
        job_id: &str,
        fingerprint: &str,
        restore: Option<u64>,
    ) -> Result<Self> {
        fs::create_dir_all(directory).map_err(arrow_error)?;
        let directory = fs::canonicalize(directory).map_err(arrow_error)?;
        let lease = File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(directory.join("change-task-writer.lock"))
            .map_err(arrow_error)?;
        lease.try_lock().map_err(|e| {
            Error::new(
                ErrorCode::Conflict,
                format!("local change task writer is active: {e}"),
            )
        })?;
        let owner = directory.join("task-identity.json");
        if owner.exists() {
            let old: Identity = decode(&owner)?;
            if old.version != 1 || old.job_id != job_id || old.fingerprint != fingerprint {
                return Err(Error::validation("change task lineage changed identity"));
            }
        } else {
            if restore.is_some() {
                return Err(Error::validation("restored task has no lineage identity"));
            }
            storage::atomic_publish(
                &owner,
                &encode(&Identity {
                    version: 1,
                    job_id: job_id.into(),
                    fingerprint: fingerprint.into(),
                })?,
            )?;
        }
        let list = decisions(&directory)?;
        if list.last().map(|(_, d)| d.id) != restore {
            return Err(Error::validation(
                "only latest change-task decision can be restored; existing task requires explicit restore",
            ));
        }
        Ok(Self {
            directory,
            _lease: lease,
        })
    }
    pub fn write_observed(
        &self,
        d: &Decision,
        before_publish: impl FnOnce(),
    ) -> Result<CheckpointInfo> {
        validate(d, &self.directory)?;
        let path = self
            .directory
            .join(format!("change-task-{:020}.json", d.id));
        let bytes = encode(d)?;
        before_publish();
        storage::atomic_publish(&path, &bytes)?;
        describe(d, &path)
    }
    pub fn cleanup_staging(&self, extra: &[String]) -> Result<()> {
        let Some(owner) = Owner::load(&self.directory)? else {
            return Ok(());
        };
        let Some(stage) = owner.existing_stage()? else {
            return Ok(());
        };
        let mut refs = BTreeSet::new();
        for path in extra {
            refs.insert(PathBuf::from(path));
        }
        for (_, d) in decisions(&self.directory)? {
            for cut in &d.sources.inputs {
                for f in &cut.state.files {
                    refs.insert(PathBuf::from(&f.path));
                }
            }
            if let Some(p) = d.prepared
                && !Path::new(&p.published).exists()
            {
                refs.insert(PathBuf::from(p.pending));
            }
        }
        for entry in fs::read_dir(&stage).map_err(arrow_error)? {
            let e = entry.map_err(arrow_error)?;
            if e.file_type().map_err(arrow_error)?.is_file()
                && e.file_name()
                    .to_str()
                    .is_some_and(crate::file_staging::pending_name)
                && !refs.contains(&e.path())
            {
                fs::remove_file(e.path()).map_err(arrow_error)?;
            }
        }
        File::open(stage)
            .and_then(|f| f.sync_all())
            .map_err(arrow_error)?;
        Ok(())
    }
}
pub fn describe(d: &Decision, path: &Path) -> Result<CheckpointInfo> {
    let metadata_bytes = fs::metadata(path).map_err(arrow_error)?.len();
    let state_bytes = state_refs(d).iter().map(|s| s.bytes).sum::<u64>();
    let sink_bytes = d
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
    Ok(CheckpointInfo {
        id: d.id,
        location: fs::canonicalize(path)
            .map_err(arrow_error)?
            .to_string_lossy()
            .into(),
        kind: snapshot_kind(&d.kind)?,
        source_offset: d.sources.input_rows,
        source_partitions: vec![],
        bytes: metadata_bytes + state_bytes + sink_bytes,
        metadata_bytes,
        state_bytes,
        sink_bytes,
        created_at: d.created_at,
        is_latest: true,
    })
}

//! Versioned local snapshots and durable commit decisions.
pub use crate::storage::{atomic_publish, hash_bytes, hash_file, now};
use crate::{
    columnar::arrow_error,
    sink::{PreparedFile, PreparedSink},
    source::SourceState,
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
pub struct MetricsWire {
    input_rows: u64,
    output_rows: u64,
    late_rows: u64,
    batches: u64,
    state_bytes: usize,
    watermark: Option<i64>,
}
impl From<&Metrics> for MetricsWire {
    fn from(m: &Metrics) -> Self {
        Self {
            input_rows: m.input_rows,
            output_rows: m.output_rows,
            late_rows: m.late_rows,
            batches: m.batches,
            state_bytes: m.state_bytes,
            watermark: m.watermark,
        }
    }
}
impl From<MetricsWire> for Metrics {
    fn from(m: MetricsWire) -> Self {
        Self {
            input_rows: m.input_rows,
            output_rows: m.output_rows,
            late_rows: m.late_rows,
            batches: m.batches,
            state_bytes: m.state_bytes,
            state_logical_bytes: 0,
            state_disk_bytes: 0,
            watermark: m.watermark,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Checkpoint,
    Savepoint,
    Stop,
    Final,
}
impl From<SnapshotKind> for Kind {
    fn from(k: SnapshotKind) -> Self {
        match k {
            SnapshotKind::Checkpoint => Self::Checkpoint,
            SnapshotKind::Savepoint => Self::Savepoint,
            SnapshotKind::Stop => Self::Stop,
            SnapshotKind::Final => Self::Final,
        }
    }
}
impl From<&Kind> for SnapshotKind {
    fn from(k: &Kind) -> Self {
        match k {
            Kind::Checkpoint => Self::Checkpoint,
            Kind::Savepoint => Self::Savepoint,
            Kind::Stop => Self::Stop,
            Kind::Final => Self::Final,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeState<S = SourceState> {
    pub source: S,
    pub groups: Vec<crate::aggregate::GroupWire>,
    pub preview: Vec<Vec<v1::Value>>,
    pub sort_buffer: Vec<Vec<v1::Value>>,
    pub distinct: BTreeSet<String>,
    pub emitted: usize,
    pub truncated: bool,
    pub metrics: MetricsWire,
    pub max_event: Option<i64>,
    pub watermark: Option<i64>,
    pub output_files: Vec<String>,
}
#[derive(Clone, Debug, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot<S = SourceState, P = PreparedSink> {
    pub version: u32,
    pub id: u64,
    pub created_at: u64,
    pub kind: Kind,
    pub terminal: bool,
    pub plan: crate::plan_wire::Plan,
    pub config: v1::SessionConfig,
    pub sql: String,
    pub state: RuntimeState<S>,
    pub prepared_sink: Option<P>,
    pub state_backend: StateConfigWire,
    pub disk_state: Option<crate::state::StateSnapshot>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub relation_cut: Option<crate::relational_state::RelCut>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stream_cut: Option<crate::stream_state::StreamCut>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub join_state: Option<crate::stream_join::JoinSnapshot>,
}
impl<'de, S: serde::de::DeserializeOwned, P: serde::de::DeserializeOwned> Deserialize<'de>
    for Snapshot<S, P>
{
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let raw = Box::<serde_json::value::RawValue>::deserialize(d)?;
        fn present<'de, D: serde::Deserializer<'de>>(d: D) -> std::result::Result<bool, D::Error> {
            serde::de::IgnoredAny::deserialize(d).map(|_| true)
        }
        #[derive(Deserialize)]
        struct Header {
            version: u32,
            #[serde(default, deserialize_with = "present")]
            relation_cut: bool,
            #[serde(default, deserialize_with = "present")]
            stream_cut: bool,
            #[serde(default, deserialize_with = "present")]
            join_state: bool,
        }
        let h: Header = serde_json::from_str(raw.get()).map_err(serde::de::Error::custom)?;
        if !matches!(h.version, 4..=12)
            || matches!(h.version, 6..=8 | 11) != h.relation_cut
            || matches!(h.version, 9 | 10 | 12) != h.stream_cut
            || (h.version == 12) != h.join_state
        {
            return Err(serde::de::Error::custom(
                "checkpoint fields do not match payload version",
            ));
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Payload<S, P> {
            version: u32,
            id: u64,
            created_at: u64,
            kind: Kind,
            terminal: bool,
            plan: crate::plan_wire::Plan,
            config: v1::SessionConfig,
            sql: String,
            state: RuntimeState<S>,
            prepared_sink: Option<P>,
            state_backend: StateConfigWire,
            disk_state: Option<crate::state::StateSnapshot>,
            relation_cut: Option<crate::relational_state::RelCut>,
            stream_cut: Option<crate::stream_state::StreamCut>,
            join_state: Option<crate::stream_join::JoinSnapshot>,
        }
        let p: Payload<S, P> = serde_json::from_str(raw.get()).map_err(serde::de::Error::custom)?;
        Ok(Self {
            version: p.version,
            id: p.id,
            created_at: p.created_at,
            kind: p.kind,
            terminal: p.terminal,
            plan: p.plan,
            config: p.config,
            sql: p.sql,
            state: p.state,
            prepared_sink: p.prepared_sink,
            state_backend: p.state_backend,
            disk_state: p.disk_state,
            relation_cut: p.relation_cut,
            stream_cut: p.stream_cut,
            join_state: p.join_state,
        })
    }
}
impl Snapshot {
    pub fn source_states(&self) -> Vec<(Option<&str>, &SourceState)> {
        if let Some(cut) = &self.stream_cut {
            cut.inputs
                .iter()
                .map(|leaf| (Some(leaf.path.as_str()), &leaf.state))
                .collect()
        } else if let Some(cut) = &self.relation_cut {
            cut.inputs
                .iter()
                .map(|leaf| (Some(leaf.path.as_str()), &leaf.state))
                .collect()
        } else {
            vec![(None, &self.state.source)]
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct StateConfigWire {
    pub backend: String,
    pub cache_bytes: usize,
    pub local_directory: Option<String>,
}
impl From<&StateConfig> for StateConfigWire {
    fn from(config: &StateConfig) -> Self {
        Self {
            backend: match config.backend {
                StateBackend::Memory => "memory",
                StateBackend::Disk => "disk",
            }
            .into(),
            cache_bytes: config.cache_bytes,
            local_directory: config.local_directory.clone(),
        }
    }
}
impl StateConfigWire {
    pub fn decode(&self) -> Result<StateConfig> {
        let backend = match self.backend.as_str() {
            "memory" => StateBackend::Memory,
            "disk" => StateBackend::Disk,
            _ => return Err(Error::unsupported("unknown checkpoint state backend")),
        };
        if self.cache_bytes < 65536 {
            return Err(Error::validation("invalid checkpoint state cache budget"));
        }
        Ok(StateConfig {
            backend,
            cache_bytes: self.cache_bytes,
            local_directory: self.local_directory.clone(),
        })
    }
}
// Frozen envelope payloads 1-3. Fields introduced in v4 must never be accepted
// as unofficial extensions to these older formats.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LegacySnapshot<S, P> {
    #[serde(rename = "version")]
    _version: u32,
    id: u64,
    created_at: u64,
    kind: Kind,
    terminal: bool,
    plan: v1::PhysicalPlan,
    config: v1::SessionConfig,
    sql: String,
    state: RuntimeState<S>,
    prepared_sink: Option<P>,
}
// Frozen payload-v1 source encoding. Payload v3 adds typed sink handles;
// upgrading v1/v2 is explicit and typed, without routing i128 values through f64.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceStateV1 {
    offset: u64,
    files: Vec<crate::source::FileIdentity>,
}
impl<S, P> LegacySnapshot<S, P> {
    fn migrate<T, Q>(
        self,
        convert: impl FnOnce(S) -> T,
        prepared: impl FnMut(P) -> Q,
    ) -> Snapshot<T, Q> {
        let state = self.state;
        Snapshot {
            version: 4,
            id: self.id,
            created_at: self.created_at,
            kind: self.kind,
            terminal: self.terminal,
            plan: crate::plan_wire::Plan::V1(Box::new(self.plan)),
            config: self.config,
            sql: self.sql,
            prepared_sink: self.prepared_sink.map(prepared),
            state_backend: StateConfigWire::from(&StateConfig::default()),
            disk_state: None,
            relation_cut: None,
            stream_cut: None,
            join_state: None,
            state: RuntimeState {
                source: convert(state.source),
                groups: state.groups,
                preview: state.preview,
                sort_buffer: state.sort_buffer,
                distinct: state.distinct,
                emitted: state.emitted,
                truncated: state.truncated,
                metrics: state.metrics,
                max_event: state.max_event,
                watermark: state.watermark,
                output_files: state.output_files,
            },
        }
    }
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    version: u32,
    sha256: String,
    payload: String,
}
/// An OS-held lease fences concurrent local writers, including after process death.
pub struct Lineage {
    pub directory: PathBuf,
    _lease: File,
    pub(crate) maintenance: std::sync::Mutex<()>,
}
impl Lineage {
    pub(crate) fn acquire_for_disposal(directory: &Path) -> Result<Self> {
        let lease = File::options()
            .read(true)
            .write(true)
            .open(directory.join("writer.lock"))
            .map_err(arrow_error)?;
        lease.try_lock().map_err(|e| {
            Error::new(
                ErrorCode::Conflict,
                format!("active checkpoint writer requires its maintenance handle: {e}"),
            )
        })?;
        Ok(Self {
            directory: directory.to_owned(),
            _lease: lease,
            maintenance: std::sync::Mutex::new(()),
        })
    }
    pub fn acquire(
        context: &ExecutionContext,
        snapshot: Option<(&Snapshot, &str)>,
    ) -> Result<Option<Self>> {
        let Some(root) = context.checkpoint_root.as_ref() else {
            return Ok(None);
        };
        let directory = if let Some((_, location)) = snapshot {
            Path::new(location)
                .parent()
                .ok_or_else(|| Error::validation("checkpoint has no parent"))?
                .to_owned()
        } else {
            if context.job_id.is_empty()
                || context.job_id.contains(['/', '\\'])
                || context.job_id == ".."
            {
                return Err(Error::validation("checkpoint context needs a safe job ID"));
            }
            PathBuf::from(root).join(&context.job_id)
        };
        fs::create_dir_all(&directory).map_err(arrow_error)?;
        let lease = File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(directory.join("writer.lock"))
            .map_err(arrow_error)?;
        lease.try_lock().map_err(|e| {
            Error::validation(format!("checkpoint lineage already has a live writer: {e}"))
        })?;
        let latest = latest_id(&directory)?;
        if let Some((state, _)) = snapshot {
            if latest != Some(state.id) {
                return Err(Error::validation(
                    "only the latest committed checkpoint in a lineage can be restored; stale recovery would duplicate published output",
                ));
            }
        } else if latest.is_some() {
            return Err(Error::validation(
                "checkpoint lineage already exists; restore it explicitly",
            ));
        }
        Ok(Some(Self {
            directory,
            _lease: lease,
            maintenance: std::sync::Mutex::new(()),
        }))
    }
    pub fn write(&self, snapshot: &Snapshot) -> Result<CheckpointInfo> {
        self.write_observed(snapshot, || {})
    }
    /// Notify the driver at the boundary after validation and before filesystem
    /// publication, where an I/O failure can leave the decision uncertain.
    pub fn write_observed(
        &self,
        snapshot: &Snapshot,
        publishing: impl FnOnce(),
    ) -> Result<CheckpointInfo> {
        let _guard = self
            .maintenance
            .lock()
            .map_err(|_| Error::new(ErrorCode::Internal, "checkpoint maintenance lock poisoned"))?;
        self.write_observed_locked(snapshot, publishing)
    }
    pub(crate) fn write_observed_locked(
        &self,
        snapshot: &Snapshot,
        publishing: impl FnOnce(),
    ) -> Result<CheckpointInfo> {
        let payload = serde_json::to_string(snapshot).map_err(arrow_error)?;
        let envelope = Envelope {
            version: 1,
            sha256: hash_bytes(payload.as_bytes()),
            payload,
        };
        let bytes = serde_json::to_vec(&envelope).map_err(arrow_error)?;
        if bytes.len() > 256 * 1024 * 1024 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "checkpoint exceeds local storage limit",
            ));
        }
        let path = self
            .directory
            .join(format!("checkpoint-{:020}.json", snapshot.id));
        let mut info = build_info(
            snapshot,
            path.to_string_lossy().into_owned(),
            bytes.len() as u64,
        )?;
        publishing();
        atomic_publish(&path, &bytes).map_err(|mut error| {
            error.message = format!(
                "{}; inspect recovery decision at {}",
                error.message,
                path.display()
            );
            error
        })?;
        info.location = fs::canonicalize(path)
            .map_err(arrow_error)?
            .to_string_lossy()
            .into_owned();
        Ok(info)
    }
}
/// Rebuild the immutable decision view after an idempotent terminal replay.
/// This does not publish another checkpoint or perform a Sink commit.
pub fn describe(snapshot: &Snapshot, location: &str) -> Result<CheckpointInfo> {
    let path = fs::canonicalize(location).map_err(arrow_error)?;
    let metadata_bytes = fs::metadata(&path).map_err(arrow_error)?.len();
    build_info(
        snapshot,
        path.to_string_lossy().into_owned(),
        metadata_bytes,
    )
}
fn build_info(
    snapshot: &Snapshot,
    location: String,
    metadata_bytes: u64,
) -> Result<CheckpointInfo> {
    let state_bytes = snapshot
        .disk_state
        .as_ref()
        .map_or(0, |state| state.bytes)
        .saturating_add(
            snapshot
                .join_state
                .as_ref()
                .filter(|j| {
                    snapshot
                        .disk_state
                        .as_ref()
                        .is_none_or(|s| s.path != j.state.path)
                })
                .map_or(0, |j| j.state.bytes),
        );
    let sink_bytes = snapshot
        .prepared_sink
        .as_ref()
        .map(|sink| sink.recovery_bytes())
        .transpose()?
        .unwrap_or(0);
    let total_bytes = metadata_bytes
        .checked_add(state_bytes)
        .and_then(|size| size.checked_add(sink_bytes))
        .ok_or_else(|| Error::new(ErrorCode::ResourceExhausted, "checkpoint size overflow"))?;
    Ok(CheckpointInfo {
        id: snapshot.id,
        location,
        kind: SnapshotKind::from(&snapshot.kind),
        source_offset: snapshot.stream_cut.as_ref().map_or_else(
            || {
                snapshot
                    .relation_cut
                    .as_ref()
                    .map_or(snapshot.state.source.offset, |c| c.input_rows)
            },
            |c| c.input_rows,
        ),
        source_partitions: {
            let sources = snapshot.source_states();
            sources
                .into_iter()
                .flat_map(|(path, state)| {
                    state.kafka.iter().flat_map(move |kafka| {
                        kafka
                            .partitions
                            .iter()
                            .map(move |partition| SourcePartitionOffset {
                                source: path.map_or_else(
                                    || kafka.topic.clone(),
                                    |p| format!("{p}:{}", kafka.topic),
                                ),
                                partition: partition.partition,
                                next_offset: partition.next_offset,
                                stop_offset: partition.stop_offset,
                            })
                    })
                })
                .collect()
        },
        bytes: total_bytes,
        metadata_bytes,
        state_bytes,
        sink_bytes,
        created_at: snapshot.created_at,
        is_latest: true,
    })
}

fn latest_id(directory: &Path) -> Result<Option<u64>> {
    let mut latest = None;
    for entry in fs::read_dir(directory).map_err(arrow_error)? {
        let name = entry
            .map_err(arrow_error)?
            .file_name()
            .to_string_lossy()
            .into_owned();
        if let Some(id) = name
            .strip_prefix("checkpoint-")
            .and_then(|n| n.strip_suffix(".json"))
            .and_then(|n| n.parse::<u64>().ok())
        {
            latest = Some(latest.map_or(id, |old: u64| old.max(id)));
        }
    }
    Ok(latest)
}
/// Used by automatic restart only after a failed execution. The writer lock
/// proves there is no concurrent Compute writer while the latest cut is chosen.
/// Restore acquires the lock again and rechecks latest, closing the selection race.
pub fn restart_checkpoint(context: &ExecutionContext) -> Result<String> {
    let directory = if let Some(location) = &context.restore_from {
        Path::new(location)
            .parent()
            .ok_or_else(|| Error::validation("checkpoint has no parent"))?
            .to_owned()
    } else {
        if context.job_id.is_empty()
            || context.job_id.contains(['/', '\\'])
            || context.job_id == ".."
        {
            return Err(Error::validation("restart needs a safe job ID"));
        }
        PathBuf::from(
            context
                .checkpoint_root
                .as_ref()
                .ok_or_else(|| Error::unsupported("restart requires durable checkpoints"))?,
        )
        .join(&context.job_id)
    };
    let lease = File::options()
        .read(true)
        .write(true)
        .open(directory.join("writer.lock"))
        .map_err(arrow_error)?;
    lease.try_lock().map_err(|error| {
        Error::new(
            ErrorCode::Conflict,
            format!("previous checkpoint writer has not retired: {error}"),
        )
    })?;
    let id = latest_id(&directory)?.ok_or_else(|| {
        Error::new(
            ErrorCode::NotFound,
            "automatic restart has no durable checkpoint; refusing to reselect Source boundaries",
        )
    })?;
    let location = directory.join(format!("checkpoint-{id:020}.json"));
    let location = std::path::absolute(location)
        .map_err(arrow_error)?
        .to_string_lossy()
        .into_owned();
    // Corrupt or incompatible newest decisions must fail closed, not fall back.
    descriptor(&location)?;
    Ok(location)
}
pub fn read(location: &str) -> Result<Snapshot> {
    let path = Path::new(location);
    fn file_error(error: std::io::Error) -> Error {
        if error.kind() == std::io::ErrorKind::NotFound {
            Error::new(ErrorCode::NotFound, "checkpoint document not found")
        } else {
            arrow_error(error)
        }
    }
    fn document_error(error: impl std::fmt::Display) -> Error {
        Error::validation(format!("invalid checkpoint document: {error}"))
    }
    if path.metadata().map_err(file_error)?.len() > 256 * 1024 * 1024 {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "checkpoint exceeds local decode limit",
        ));
    }
    let bytes = fs::read(path).map_err(file_error)?;
    let envelope: Envelope = serde_json::from_slice(&bytes).map_err(document_error)?;
    if envelope.version != 1 {
        return Err(Error::unsupported("unknown checkpoint envelope version"));
    }
    if hash_bytes(envelope.payload.as_bytes()) != envelope.sha256 {
        return Err(Error::validation("checkpoint checksum mismatch"));
    }
    #[derive(Deserialize)]
    struct Header {
        version: u32,
    }
    let header: Header = serde_json::from_str(&envelope.payload).map_err(document_error)?;
    let snapshot: Snapshot = match header.version {
        1 => {
            let legacy: LegacySnapshot<SourceStateV1, PreparedFile> =
                serde_json::from_str(&envelope.payload).map_err(document_error)?;
            legacy.migrate(
                |source| SourceState {
                    offset: source.offset,
                    files: source.files,
                    kafka: None,
                },
                PreparedSink::File,
            )
        }
        2 => {
            let legacy: LegacySnapshot<SourceState, PreparedFile> =
                serde_json::from_str(&envelope.payload).map_err(document_error)?;
            legacy.migrate(|source| source, PreparedSink::File)
        }
        3 => {
            let legacy: LegacySnapshot<SourceState, PreparedSink> =
                serde_json::from_str(&envelope.payload).map_err(document_error)?;
            legacy.migrate(|source| source, |prepared| prepared)
        }
        4..=12 => serde_json::from_str(&envelope.payload).map_err(document_error)?,
        _ => return Err(Error::unsupported("unknown checkpoint payload version")),
    };
    validate(&snapshot)?;
    Ok(snapshot)
}
fn validate(snapshot: &Snapshot) -> Result<()> {
    let plan = snapshot.plan.clone().decode()?;
    if snapshot.version == 12 {
        let SourcePlan::Relational(input) = &plan.source else {
            return Err(Error::validation("Join checkpoint has no input tree"));
        };
        if !matches!(snapshot.plan, crate::plan_wire::Plan::V8(_))
            || !plan.is_streaming_join()
            || snapshot.relation_cut.is_some()
            || snapshot.terminal != matches!(snapshot.kind, Kind::Final)
        {
            return Err(Error::validation(
                "invalid streaming Join checkpoint profile",
            ));
        }
        let cut = snapshot
            .stream_cut
            .as_ref()
            .ok_or_else(|| Error::validation("Join checkpoint has no Source vector"))?;
        cut.validate(input)?;
        let joined = snapshot
            .join_state
            .as_ref()
            .ok_or_else(|| Error::validation("Join checkpoint has no keyed state"))?;
        let (flow, _) = JoinFlow::compile(input)?;
        let entries = joined
            .counts
            .iter()
            .try_fold(0u64, |n, pair| n.checked_add(pair[0])?.checked_add(pair[1]))
            .ok_or_else(|| Error::validation("Join state row count overflow"))?;
        if joined.version != 1
            || joined.counts.len() != flow.nodes.len()
            || joined.outputs.len() != flow.nodes.len()
            || joined
                .outputs
                .iter()
                .zip(&joined.counts)
                .any(|(out, pair)| u128::from(*out) > u128::from(pair[0]) * u128::from(pair[1]))
            || entries != joined.state.entries
            || joined.state.version != 1
            || joined
                .counts
                .iter()
                .zip(&flow.nodes)
                .any(|(c, n)| !matches!(n.op, JoinFlowOp::Join { .. }) && *c != [0, 0])
            || cut.inputs.iter().any(|c| c.delivered != c.state.offset)
            || snapshot.state.source.offset != joined.produced
            || snapshot.state.metrics.input_rows != cut.input_rows
            || !snapshot.state.source.files.is_empty()
            || snapshot.state.source.kafka.is_some()
            || snapshot.terminal && cut.inputs.iter().any(|i| !i.ended)
            || snapshot.state.watermark.is_some()
            || snapshot.state.metrics.watermark.is_some()
        {
            return Err(Error::validation("streaming Join state/cursor mismatch"));
        }
        // Counts follow the deterministic operator graph, independently of
        // client-supplied cursors. Filters make only their own output unknown.
        let mut cardinality: Vec<Option<u64>> = vec![];
        for (id, node) in flow.nodes.iter().enumerate() {
            let rows = match &node.op {
                JoinFlowOp::Source { leaf } => Some(cut.inputs[*leaf].delivered),
                JoinFlowOp::Map { input, transform } => {
                    if transform.filter.is_none() {
                        cardinality[*input]
                    } else {
                        None
                    }
                }
                JoinFlowOp::Union { left, right } => cardinality[*left]
                    .zip(cardinality[*right])
                    .and_then(|(a, b)| a.checked_add(b)),
                JoinFlowOp::Join { left, right, .. } => {
                    if cardinality[*left].is_some_and(|n| n != joined.counts[id][0])
                        || cardinality[*right].is_some_and(|n| n != joined.counts[id][1])
                    {
                        return Err(Error::validation(
                            "Join state input counts disagree with Source/operator cuts",
                        ));
                    }
                    Some(joined.outputs[id])
                }
            };
            cardinality.push(rows);
        }
        if cardinality[flow.root].is_some_and(|n| n != joined.produced) {
            return Err(Error::validation(
                "Join output cursor disagrees with its operator counts",
            ));
        }
        if std::fs::metadata(&joined.state.path)
            .map_err(arrow_error)?
            .len()
            != joined.state.bytes
            || crate::storage::hash_file(std::path::Path::new(&joined.state.path))?
                != joined.state.sha256
        {
            return Err(Error::validation("streaming Join state checksum mismatch"));
        }
    } else if matches!(snapshot.version, 9 | 10) {
        let SourcePlan::Relational(input) = &plan.source else {
            return Err(Error::validation("streaming cut has no relational plan"));
        };
        let cut = snapshot
            .stream_cut
            .as_ref()
            .ok_or_else(|| Error::validation("missing streaming input vector"))?;
        if !plan.is_streaming_relational()
            || snapshot.relation_cut.is_some()
            || (snapshot.version == 10) != plan.window.is_some()
        {
            return Err(Error::validation("streaming checkpoint format mismatch"));
        }
        if snapshot.terminal != matches!(snapshot.kind, Kind::Final) {
            return Err(Error::validation(
                "streaming checkpoint terminal kind mismatch",
            ));
        }
        cut.validate(input)?;
        if snapshot.version == 10 {
            if snapshot.state.metrics.watermark != snapshot.state.watermark {
                return Err(Error::validation(
                    "window metrics and restored watermark disagree",
                ));
            }
            cut.validate_global_watermark(snapshot.state.watermark)?;
        }
        if snapshot.state.source.offset != cut.rows
            || !snapshot.state.source.files.is_empty()
            || snapshot.state.source.kafka.is_some()
            || snapshot.state.metrics.input_rows != cut.rows
        {
            return Err(Error::validation(
                "streaming checkpoint merged cursor mismatch",
            ));
        }
        if snapshot.terminal && plan.limit.is_none() && cut.inputs.iter().any(|i| !i.ended) {
            return Err(Error::validation("streaming Final precedes all input EOF"));
        }
    } else {
        if snapshot.stream_cut.is_some() {
            return Err(Error::validation(
                "legacy checkpoint cannot carry a stream vector",
            ));
        }
        match (&plan.source, &snapshot.relation_cut, snapshot.version) {
            (SourcePlan::Relational(input), Some(cut), 6..=8 | 11)
                if snapshot.version
                    == if plan.window.is_some() {
                        11
                    } else if plan.contains_shared() {
                        8
                    } else if plan.contains_union() {
                        7
                    } else {
                        6
                    }
                    && plan.mode == ExecutionMode::Batch
                    && plan.boundedness == Boundedness::Bounded
                    && snapshot.terminal
                    && matches!(snapshot.kind, Kind::Final) =>
            {
                cut.validate(input)?;
                if snapshot.state.source.offset != cut.rows
                    || !snapshot.state.source.files.is_empty()
                    || snapshot.state.source.kafka.is_some()
                    || snapshot.state.metrics.input_rows != cut.input_rows
                {
                    return Err(Error::validation(
                        "relational checkpoint Source cut mismatch",
                    ));
                }
            }
            (_, None, 4 | 5)
                if matches!(
                    snapshot.plan,
                    crate::plan_wire::Plan::V1(_) | crate::plan_wire::Plan::V5(_)
                ) => {}
            _ => {
                return Err(Error::validation(
                    "checkpoint plan/cut does not match payload version",
                ));
            }
        }
    }
    if let SourcePlan::Table(t) = &plan.source
        && t.schema.iter().any(|f| f.computed.is_some())
        && ComputedColumns::resolve(&t.schema)?.schema != t.schema
    {
        return Err(Error::validation(
            "computed Source schema does not match its expressions",
        ));
    }
    let config: SessionConfig = snapshot.config.clone().into();
    let backend = snapshot.state_backend.decode()?;
    if backend.backend == StateBackend::Disk && backend.cache_bytes > config.memory_limit_bytes / 2
    {
        return Err(Error::validation(
            "checkpoint state cache exceeds task budget",
        ));
    }
    if snapshot.disk_state.is_some()
        && (!snapshot.state.groups.is_empty() || backend.backend != StateBackend::Disk)
        || plan.aggregate && backend.backend == StateBackend::Disk && snapshot.disk_state.is_none()
    {
        return Err(Error::validation(
            "checkpoint state storage does not match backend",
        ));
    }
    let parallel_final = snapshot.version == 5
        && (2..=32).contains(&config.parallelism)
        && plan.mode == ExecutionMode::Batch
        && plan.boundedness == Boundedness::Bounded
        && snapshot.terminal
        && matches!(snapshot.kind, Kind::Final);
    if (snapshot.version == 5 && !parallel_final)
        || (snapshot.version == 4 && config.parallelism != 1)
        || (snapshot.version >= 6 && !(1..=32).contains(&config.parallelism))
        || (matches!(snapshot.version, 9 | 10 | 12) && config.parallelism != 1)
        || config.memory_limit_bytes == 0
    {
        return Err(Error::validation(
            "invalid checkpoint execution configuration",
        ));
    }
    if plan.projection.len() != plan.output_schema.len() {
        return Err(Error::validation("checkpoint projection width mismatch"));
    }
    for expression in plan
        .projection
        .iter()
        .map(|p| &p.expr)
        .chain(plan.group_by.iter())
        .chain(plan.filter.iter())
        .chain(plan.having.iter())
    {
        lume_application::infer(expression, &plan.input_schema)?;
    }
    for order in &plan.order_by {
        lume_application::infer(&order.expr, &plan.output_schema)?;
    }
    if let Some(w) = &plan.window
        && (w.validate().is_err() || w.time_index >= plan.input_schema.len().saturating_sub(3))
    {
        return Err(Error::validation("invalid checkpoint window"));
    }
    if snapshot
        .state
        .preview
        .iter()
        .any(|r| r.len() != plan.output_schema.len())
        || snapshot
            .state
            .sort_buffer
            .iter()
            .any(|r| r.len() != plan.output_schema.len())
    {
        return Err(Error::validation("checkpoint output schema mismatch"));
    }
    Ok(())
}
pub fn descriptor(location: &str) -> Result<RecoveryDescriptor> {
    let snapshot = read(location)?;
    let plan = snapshot.plan.decode()?;
    if !snapshot.terminal && plan.mode == ExecutionMode::Batch {
        return Err(Error::unsupported(
            "batch recovery requires a Final decision",
        ));
    }
    let mut config: SessionConfig = snapshot.config.into();
    config.state = snapshot.state_backend.decode()?;
    Ok(RecoveryDescriptor {
        plan,
        config,
        sql: snapshot.sql,
    })
}
pub fn rows_to_wire(rows: &[Vec<Value>]) -> Vec<Vec<v1::Value>> {
    rows.iter()
        .map(|r| r.iter().map(v1::Value::from).collect())
        .collect()
}
pub fn rows_from_wire(rows: Vec<Vec<v1::Value>>) -> Vec<Vec<Value>> {
    rows.into_iter()
        .map(|r| r.into_iter().map(Value::from).collect())
        .collect()
}

/// Persist connector paths independently of the process working directory.
pub fn durable_plan(plan: &PhysicalPlan) -> Result<PhysicalPlan> {
    fn normalize(table: &mut Table) -> Result<()> {
        if table
            .options
            .get("connector")
            .is_some_and(|c| c == "filesystem")
        {
            let path = crate::source::local_path(
                table
                    .options
                    .get("path")
                    .ok_or_else(|| Error::validation("filesystem path is missing"))?,
            )?;
            let absolute = match fs::canonicalize(&path) {
                Ok(path) => path,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    std::path::absolute(path).map_err(arrow_error)?
                }
                Err(error) => return Err(arrow_error(error)),
            };
            table
                .options
                .insert("path".into(), absolute.to_string_lossy().into_owned());
        }
        Ok(())
    }
    fn visit(plan: &mut PhysicalPlan) -> Result<()> {
        fn input(node: &mut RelInput) -> Result<()> {
            match &mut node.kind {
                RelInputKind::Kernel { plan, .. } => visit(plan),
                RelInputKind::Shared { input: child, .. } => input(child),
                RelInputKind::Join { left, right, .. } | RelInputKind::UnionAll { left, right } => {
                    input(left)?;
                    input(right)
                }
            }
        }
        match &mut plan.source {
            SourcePlan::Table(t) => normalize(t)?,
            SourcePlan::Relational(node) => input(node)?,
            _ => {}
        }
        if let Some(t) = &mut plan.sink {
            normalize(t)?;
        }
        Ok(())
    }
    let mut plan = plan.clone();
    visit(&mut plan)?;
    Ok(plan)
}

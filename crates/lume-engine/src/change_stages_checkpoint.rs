//! Global staged-SQL cuts assembled from independently prepared participants.
//! This profile cannot be relabelled as a local sql_change_task or legacy CPF.
use crate::{
    change_graph::{ChangeGraphSnapshot, OperatorSnapshot},
    change_stages::{ChangeStagesRuntime, ChangeStagesSnapshot},
    change_stages_output::Output,
    change_task_checkpoint::{self as old, StateConfig, Submission},
    change_task_wire,
    columnar::arrow_error,
    state::StateSnapshot,
    storage,
    stream_state::{StreamCut, StreamLeafCut},
    wire::v1,
};
use lume_application::*;
use lume_core::*;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, fs, path::Path};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub version: u32,
    pub job_id: String,
    pub submission: Submission,
    pub config: v1::SessionConfig,
    pub state_config: StateConfig,
    pub sink_root: String,
}
fn digest(value: &impl Serialize) -> Result<String> {
    Ok(storage::hash_bytes(
        &serde_json::to_vec(value).map_err(arrow_error)?,
    ))
}
fn safe_id(s: &str) -> bool {
    !s.is_empty() && s.len() <= 256 && !s.contains(['/', '\\']) && s != "." && s != ".."
}
fn check(k: &dyn ExecutionControl) -> Result<()> {
    if k.cancelled() {
        Err(Error::new(
            ErrorCode::Cancelled,
            "global change cut cancelled",
        ))
    } else {
        Ok(())
    }
}
impl Spec {
    pub fn new(
        job_id: String,
        submission: Submission,
        config: &SessionConfig,
        sink_root: String,
    ) -> Result<Self> {
        let s = Self {
            version: 1,
            job_id,
            submission,
            config: config.into(),
            state_config: StateConfig::encode(&config.state),
            sink_root,
        };
        s.graph()?;
        Ok(s)
    }
    pub fn config(&self) -> Result<SessionConfig> {
        let mut c: SessionConfig = self.config.clone().into();
        c.state = self.state_config.decode()?;
        Ok(c)
    }
    pub fn graph(&self) -> Result<ChangeGraph> {
        let graph = self.submission.graph()?;
        let plan = self.submission.plan.clone().decode()?;
        let c = self.config()?;
        let stages = ChangeStages::compile(&graph)?;
        if self.version != 1
            || !safe_id(&self.job_id)
            || !Path::new(&self.sink_root).is_absolute()
            || c.mode != ExecutionMode::Streaming
            || plan.mode != ExecutionMode::Streaming
            || c.parallelism != 1
            || c.memory_limit_bytes < 2 * 1024 * 1024
            || c.memory_limit_bytes / graph.ports.len() / 16 < 65536
            || c.memory_limit_bytes / stages.stages.len() < 262144
            || c.checkpoint_interval_ms == Some(0)
        {
            return Err(Error::unsupported(
                "global staged SQL requires streaming mode, parallelism1, durable paths and adequate per-participant budgets",
            ));
        }
        change_task_wire::Graph::encode(&graph)?;
        for port in &graph.ports {
            if let SourcePlan::Table(t) = &port.source {
                lume_application::validate_table(t)?;
            }
        }
        Ok(graph)
    }
    pub fn fingerprint(&self) -> Result<String> {
        self.graph()?;
        digest(&(1u32, "sql_change_stages", self))
    }
}
/// IDs are canonical: raw Source port IDs, followed by source_count+stage.id.
/// Endpoint URLs are deployment concerns; immutable instance/attempt identity
/// is part of every prepare and every global decision.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Participant {
    pub task_id: usize,
    pub worker_instance: String,
    pub attempt_id: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Round {
    pub epoch: u64,
    pub kind: String,
    pub correlation_id: Option<String>,
    pub coordinator_id: String,
    pub participants: Vec<Participant>,
}
impl Round {
    pub fn new(
        epoch: u64,
        command: &SnapshotCommand,
        coordinator_id: String,
        participants: Vec<Participant>,
    ) -> Self {
        Self {
            epoch,
            kind: old::kind(command.kind).into(),
            correlation_id: command.correlation_id.clone(),
            coordinator_id,
            participants,
        }
    }
    pub fn command(&self) -> Result<SnapshotCommand> {
        Ok(SnapshotCommand {
            kind: old::snapshot_kind(&self.kind)?,
            correlation_id: self.correlation_id.clone(),
        })
    }
    fn validate(&self, graph: &ChangeGraph) -> Result<()> {
        let total = graph.ports.len() + ChangeStages::compile(graph)?.stages.len();
        let command = self.command()?;
        if self.epoch == 0
            || !safe_id(&self.coordinator_id)
            || self.participants.len() != total
            || self
                .correlation_id
                .as_ref()
                .is_some_and(|s| s.is_empty() || s.len() > 256)
            || command.kind == SnapshotKind::Final && self.correlation_id.is_some()
        {
            return Err(Error::validation(
                "invalid global round identity/purpose/topology",
            ));
        }
        let mut attempts = BTreeSet::new();
        for (id, p) in self.participants.iter().enumerate() {
            if p.task_id != id
                || !safe_id(&p.worker_instance)
                || !safe_id(&p.attempt_id)
                || !attempts.insert(&p.attempt_id)
            {
                return Err(Error::validation("invalid global participant identity"));
            }
        }
        Ok(())
    }
    pub fn fingerprint(&self, spec: &Spec) -> Result<String> {
        self.validate(&spec.graph()?)?;
        digest(&(1u32, "change_stages_round", spec.fingerprint()?, self))
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourcePrepared {
    pub round_sha256: String,
    pub participant: Participant,
    pub cut: StreamLeafCut,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StagePrepared {
    pub round_sha256: String,
    pub participant: Participant,
    pub state: ChangeGraphSnapshot,
    pub output: Option<Output>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Decision {
    pub version: u32,
    pub profile: String,
    pub created_at: u64,
    pub spec: Spec,
    pub round: Round,
    pub sources: Vec<SourcePrepared>,
    pub stages: Vec<StagePrepared>,
}
/// No release token exists while collecting. Exact duplicate prepares are
/// idempotent; conflicting/stale/foreign prepares cannot overwrite a cut.
pub struct Collector {
    spec: Spec,
    round: Round,
    fingerprint: String,
    sources: Vec<Option<SourcePrepared>>,
    stages: Vec<Option<StagePrepared>>,
}
fn same<A: Serialize + ?Sized, B: Serialize + ?Sized>(a: &A, b: &B) -> Result<bool> {
    Ok(
        serde_json::to_vec(a).map_err(arrow_error)?
            == serde_json::to_vec(b).map_err(arrow_error)?,
    )
}
fn insert<T: Serialize>(slot: &mut Option<T>, value: T) -> Result<()> {
    if let Some(old) = slot {
        if !same(old, &value)? {
            return Err(Error::new(
                ErrorCode::Conflict,
                "conflicting participant prepare",
            ));
        }
    } else {
        *slot = Some(value);
    }
    Ok(())
}
impl Collector {
    pub fn new(spec: Spec, round: Round) -> Result<Self> {
        let graph = spec.graph()?;
        let layout = ChangeStages::compile(&graph)?;
        Ok(Self {
            fingerprint: round.fingerprint(&spec)?,
            spec,
            round,
            sources: vec![None; graph.ports.len()],
            stages: vec![None; layout.stages.len()],
        })
    }
    pub fn round_sha256(&self) -> &str {
        &self.fingerprint
    }
    pub fn source(&mut self, value: SourcePrepared) -> Result<()> {
        let id = value.participant.task_id;
        if id >= self.sources.len()
            || value.round_sha256 != self.fingerprint
            || self.round.participants[id] != value.participant
        {
            return Err(Error::validation(
                "Source prepare belongs to another round/attempt",
            ));
        }
        insert(&mut self.sources[id], value)
    }
    pub fn stage(&mut self, value: StagePrepared) -> Result<()> {
        let id = value.participant.task_id;
        let Some(stage) = id
            .checked_sub(self.sources.len())
            .filter(|s| *s < self.stages.len())
        else {
            return Err(Error::validation(
                "Compute prepare has a noncanonical task id",
            ));
        };
        if value.round_sha256 != self.fingerprint
            || self.round.participants[id] != value.participant
        {
            return Err(Error::validation(
                "Compute prepare belongs to another round/attempt",
            ));
        }
        insert(&mut self.stages[stage], value)
    }
    pub fn ready(&self) -> bool {
        self.sources.iter().all(Option::is_some) && self.stages.iter().all(Option::is_some)
    }
    pub(crate) fn finish(self) -> Result<Decision> {
        if !self.ready() {
            return Err(Error::validation(
                "global cut is missing participant prepares",
            ));
        }
        Ok(Decision {
            version: 1,
            profile: "sql_change_stages".into(),
            created_at: storage::now(),
            spec: self.spec,
            round: self.round,
            sources: self.sources.into_iter().map(Option::unwrap).collect(),
            stages: self.stages.into_iter().map(Option::unwrap).collect(),
        })
    }
}
impl Decision {
    pub fn relation(&self) -> Result<ChangeStagesSnapshot> {
        ChangeStagesSnapshot::assemble(
            &self.spec.graph()?,
            self.stages.iter().map(|s| s.state.clone()).collect(),
        )
    }
    pub fn output(&self) -> Result<&Output> {
        let layout = ChangeStages::compile(&self.spec.graph()?)?;
        self.stages
            .get(layout.root)
            .and_then(|s| s.output.as_ref())
            .ok_or_else(|| Error::validation("global cut has no root output"))
    }
    pub fn source_cut(&self) -> Result<StreamCut> {
        let input_rows = self.sources.iter().try_fold(0u64, |n, s| {
            n.checked_add(s.cut.state.offset)
                .ok_or_else(|| Error::validation("global input count overflow"))
        })?;
        Ok(StreamCut {
            version: 1,
            rows: input_rows,
            input_rows,
            cursor: 0,
            inputs: self.sources.iter().map(|s| s.cut.clone()).collect(),
        })
    }
    pub(crate) fn state_refs(&self) -> Vec<&StateSnapshot> {
        self.stages
            .iter()
            .flat_map(|s| {
                std::iter::once(&s.state.ledger).chain(s.state.operators.values().map(
                    |op| match op {
                        OperatorSnapshot::Join(j) => &j.state,
                        OperatorSnapshot::Aggregate(a) => &a.state,
                    },
                ))
            })
            .collect()
    }
    pub fn validate(&self, directory: &Path, control: &dyn ExecutionControl) -> Result<()> {
        check(control)?;
        let graph = self.spec.graph()?;
        let layout = ChangeStages::compile(&graph)?;
        let fingerprint = self.round.fingerprint(&self.spec)?;
        if self.version != 1
            || self.profile != "sql_change_stages"
            || self.sources.len() != graph.ports.len()
            || self.stages.len() != layout.stages.len()
        {
            return Err(Error::validation(
                "global staged SQL profile/topology mismatch",
            ));
        }
        for (i, s) in self.sources.iter().enumerate() {
            if s.round_sha256 != fingerprint
                || s.participant != self.round.participants[i]
                || s.cut.max_event.is_some()
                || s.cut.watermark.is_some()
            {
                return Err(Error::validation(
                    "global Source cut has a foreign round or unsupported time state",
                ));
            }
        }
        let sources = self.source_cut()?;
        sources.validate_sources(
            &graph
                .ports
                .iter()
                .map(|p| (p.path.clone(), &p.source))
                .collect::<Vec<_>>(),
        )?;
        for (s, port) in self.sources.iter().zip(&graph.ports) {
            let group = &self.sources[port.initial_group];
            if !same(&s.cut.state.files, &group.cut.state.files)? {
                return Err(Error::validation(
                    "shared Source selection differs between leaves",
                ));
            }
        }
        let directory = fs::canonicalize(directory).map_err(arrow_error)?;
        for state in self.state_refs() {
            check(control)?;
            let path = fs::canonicalize(&state.path).map_err(arrow_error)?;
            if path != Path::new(&state.path)
                || !path.starts_with(&directory)
                || fs::metadata(&path).map_err(arrow_error)?.len() != state.bytes
                || storage::hash_file(&path)? != state.sha256
            {
                return Err(Error::validation(
                    "global immutable state path/length/checksum mismatch",
                ));
            }
        }
        for (s, stage) in self.stages.iter().zip(&layout.stages) {
            if s.round_sha256 != fingerprint
                || s.participant != self.round.participants[graph.ports.len() + stage.id]
                || s.state.version != 2
                || s.state.ports.len() != stage.inputs.len()
                || s.output.is_some() != (stage.id == layout.root)
            {
                return Err(Error::validation(
                    "global Compute cut profile/role/round mismatch",
                ));
            }
            for (port, input) in stage.inputs.iter().enumerate() {
                if let ChangeStageInput::Source(raw) = input {
                    let source = &self.sources[*raw].cut;
                    let logical = &s.state.ports[port];
                    if source.delivered != source.state.offset
                        || source.delivered != logical.sequence
                        || source.ended != logical.ended
                        || logical.tally.removed != 0
                        || logical.tally.added != source.delivered
                    {
                        return Err(Error::validation(
                            "global Source position does not match its Compute input",
                        ));
                    }
                }
            }
        }
        let config = self.spec.config()?;
        let relation = self.relation()?;
        let runtime =
            ChangeStagesRuntime::open(&graph, &config, &directory, Some(&relation), control)?;
        if self.round.kind == "final" && !runtime.complete() {
            return Err(Error::validation(
                "global Final has unfinished participants",
            ));
        }
        let output = self.output()?;
        let root_flow = &self.stages[layout.root]
            .state
            .flows
            .as_ref()
            .ok_or_else(|| Error::validation("missing root wire history"))?
            .output;
        if &output.flow != root_flow {
            return Err(Error::validation(
                "global Sink and root Compute histories differ",
            ));
        }
        output.validate(
            &directory,
            &self.spec.sink_root,
            self.round.epoch,
            &graph.nodes[graph.root].schema,
            config.memory_limit_bytes / 8,
        )?;
        Ok(())
    }
    pub(crate) fn follows(&self, previous: Option<&Self>) -> Result<()> {
        let Some(old) = previous else {
            if self.round.epoch != 1
                || self.round.kind != "checkpoint"
                || self.round.correlation_id.is_some()
                || self.source_cut()?.input_rows != 0
                || self.output()?.flow.count != 0
                || !self.output()?.files.is_empty()
            {
                return Err(Error::validation(
                    "global SQL lineage requires an initial zero checkpoint",
                ));
            }
            return Ok(());
        };
        if old.round.epoch.checked_add(1) != Some(self.round.epoch)
            || old.round.kind == "final"
            || !same(&old.spec, &self.spec)?
            || old.output()?.files.len() > self.output()?.files.len()
            || !same(
                &old.output()?.files,
                &self.output()?.files[..old.output()?.files.len()],
            )?
            || old.output()?.flow.count > self.output()?.flow.count
        {
            return Err(Error::validation(
                "global decision history forks identity/output or skips an epoch",
            ));
        }
        for (a, b) in old.sources.iter().zip(&self.sources) {
            if a.cut.state.offset > b.cut.state.offset
                || a.cut.ended && !b.cut.ended
                || !same(&a.cut.state.files, &b.cut.state.files)?
            {
                return Err(Error::validation(
                    "global Source history regressed or changed fixed selection",
                ));
            }
        }
        for (a, b) in old.stages.iter().zip(&self.stages) {
            if let (Some(a_flow), Some(b_flow)) = (&a.state.flows, &b.state.flows) {
                for (a, b) in a_flow.inputs.iter().zip(&b_flow.inputs) {
                    if a.count > b.count || a.count == b.count && a != b {
                        return Err(Error::validation(
                            "global input wire history changed without progress",
                        ));
                    }
                }
            }
            if a.state.emitted > b.state.emitted
                || a.state
                    .ports
                    .iter()
                    .zip(&b.state.ports)
                    .any(|(a, b)| a.sequence > b.sequence || a.ended && !b.ended)
                || a.state.emitted == b.state.emitted
                    && a.state.flows.as_ref().map(|f| &f.output)
                        != b.state.flows.as_ref().map(|f| &f.output)
            {
                return Err(Error::validation(
                    "global Compute history regressed/changed without progress",
                ));
            }
        }
        Ok(())
    }
}

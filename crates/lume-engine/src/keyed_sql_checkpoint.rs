//! Global partitioned SQL cuts: raw Sources, stage hosts and every state Owner.
//! Independent from sql_change_stages1; execution assignment lives in Round.
pub use crate::change_stages_checkpoint::Participant as TaskParticipant;
use crate::{
    change_graph::OperatorSnapshot,
    change_stages_checkpoint::Participant,
    change_stages_output::Output,
    change_task_checkpoint::{self as old, StateConfig, Submission},
    columnar::arrow_error,
    keyed_cut::{MergeSnapshot, OwnerSnapshot, RouterSnapshot},
    keyed_merge::KeyedOutputMerge,
    keyed_plan::KeyedStagePlan,
    keyed_stages::{KeyedStagesRuntime, KeyedStagesSnapshot},
    state::StateSnapshot,
    storage,
    stream_state::{StreamCut, StreamLeafCut},
    wire::v1,
};
use lume_application::*;
use lume_core::*;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};
fn error(s: &str) -> Error {
    Error::validation(s)
}
fn digest(value: &impl Serialize) -> Result<String> {
    Ok(storage::hash_bytes(
        &serde_json::to_vec(value).map_err(arrow_error)?,
    ))
}
fn safe(s: &str) -> bool {
    !s.is_empty() && s.len() <= 256 && !s.contains(['/', '\\']) && !matches!(s, "." | "..")
}
fn same<A: Serialize + ?Sized, B: Serialize + ?Sized>(a: &A, b: &B) -> Result<bool> {
    Ok(
        serde_json::to_vec(a).map_err(arrow_error)?
            == serde_json::to_vec(b).map_err(arrow_error)?,
    )
}
fn check(c: &dyn ExecutionControl) -> Result<()> {
    if c.cancelled() {
        Err(Error::new(ErrorCode::Cancelled, "keyed SQL cut cancelled"))
    } else {
        Ok(())
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub version: u32,
    pub job_id: String,
    pub submission: Submission,
    pub config: v1::SessionConfig,
    pub state_config: StateConfig,
    pub groups: u16,
    pub sink_root: String,
}
impl Spec {
    pub fn has_kafka(&self) -> Result<bool> {
        Ok(self.graph()?.ports.iter().any(|p|matches!(&p.source,SourcePlan::Table(t) if t.options.get("connector").is_some_and(|s|s=="kafka"))))
    }
    pub fn new(
        job_id: String,
        submission: Submission,
        config: &SessionConfig,
        groups: u16,
        sink_root: String,
    ) -> Result<Self> {
        let s = Self {
            version: 1,
            job_id,
            submission,
            config: config.into(),
            state_config: StateConfig::encode(&config.state),
            groups,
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
        let c = self.config()?;
        let graph = self.submission.graph()?;
        if self.version != 1
            || !safe(&self.job_id)
            || !Path::new(&self.sink_root).is_absolute()
            || c.mode != ExecutionMode::Streaming
            || self.submission.plan.clone().decode()?.mode != ExecutionMode::Streaming
            || c.parallelism == 0
            || c.parallelism > usize::from(self.groups)
            || c.checkpoint_interval_ms == Some(0)
            || graph.ports.iter().any(|p| p.mode != ChangelogMode::Append)
        {
            return Err(Error::unsupported(
                "keyed SQL needs streaming raw append Sources, safe identity, fixed groups and adequate resources",
            ));
        }
        for port in &graph.ports {
            if let SourcePlan::Table(t) = &port.source {
                lume_application::validate_table(t)?;
            }
        }
        for stage in &ChangeStages::compile(&graph)?.stages {
            self.build_plan(&graph, stage.id, c.parallelism as u16)?;
        }
        Ok(graph)
    }
    fn build_plan(&self, g: &ChangeGraph, stage: usize, p: u16) -> Result<KeyedStagePlan> {
        let mut c = self.config()?;
        c.memory_limit_bytes /= ChangeStages::compile(g)?.stages.len();
        c.state.cache_bytes = c.state.cache_bytes.min(c.memory_limit_bytes / 4);
        KeyedStagePlan::new(g, stage, KeyGroupLayout::new(self.groups, p)?, &c)
    }
    pub fn stage_plan(&self, stage: usize, p: u16) -> Result<KeyedStagePlan> {
        self.build_plan(&self.graph()?, stage, p)
    }
    pub fn roles(&self, p: u16) -> Result<Vec<Role>> {
        KeyGroupLayout::new(self.groups, p)?;
        let g = self.graph()?;
        let mut roles = (0..g.ports.len())
            .map(|port| Role::Source { port })
            .collect::<Vec<_>>();
        for s in &ChangeStages::compile(&g)?.stages {
            roles.push(Role::Stage { stage: s.id });
            for owner in 0..self.build_plan(&g, s.id, p)?.spec().layout.parallelism {
                roles.push(Role::Owner { stage: s.id, owner });
            }
        }
        if roles.len() > 4096 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "keyed SQL exceeds 4096 participants",
            ));
        }
        Ok(roles)
    }
    pub fn fingerprint(&self) -> Result<String> {
        self.graph()?;
        digest(&(1u32, "sql_keyed_change_stages", self))
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "role", rename_all = "snake_case", deny_unknown_fields)]
pub enum Role {
    Source { port: usize },
    Stage { stage: usize },
    Owner { stage: usize, owner: u16 },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Round {
    pub epoch: u64,
    pub kind: String,
    pub correlation_id: Option<String>,
    pub coordinator_id: String,
    pub parallelism: u16,
    pub participants: Vec<Participant>,
}
impl Round {
    pub fn new(
        epoch: u64,
        command: &SnapshotCommand,
        coordinator_id: String,
        parallelism: u16,
        participants: Vec<Participant>,
    ) -> Self {
        Self {
            epoch,
            kind: old::kind(command.kind).into(),
            correlation_id: command.correlation_id.clone(),
            coordinator_id,
            parallelism,
            participants,
        }
    }
    pub fn command(&self) -> Result<SnapshotCommand> {
        Ok(SnapshotCommand {
            kind: old::snapshot_kind(&self.kind)?,
            correlation_id: self.correlation_id.clone(),
        })
    }
    pub fn fingerprint(&self, spec: &Spec) -> Result<String> {
        let roles = spec.roles(self.parallelism)?;
        let command = self.command()?;
        if self.epoch == 0
            || !safe(&self.coordinator_id)
            || self.participants.len() != roles.len()
            || self
                .correlation_id
                .as_ref()
                .is_some_and(|s| s.is_empty() || s.len() > 256)
            || command.kind == SnapshotKind::Final && self.correlation_id.is_some()
        {
            return Err(error("invalid keyed SQL round identity or topology"));
        }
        let mut attempts = BTreeSet::new();
        for (id, p) in self.participants.iter().enumerate() {
            if p.task_id != id
                || !safe(&p.worker_instance)
                || !safe(&p.attempt_id)
                || !attempts.insert(&p.attempt_id)
            {
                return Err(error("invalid keyed SQL participant"));
            }
        }
        digest(&(1u32, "sql_keyed_change_round", spec.fingerprint()?, self))
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
// External tags preserve direct JSON decoding of numeric-keyed portable snapshots.
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum State {
    Source {
        port: usize,
        cut: StreamLeafCut,
    },
    Stage {
        stage: usize,
        router: Box<RouterSnapshot>,
        merge: MergeSnapshot,
        output: Option<Output>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source_cuts: Option<Vec<(usize, StreamLeafCut)>>,
    },
    Owner {
        stage: usize,
        state: OwnerSnapshot,
    },
}
impl State {
    pub fn role(&self) -> Role {
        match self {
            Self::Source { port, .. } => Role::Source { port: *port },
            Self::Stage { stage, .. } => Role::Stage { stage: *stage },
            Self::Owner { stage, state } => Role::Owner {
                stage: *stage,
                owner: state.owner,
            },
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Prepared {
    pub round_sha256: String,
    pub participant: Participant,
    pub state: State,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Decision {
    pub version: u32,
    pub profile: String,
    pub created_at: u64,
    pub spec: Spec,
    pub round: Round,
    pub prepared: Vec<Prepared>,
}
pub struct Collector {
    spec: Spec,
    round: Round,
    fingerprint: String,
    roles: Vec<Role>,
    prepared: Vec<Option<Prepared>>,
}
impl Collector {
    pub fn new(spec: Spec, round: Round) -> Result<Self> {
        let fingerprint = round.fingerprint(&spec)?;
        let roles = spec.roles(round.parallelism)?;
        Ok(Self {
            spec,
            round,
            fingerprint,
            prepared: vec![None; roles.len()],
            roles,
        })
    }
    pub fn round(&self) -> &Round {
        &self.round
    }
    pub fn round_sha256(&self) -> &str {
        &self.fingerprint
    }
    pub fn prepare(&mut self, p: Prepared) -> Result<()> {
        let id = p.participant.task_id;
        if self.round.participants.get(id) != Some(&p.participant)
            || p.round_sha256 != self.fingerprint
            || self.roles.get(id) != Some(&p.state.role())
        {
            return Err(error(
                "keyed SQL prepare belongs to another round, role or attempt",
            ));
        }
        if let Some(old) = &self.prepared[id] {
            if !same(old, &p)? {
                return Err(Error::new(
                    ErrorCode::Conflict,
                    "conflicting keyed SQL prepare",
                ));
            }
        } else {
            self.prepared[id] = Some(p);
        }
        Ok(())
    }
    pub fn ready(&self) -> bool {
        self.prepared.iter().all(Option::is_some)
    }
    pub(crate) fn finish(self) -> Result<Decision> {
        if !self.ready() {
            return Err(error("keyed SQL cut is missing participants"));
        }
        Ok(Decision {
            version: if self.spec.has_kafka()? { 2 } else { 1 },
            profile: "sql_keyed_change_stages".into(),
            created_at: storage::now(),
            spec: self.spec,
            round: self.round,
            prepared: self.prepared.into_iter().map(Option::unwrap).collect(),
        })
    }
}
static AUDIT: AtomicU64 = AtomicU64::new(0);
struct Audit(PathBuf);
impl Drop for Audit {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
impl Decision {
    pub fn source_cut(&self) -> Result<StreamCut> {
        let n = self.spec.graph()?.ports.len();
        let mut inputs = vec![];
        let mut rows = 0u64;
        for (port, p) in self.prepared.iter().take(n).enumerate() {
            let State::Source { port: id, cut } = &p.state else {
                return Err(error("missing keyed SQL Source"));
            };
            if *id != port {
                return Err(error("noncanonical keyed SQL Source"));
            }
            rows = rows
                .checked_add(cut.state.offset)
                .ok_or_else(|| error("Source position overflow"))?;
            inputs.push(cut.clone());
        }
        if inputs.len() != n {
            return Err(error("incomplete keyed SQL Source vector"));
        }
        Ok(StreamCut {
            version: 1,
            rows,
            input_rows: rows,
            cursor: 0,
            inputs,
        })
    }
    pub fn output(&self) -> Result<&Output> {
        let root = ChangeStages::compile(&self.spec.graph()?)?.root;
        self.prepared
            .iter()
            .find_map(|p| match &p.state {
                State::Stage { stage, output, .. } if *stage == root => output.as_ref(),
                _ => None,
            })
            .ok_or_else(|| error("keyed SQL has no root output"))
    }
    pub fn relation(&self) -> Result<KeyedStagesSnapshot> {
        let graph = self.spec.graph()?;
        let layout = ChangeStages::compile(&graph)?;
        let mut stages = vec![];
        for stage in &layout.stages {
            let host = self
                .prepared
                .iter()
                .find_map(|p| match &p.state {
                    State::Stage {
                        stage: id,
                        router,
                        merge,
                        ..
                    } if *id == stage.id => Some((router, merge)),
                    _ => None,
                })
                .ok_or_else(|| error("keyed SQL has no stage host"))?;
            let owners = self
                .prepared
                .iter()
                .filter_map(|p| match &p.state {
                    State::Owner { stage: id, state } if *id == stage.id => Some(state.clone()),
                    _ => None,
                })
                .collect::<Vec<_>>();
            stages.push(KeyedOutputMerge::assemble_prepared(
                self.spec.stage_plan(stage.id, self.round.parallelism)?,
                host.0,
                &owners,
                host.1,
            )?);
        }
        KeyedStagesSnapshot::assemble(
            &graph,
            KeyGroupLayout::new(self.spec.groups, self.round.parallelism)?,
            stages,
        )
    }
    pub(crate) fn state_refs(&self) -> Vec<&StateSnapshot> {
        self.prepared
            .iter()
            .flat_map(|p| match &p.state {
                State::Source { .. } => vec![],
                State::Stage { router, .. } => vec![&router.ledger],
                State::Owner { state, .. } => state
                    .groups
                    .iter()
                    .flat_map(|g| {
                        std::iter::once(&g.state.ledger).chain(g.state.operators.values().map(
                            |op| match op {
                                OperatorSnapshot::Join(j) => &j.state,
                                OperatorSnapshot::Aggregate(a) => &a.state,
                            },
                        ))
                    })
                    .collect(),
            })
            .collect()
    }
    /// Structural and receipt validation only. Worker roles import and verify
    /// their own state files; the global coordinator additionally runs validate.
    pub fn validate_metadata(&self) -> Result<()> {
        let graph = self.spec.graph()?;
        let layout = ChangeStages::compile(&graph)?;
        let roles = self.spec.roles(self.round.parallelism)?;
        let fingerprint = self.round.fingerprint(&self.spec)?;
        if !matches!(self.version, 1 | 2)
            || self.version == 2 && !self.spec.has_kafka()?
            || self.profile != "sql_keyed_change_stages"
            || self.prepared.len() != roles.len()
        {
            return Err(error("keyed SQL metadata profile/topology mismatch"));
        }
        for (id, (p, role)) in self.prepared.iter().zip(&roles).enumerate() {
            if p.participant != self.round.participants[id]
                || p.round_sha256 != fingerprint
                || p.state.role() != *role
            {
                return Err(error("foreign keyed SQL metadata participant"));
            }
            match &p.state {
                State::Source { cut, .. }
                    if cut.delivered != cut.state.offset
                        || cut.max_event.is_some()
                        || cut.watermark.is_some() =>
                {
                    return Err(error("keyed Source metadata not drained"));
                }
                State::Stage { stage, output, .. }
                    if output.is_some() != (*stage == layout.root) =>
                {
                    return Err(error("keyed output metadata has wrong role"));
                }
                _ => {}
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
        for prepared in &self.prepared {
            if let State::Stage {
                stage, source_cuts, ..
            } = &prepared.state
            {
                if self.version == 1 {
                    if source_cuts.is_some() {
                        return Err(error("legacy keyed cut cannot carry raw33 witnesses"));
                    }
                } else {
                    let expected = layout.stages[*stage]
                        .inputs
                        .iter()
                        .filter_map(|input| match input {
                            ChangeStageInput::Source(raw) => {
                                Some((*raw, sources.inputs[*raw].clone()))
                            }
                            _ => None,
                        })
                        .collect::<Vec<_>>();
                    let cuts = source_cuts
                        .as_ref()
                        .ok_or_else(|| error("missing host Source witnesses"))?;
                    if !same(cuts, &expected)? {
                        return Err(error(
                            "host Source witnesses differ from global Source preparations",
                        ));
                    }
                }
            }
        }
        for (i, port) in graph.ports.iter().enumerate() {
            if !same(
                &sources.inputs[i].state.files,
                &sources.inputs[port.initial_group].state.files,
            )? {
                return Err(error("keyed shared selection metadata mismatch"));
            }
        }
        let relation = self.relation()?;
        for stage in &layout.stages {
            for (port, origin) in stage.inputs.iter().enumerate() {
                if let ChangeStageInput::Source(raw) = origin {
                    let source = &sources.inputs[*raw];
                    let cut = &relation.stages[stage.id].ports[port];
                    if source.delivered != cut.sequence
                        || source.ended != cut.ended
                        || cut.tally.removed != 0
                        || cut.tally.added != source.delivered
                    {
                        return Err(error("keyed Source/Router metadata position mismatch"));
                    }
                }
            }
        }
        for stage in &layout.stages {
            let plan = self.spec.stage_plan(stage.id, self.round.parallelism)?;
            let state = &relation.stages[stage.id];
            for group in &state.groups {
                for (input, cut) in group.state.ports.iter().enumerate() {
                    let ended = plan
                        .spec()
                        .routes
                        .iter()
                        .enumerate()
                        .filter(|(_, r)| r.input == input)
                        .all(|(p, _)| state.ports[p].ended);
                    if cut.ended != ended {
                        return Err(error("keyed group EOF metadata differs from Router"));
                    }
                }
            }
            for (port, origin) in stage.inputs.iter().enumerate() {
                if let ChangeStageInput::Stage(producer) = origin {
                    let a = &relation.stages[*producer];
                    let target = &state.ports[port];
                    if a.output != state.received[port]
                        || a.output.count != target.sequence
                        || a.ports.iter().all(|p| p.ended) != target.ended
                    {
                        return Err(error("keyed stage edge metadata is not aligned"));
                    }
                }
            }
        }
        if self.output()?.flow != relation.stages[layout.root].output {
            return Err(error("keyed root/output metadata history mismatch"));
        }
        Ok(())
    }
    /// Kafka offset vectors require downstream receipts in every runtime cut.
    /// Legacy v1 metadata remains readable for inspection, never for execution.
    pub fn validate_runtime_version(&self) -> Result<()> {
        if self.spec.has_kafka()? && self.version != 2 {
            return Err(Error::unsupported(
                "Kafka keyed restore requires v2 host Source witnesses (raw33)",
            ));
        }
        Ok(())
    }
    pub fn validate(&self, directory: &Path, c: &dyn ExecutionControl) -> Result<()> {
        self.validate_metadata()?;
        check(c)?;
        let graph = self.spec.graph()?;
        let layout = ChangeStages::compile(&graph)?;
        let roles = self.spec.roles(self.round.parallelism)?;
        let fingerprint = self.round.fingerprint(&self.spec)?;
        if !matches!(self.version, 1 | 2)
            || self.profile != "sql_keyed_change_stages"
            || self.prepared.len() != roles.len()
        {
            return Err(error("keyed SQL decision profile/topology mismatch"));
        }
        for (id, (p, role)) in self.prepared.iter().zip(&roles).enumerate() {
            if p.participant != self.round.participants[id]
                || p.round_sha256 != fingerprint
                || p.state.role() != *role
            {
                return Err(error("keyed SQL prepare is foreign or noncanonical"));
            }
            match &p.state {
                State::Source { cut, .. }
                    if cut.delivered != cut.state.offset
                        || cut.max_event.is_some()
                        || cut.watermark.is_some() =>
                {
                    return Err(error("keyed Source cut is not drained raw append"));
                }
                State::Stage { stage, output, .. }
                    if output.is_some() != (*stage == layout.root) =>
                {
                    return Err(error("keyed output must belong only to root stage"));
                }
                _ => {}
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
        for (i, p) in graph.ports.iter().enumerate() {
            if !same(
                &sources.inputs[i].state.files,
                &sources.inputs[p.initial_group].state.files,
            )? {
                return Err(error("keyed shared Source selection differs"));
            }
        }
        let directory = fs::canonicalize(directory).map_err(arrow_error)?;
        for s in self.state_refs() {
            s.verify_file(&directory, c).map_err(|e| {
                Error::new(
                    e.code,
                    format!("keyed state artifact {}: {}", s.path, e.message),
                )
            })?;
        }
        let relation = self.relation()?;
        for stage in &layout.stages {
            for (port, input) in stage.inputs.iter().enumerate() {
                if let ChangeStageInput::Source(raw) = input {
                    let s = &sources.inputs[*raw];
                    let p = &relation.stages[stage.id].ports[port];
                    if p.sequence != s.delivered
                        || p.ended != s.ended
                        || p.tally.removed != 0
                        || p.tally.added != s.delivered
                    {
                        return Err(error("keyed Source position differs from Router input"));
                    }
                }
            }
        }
        let audit = Audit(directory.join(format!(
            "keyed-audit-{}-{}",
            std::process::id(),
            AUDIT.fetch_add(1, Ordering::Relaxed)
        )));
        fs::create_dir(&audit.0).map_err(arrow_error)?;
        let config = self.spec.config()?;
        let runtime = KeyedStagesRuntime::open(
            &graph,
            KeyGroupLayout::new(self.spec.groups, self.round.parallelism)?,
            &config,
            &audit.0,
            Some(&relation),
            c,
        )
        .map_err(|e| {
            Error::new(
                e.code,
                format!("keyed decision runtime open: {}", e.message),
            )
        })?;
        if self.round.kind == "final" && !runtime.complete() {
            return Err(error("keyed Final has unfinished participants"));
        }
        drop(runtime);
        let output = self.output()?;
        if output.flow != relation.stages[layout.root].output {
            return Err(error("keyed root and Sink histories differ"));
        }
        output
            .validate(
                &directory,
                &self.spec.sink_root,
                self.round.epoch,
                &graph.nodes[graph.root].schema,
                config.memory_limit_bytes / 8,
            )
            .map_err(|e| {
                Error::new(
                    e.code,
                    format!("keyed decision output validate: {}", e.message),
                )
            })?;
        Ok(())
    }
    pub(crate) fn follows(&self, previous: Option<&Self>, retired: bool) -> Result<()> {
        let Some(old) = previous else {
            if !retired {
                if self.round.epoch != 1
                    || self.round.kind != "checkpoint"
                    || self.round.correlation_id.is_some()
                    || self.source_cut()?.input_rows != 0
                    || self.output()?.flow.count != 0
                    || !self.output()?.files.is_empty()
                {
                    return Err(error("keyed lineage requires initial zero checkpoint"));
                }
                return Ok(());
            }
            // The earliest survivor of a maintained chain: its zero cut was
            // retired behind a strict tombstone, so only identity applies.
            if self.round.epoch == 0 || self.round.kind == "final" {
                return Err(error("keyed lineage cannot start from a final epoch"));
            }
            return Ok(());
        };
        let before = old.output()?;
        let after = self.output()?;
        if self.version < old.version
            || old.round.epoch >= self.round.epoch
            || !retired && old.round.epoch.checked_add(1) != Some(self.round.epoch)
            || old.round.kind == "final"
            || old.spec.fingerprint()? != self.spec.fingerprint()?
            || before.files.len() > after.files.len()
            || !same(&before.files, &after.files[..before.files.len()])?
            || before.flow.count > after.flow.count
            || before.flow.count == after.flow.count && before.flow != after.flow
        {
            return Err(error("keyed history forks identity/output or skips epoch"));
        }
        for (a, b) in old
            .source_cut()?
            .inputs
            .iter()
            .zip(self.source_cut()?.inputs)
        {
            source_progress(a, &b)?;
        }
        for (a, b) in old.relation()?.stages.iter().zip(self.relation()?.stages) {
            if a.output.count > b.output.count
                || a.output.count == b.output.count && a.output != b.output
            {
                return Err(error("keyed stage output history changed without progress"));
            }
            for ((pa, fa), (pb, fb)) in a
                .ports
                .iter()
                .zip(&a.received)
                .zip(b.ports.iter().zip(&b.received))
            {
                if pa.sequence > pb.sequence
                    || pa.ended && !pb.ended
                    || fa.count > fb.count
                    || fa.count == fb.count && fa != fb
                {
                    return Err(error(
                        "keyed Router history regressed or changed without progress",
                    ));
                }
            }
            for (fa, fb) in a.filtered.iter().zip(&b.filtered) {
                if fa.count > fb.count || fa.count == fb.count && fa != fb {
                    return Err(error("keyed filtered history changed without progress"));
                }
            }
            for ga in &a.groups {
                let gb = b
                    .groups
                    .iter()
                    .find(|g| g.key_group == ga.key_group)
                    .ok_or_else(|| error("keyed history lost a group"))?;
                if ga.state.emitted > gb.state.emitted
                    || ga.state.emitted == gb.state.emitted
                        && ga.state.flows.as_ref().map(|f| &f.output)
                            != gb.state.flows.as_ref().map(|f| &f.output)
                {
                    return Err(error(
                        "keyed group output regressed or changed without progress",
                    ));
                }
                for ((pa, fa), (pb, fb)) in ga
                    .state
                    .ports
                    .iter()
                    .zip(&ga.routed)
                    .zip(gb.state.ports.iter().zip(&gb.routed))
                {
                    if pa.sequence > pb.sequence
                        || pa.ended && !pb.ended
                        || fa.count > fb.count
                        || fa.count == fb.count && fa != fb
                    {
                        return Err(error(
                            "keyed group input history regressed or changed without progress",
                        ));
                    }
                }
            }
        }
        Ok(())
    }
}

fn source_progress(a: &StreamLeafCut, b: &StreamLeafCut) -> Result<()> {
    if a.state.offset > b.state.offset
        || a.ended && !b.ended
        || !same(&a.state.files, &b.state.files)?
    {
        return Err(error("keyed Source history regressed or changed selection"));
    }
    match (&a.state.kafka, &b.state.kafka) {
        (Some(a), Some(b)) if a.cluster_id == b.cluster_id && a.topic == b.topic => {
            if a.partitions.iter().any(|p| p.stop_offset.is_some())
                && a.partitions.len() != b.partitions.len()
            {
                return Err(error("bounded keyed Kafka partition selection changed"));
            }
            for p in &a.partitions {
                let q = b
                    .partitions
                    .iter()
                    .find(|q| q.partition == p.partition)
                    .ok_or_else(|| error("keyed Source lost a Kafka partition"))?;
                if p.next_offset > q.next_offset
                    || p.stop_offset != q.stop_offset
                    || p.max_event
                        .is_some_and(|t| q.max_event.is_none_or(|u| u < t))
                {
                    return Err(error(
                        "keyed Kafka partition history regressed or changed bounds",
                    ));
                }
            }
        }
        (None, None) => {}
        _ => return Err(error("keyed Source changed Kafka identity")),
    }
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn kafka_partition_progress_cannot_be_hidden_by_total_progress() {
        let a:StreamLeafCut=serde_json::from_value(serde_json::json!({"path":"source","state":{"offset":3,"files":[],"kafka":{"cluster_id":"cluster","topic":"events","partitions":[{"partition":0,"next_offset":10,"stop_offset":50,"max_event":null},{"partition":1,"next_offset":20,"stop_offset":50,"max_event":null}]}},"delivered":3,"max_event":null,"watermark":null,"ended":false})).unwrap();
        let mut b = a.clone();
        b.state.offset = 5;
        b.delivered = 5;
        b.state.kafka.as_mut().unwrap().partitions[0].next_offset = 12;
        assert!(source_progress(&a, &b).is_ok());
        b.state.kafka.as_mut().unwrap().partitions[1].next_offset = 19;
        assert!(source_progress(&a, &b).is_err());
        b.state.kafka.as_mut().unwrap().partitions.pop();
        assert!(source_progress(&a, &b).is_err());
        let mut b = a.clone();
        b.state.kafka.as_mut().unwrap().topic = "different".into();
        assert!(source_progress(&a, &b).is_err());
    }
}

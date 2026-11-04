//! Immutable per-stage materialization for bounded, multi-input batch graphs.
use crate::{
    broadcast, checkpoint,
    columnar::{arrow_error, batch_rows},
    join,
    materialize::{BatchOutput, Kernel, MaterializedExecution, Rows, Table, TableWriter},
    plan_wire,
    relational_state::{LeafCut, RelCut},
    shuffle_io::{FilePart, Reader, check},
    source::{Input, InputPoll, SourceState},
    storage,
    task_input::TaskInput,
    wire::v1,
};
use lume_application::*;
use lume_core::*;
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ArtifactRef {
    pub stage: StageId,
    pub attempt: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Action {
    Prepare,
    RestoreFinal,
    Execute {
        generation: String,
        stage: StageId,
        inputs: Vec<ArtifactRef>,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Initial {
    pub version: u32,
    pub job: String,
    pub attempt: String,
    pub fingerprint: String,
    pub cut: RelCut,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LegacyArtifact {
    version: u32,
    job: String,
    fingerprint: String,
    generation: String,
    reference: ArtifactRef,
    inputs: Vec<ArtifactRef>,
    schema: v1::Schema,
    file: FilePart,
    cut: RelCut,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Data {
    Table(FilePart),
    Hash(Vec<FilePart>),
    RoundRobin(Vec<FilePart>),
    Broadcast {
        table: FilePart,
        matched: Option<broadcast::Matches>,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Artifact {
    version: u32,
    job: String,
    fingerprint: String,
    generation: String,
    reference: ArtifactRef,
    inputs: Vec<ArtifactRef>,
    schema: v1::Schema,
    data: Data,
    cut: RelCut,
}
impl Artifact {
    pub fn rows(&self) -> u64 {
        self.files()
            .iter()
            .fold(0u64, |n, f| n.saturating_add(f.rows))
    }
    pub fn bytes(&self) -> u64 {
        self.files()
            .iter()
            .fold(0u64, |n, f| n.saturating_add(f.bytes))
            .saturating_add(match &self.data {
                Data::Broadcast {
                    matched: Some(m), ..
                } => m.bytes,
                _ => 0,
            })
    }
    pub fn input_rows(&self) -> u64 {
        self.cut.input_rows
    }
    pub fn inputs(&self) -> &[ArtifactRef] {
        &self.inputs
    }
    fn files(&self) -> Vec<&FilePart> {
        match &self.data {
            Data::Table(file) => vec![file],
            Data::Hash(files) | Data::RoundRobin(files) => files.iter().collect(),
            Data::Broadcast { table, .. } => vec![table],
        }
    }
    fn file(&self, member: Option<u16>) -> Result<FilePart> {
        match (&self.data, member) {
            (Data::Table(file), None) | (Data::Broadcast { table: file, .. }, None) => {
                Ok(file.clone())
            }
            (Data::Hash(files) | Data::RoundRobin(files), Some(i)) => files
                .get(usize::from(i))
                .cloned()
                .ok_or_else(|| Error::validation("missing Hash member")),
            _ => Err(Error::validation(
                "relational artifact kind does not match its input edge",
            )),
        }
    }
    fn publish(&self, path: &Path) -> Result<()> {
        if self.version == 1 {
            write(
                path,
                &LegacyArtifact {
                    version: self.version,
                    job: self.job.clone(),
                    fingerprint: self.fingerprint.clone(),
                    generation: self.generation.clone(),
                    reference: self.reference.clone(),
                    inputs: self.inputs.clone(),
                    schema: self.schema.clone(),
                    cut: self.cut.clone(),
                    file: self.file(None)?,
                },
            )
        } else {
            write(path, self)
        }
    }
}
impl From<LegacyArtifact> for Artifact {
    fn from(v: LegacyArtifact) -> Self {
        Self {
            version: v.version,
            job: v.job,
            fingerprint: v.fingerprint,
            generation: v.generation,
            reference: v.reference,
            inputs: v.inputs,
            schema: v.schema,
            cut: v.cut,
            data: Data::Table(v.file),
        }
    }
}
fn version(plan: &PhysicalPlan, config: &SessionConfig, layout: RelBatchLayout) -> u32 {
    if plan.window.is_some() {
        7
    } else if layout.parallel_distinct() {
        6
    } else if plan.contains_shared() {
        5
    } else if plan.contains_union() {
        4
    } else if layout == RelBatchLayout::Broadcast {
        3
    } else if config.parallelism == 1 {
        1
    } else {
        2
    }
}
/// Stage execution validates logical job parallelism independently of the
/// frozen single-kernel admission carrier. Whole-plan local execution stays p1.
pub fn validate(plan: &PhysicalPlan, config: &SessionConfig) -> Result<()> {
    validate_layout(plan, config, RelBatchLayout::Hash)
}
pub fn validate_layout(
    plan: &PhysicalPlan,
    config: &SessionConfig,
    layout: RelBatchLayout,
) -> Result<()> {
    if config.memory_limit_bytes < 2 * 1024 * 1024 {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "relational execution requires at least 2 MiB",
        ));
    }
    if config.checkpoint_interval_ms.is_some() {
        return Err(Error::unsupported(
            "relational batch supports Final decisions only",
        ));
    }
    RelBatchPlan::build_layout(plan, config.parallelism, layout)?;
    Ok(())
}
fn merge_cuts(sources: &[String], artifacts: &[Artifact]) -> Result<Vec<LeafCut>> {
    let mut out = vec![];
    for path in sources {
        let mut found = None;
        for cut in artifacts
            .iter()
            .flat_map(|a| &a.cut.inputs)
            .filter(|c| &c.path == path)
        {
            if let Some(old) = &found {
                if serde_json::to_vec(old).map_err(arrow_error)?
                    != serde_json::to_vec(cut).map_err(arrow_error)?
                {
                    return Err(Error::validation(
                        "partition results disagree on Source provenance",
                    ));
                }
            } else {
                found = Some(cut.clone());
            }
        }
        out.push(
            found.ok_or_else(|| Error::validation("partition result lost Source provenance"))?,
        );
    }
    Ok(out)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    version: u32,
    sha256: String,
    payload: String,
}
fn valid(s: &str) -> Result<()> {
    if s.is_empty()
        || s.len() > 200
        || !s
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err(Error::validation("invalid relational artifact identity"));
    }
    Ok(())
}
fn regular(path: &Path, directory: bool) -> Result<()> {
    let m = fs::symlink_metadata(path).map_err(arrow_error)?;
    if m.file_type().is_symlink() || m.is_dir() != directory || (!directory && !m.is_file()) {
        return Err(Error::validation("redirected relational artifact path"));
    }
    Ok(())
}
fn root(context: &ExecutionContext) -> Result<PathBuf> {
    valid(&context.job_id)?;
    let root = Path::new(
        context
            .checkpoint_root
            .as_deref()
            .ok_or_else(|| Error::validation("relational stages need durable context"))?,
    )
    .join(&context.job_id)
    .join("relations");
    fs::create_dir_all(&root).map_err(arrow_error)?;
    regular(&root, true)?;
    Ok(root)
}
fn folder(root: &Path, r: &ArtifactRef) -> Result<PathBuf> {
    valid(&r.attempt)?;
    Ok(root.join(format!("stage-{}-{}", r.stage, r.attempt)))
}
fn fingerprint(
    plan: &PhysicalPlan,
    config: &SessionConfig,
    layout: RelBatchLayout,
) -> Result<String> {
    if plan.contains_union() || plan.contains_shared() || layout.parallel_distinct() {
        return Ok(storage::hash_bytes(
            &serde_json::to_vec(&(
                version(plan, config, layout),
                plan_wire::Plan::encode(plan)?,
                v1::SessionConfig::from(config),
                checkpoint::StateConfigWire::from(&config.state),
                match layout {
                    RelBatchLayout::Hash => "hash",
                    RelBatchLayout::Broadcast => "broadcast",
                    RelBatchLayout::HashDistinct => "hash_distinct",
                    RelBatchLayout::BroadcastDistinct => "broadcast_distinct",
                },
            ))
            .map_err(arrow_error)?,
        ));
    }
    Ok(storage::hash_bytes(
        &serde_json::to_vec(&(
            version(plan, config, layout),
            plan_wire::Plan::encode(plan)?,
            v1::SessionConfig::from(config),
            checkpoint::StateConfigWire::from(&config.state),
        ))
        .map_err(arrow_error)?,
    ))
}
fn write(path: &Path, payload: &impl Serialize) -> Result<()> {
    let payload = serde_json::to_string(payload).map_err(arrow_error)?;
    let bytes = serde_json::to_vec(&Envelope {
        version: 1,
        sha256: storage::hash_bytes(payload.as_bytes()),
        payload,
    })
    .map_err(arrow_error)?;
    if bytes.len() > 8 * 1024 * 1024 {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "relational manifest exceeds 8 MiB",
        ));
    }
    storage::atomic_publish(path, &bytes)
}
fn read<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T> {
    regular(path, false)?;
    if path.metadata().map_err(arrow_error)?.len() > 8 * 1024 * 1024 {
        return Err(Error::validation(
            "relational manifest exceeds decode bound",
        ));
    }
    let e: Envelope =
        serde_json::from_slice(&fs::read(path).map_err(arrow_error)?).map_err(arrow_error)?;
    if e.version != 1 || storage::hash_bytes(e.payload.as_bytes()) != e.sha256 {
        return Err(Error::validation(
            "relational manifest checksum/version mismatch",
        ));
    }
    serde_json::from_str(&e.payload).map_err(arrow_error)
}
pub fn initial(
    plan: &PhysicalPlan,
    config: &SessionConfig,
    context: &ExecutionContext,
    attempt: &str,
) -> Result<Initial> {
    initial_layout(plan, config, context, attempt, RelBatchLayout::Hash)
}
pub fn initial_layout(
    plan: &PhysicalPlan,
    config: &SessionConfig,
    context: &ExecutionContext,
    attempt: &str,
    layout: RelBatchLayout,
) -> Result<Initial> {
    valid(attempt)?;
    let i: Initial = read(&root(context)?.join(format!("source-{attempt}.json")))?;
    if i.version != version(plan, config, layout)
        || i.job != context.job_id
        || i.attempt != attempt
        || i.fingerprint != fingerprint(plan, config, layout)?
        || i.cut.rows != 0
        || i.cut.input_rows != 0
    {
        return Err(Error::validation(
            "relational initial cut identity mismatch",
        ));
    }
    let SourcePlan::Relational(input) = &plan.source else {
        return Err(Error::validation("relational plan missing"));
    };
    i.cut.validate(input)?;
    Ok(i)
}
pub fn inspect(
    plan: &PhysicalPlan,
    config: &SessionConfig,
    context: &ExecutionContext,
    generation: &str,
    r: &ArtifactRef,
    control: &dyn ExecutionControl,
) -> Result<Artifact> {
    inspect_layout(
        plan,
        config,
        context,
        generation,
        r,
        control,
        RelBatchLayout::Hash,
    )
}
pub fn inspect_layout(
    plan: &PhysicalPlan,
    config: &SessionConfig,
    context: &ExecutionContext,
    generation: &str,
    r: &ArtifactRef,
    control: &dyn ExecutionControl,
    layout: RelBatchLayout,
) -> Result<Artifact> {
    check(control)?;
    let graph = RelBatchPlan::build_layout(plan, config.parallelism, layout)?;
    let stage = graph
        .stages
        .get(&r.stage)
        .ok_or_else(|| Error::validation("unknown artifact stage"))?;
    let i = initial_layout(plan, config, context, generation, layout)?;
    let root = root(context)?;
    let path = folder(&root, r)?;
    regular(&path, true)?;
    let a: Artifact = if version(plan, config, layout) == 1 {
        read::<LegacyArtifact>(&path.join("sealed.json"))?.into()
    } else {
        read(&path.join("sealed.json"))?
    };
    if a.version != version(plan, config, layout)
        || a.job != context.job_id
        || a.fingerprint != i.fingerprint
        || a.generation != generation
        || &a.reference != r
        || a.schema
            .clone()
            .into_iter()
            .map(Into::into)
            .collect::<Schema>()
            != graph.dag.stages[usize::from(r.stage)].output
        || a.rows() != a.cut.rows
        || a.cut.version
            != if plan.contains_shared() {
                3
            } else if plan.contains_union() {
                2
            } else {
                1
            }
        || a.cut.inputs.iter().map(|s| &s.path).collect::<Vec<_>>()
            != stage.sources.iter().collect::<Vec<_>>()
        || a.inputs.iter().map(|r| r.stage).collect::<Vec<_>>() != graph.parents(r.stage)?
    {
        return Err(Error::validation(
            "relational artifact identity/schema/ports mismatch",
        ));
    }
    if a.cut
        .inputs
        .iter()
        .try_fold(0u64, |n, s| n.checked_add(s.state.offset))
        != Some(a.cut.input_rows)
    {
        return Err(Error::validation(
            "relational artifact Source row count mismatch",
        ));
    }
    for s in &a.cut.inputs {
        let original = i
            .cut
            .inputs
            .iter()
            .find(|s0| s0.path == s.path)
            .ok_or_else(|| Error::validation("unknown artifact Source"))?;
        if serde_json::to_vec(&s.state.files).map_err(arrow_error)?
            != serde_json::to_vec(&original.state.files).map_err(arrow_error)?
        {
            return Err(Error::validation("artifact changed frozen file list"));
        }
        match (&s.state.kafka, &original.state.kafka) {
            (Some(k), Some(k0))
                if k.cluster_id == k0.cluster_id
                    && k.topic == k0.topic
                    && k.partitions.len() == k0.partitions.len() =>
            {
                for (p, p0) in k.partitions.iter().zip(&k0.partitions) {
                    if p.partition != p0.partition
                        || p.stop_offset != p0.stop_offset
                        || p.next_offset < p0.next_offset
                        || p.stop_offset.is_none_or(|stop| p.next_offset > stop)
                    {
                        return Err(Error::validation("artifact changed frozen Kafka bounds"));
                    }
                }
            }
            (None, None) => {}
            _ => return Err(Error::validation("artifact Source kind mismatch")),
        }
    }
    match (&stage.op, &a.data) {
        (RelStageOp::HashExchange { hash }, Data::Hash(files))
            if files.len() == usize::from(hash.partitions) => {}
        (RelStageOp::DistinctExchange { routing }, Data::Hash(files))
            if files.len() == usize::from(routing.partitions) => {}
        (RelStageOp::RoundRobin { partitions }, Data::RoundRobin(files))
            if files.len() == usize::from(*partitions) => {}
        (RelStageOp::BroadcastProbe { kind, .. }, Data::Broadcast { matched, .. })
            if matches!(kind, JoinKind::Right | JoinKind::Full) == matched.is_some() =>
        {
            if let Some(m) = matched {
                broadcast::inspect(&path, m, control)?;
            }
        }
        (
            RelStageOp::HashExchange { .. }
            | RelStageOp::DistinctExchange { .. }
            | RelStageOp::RoundRobin { .. }
            | RelStageOp::BroadcastProbe { .. },
            _,
        )
        | (_, Data::Hash(_) | Data::RoundRobin(_) | Data::Broadcast { .. }) => {
            return Err(Error::validation(
                "relational artifact set/probe kind mismatch",
            ));
        }
        _ => {}
    }
    let files = a.files();
    let mut names = std::collections::BTreeSet::new();
    let mut total = Some((0u64, 0u64));
    for (member, file) in files.into_iter().enumerate() {
        if !names.insert(&file.file) {
            return Err(Error::validation("duplicated Hash member file"));
        }
        total = total.and_then(|(rows, bytes)| {
            Some((rows.checked_add(file.rows)?, bytes.checked_add(file.bytes)?))
        });
        let mut reader = Reader::open(
            &path,
            file.clone(),
            a.schema.clone().into_iter().map(Into::into).collect(),
            control,
        )?;
        while let Some(batch) = reader.next()? {
            check(control)?;
            if let RelStageOp::DistinctExchange { routing } = &stage.op {
                for row in batch_rows(&batch)? {
                    if routing.partition(&row)? != member {
                        return Err(Error::validation(
                            "DISTINCT member violates whole-row routing",
                        ));
                    }
                }
            }
        }
    }
    if total.is_none() {
        return Err(Error::validation("relational artifact counters overflow"));
    }
    Ok(a)
}
struct ReadTable {
    reader: Reader,
    cut: RelCut,
}
impl TaskInput for ReadTable {
    fn poll(&mut self) -> Result<InputPoll> {
        Ok(self.reader.next()?.map_or(InputPoll::End, InputPoll::Batch))
    }
    fn snapshot(&self) -> Result<SourceState> {
        Ok(SourceState {
            offset: self.cut.rows,
            files: vec![],
            kafka: None,
        })
    }
    fn original_input_rows(&self) -> Option<u64> {
        Some(self.cut.input_rows)
    }
    fn relational_cut(&self) -> Option<RelCut> {
        Some(self.cut.clone())
    }
    fn is_partitioned(&self) -> bool {
        false
    }
    fn partition_watermark(&self, _: i64) -> Option<i64> {
        None
    }
    fn delay(&self, _: usize) -> Duration {
        Duration::ZERO
    }
}
struct Tracked {
    input: Input,
    state: Arc<Mutex<SourceState>>,
}
impl TaskInput for Tracked {
    fn poll(&mut self) -> Result<InputPoll> {
        let v = self.input.poll();
        *self.state.lock().unwrap() = self.input.snapshot();
        v
    }
    fn snapshot(&self) -> Result<SourceState> {
        Ok(self.input.snapshot())
    }
    fn is_partitioned(&self) -> bool {
        self.input.is_partitioned()
    }
    fn partition_watermark(&self, d: i64) -> Option<i64> {
        self.input.partition_watermark(d)
    }
    fn delay(&self, n: usize) -> Duration {
        self.input.delay(n)
    }
}
struct Project<'a, 'b> {
    writer: &'a mut TableWriter<'b>,
    columns: &'a [usize],
}
impl BatchOutput for Project<'_, '_> {
    fn write(&mut self, batch: &arrow::record_batch::RecordBatch) -> Result<()> {
        for row in batch_rows(batch)? {
            self.writer
                .row(self.columns.iter().map(|i| row[*i].clone()).collect())?;
        }
        Ok(())
    }
}
pub struct Task<'a> {
    pub plan: &'a PhysicalPlan,
    pub config: &'a SessionConfig,
    pub context: &'a ExecutionContext,
    pub attempt: &'a str,
    pub control: &'a dyn ExecutionControl,
    pub observer: &'a mut dyn ExecutionObserver,
    pub kernel: &'a dyn Kernel,
}
impl Task<'_> {
    pub fn execute(&mut self, action: &Action) -> Result<ExecutionResult> {
        self.execute_layout(action, RelBatchLayout::Hash)
    }
    pub fn execute_layout(
        &mut self,
        action: &Action,
        layout: RelBatchLayout,
    ) -> Result<ExecutionResult> {
        validate_layout(self.plan, self.config, layout)?;
        let graph = RelBatchPlan::build_layout(self.plan, self.config.parallelism, layout)?;
        valid(self.attempt)?;
        check(self.control)?;
        match action {
            Action::RestoreFinal => {
                let location = self
                    .context
                    .restore_from
                    .as_deref()
                    .ok_or_else(|| Error::validation("Final recovery location missing"))?;
                if !checkpoint::read(location)?.terminal {
                    return Err(Error::validation("relational restore requires Final"));
                }
                self.kernel.restore(
                    self.plan,
                    self.config,
                    self.context,
                    self.control,
                    self.observer,
                )
            }
            Action::Prepare => {
                let _lineage = checkpoint::Lineage::acquire(self.context, None)?
                    .ok_or_else(|| Error::validation("relational prepare needs lineage"))?;
                check(self.control)?;
                let mut inputs = vec![];
                for s in graph
                    .stages
                    .values()
                    .filter(|s| graph.dag.stages[usize::from(s.id)].kind == BatchStageKind::Source)
                {
                    let RelStageOp::Kernel { plan, .. } = &s.op else {
                        unreachable!()
                    };
                    let source =
                        Input::open_with_budget(&plan.source, self.config.memory_limit_bytes / 3)?;
                    inputs.push(LeafCut {
                        path: s.sources[0].clone(),
                        state: source.snapshot(),
                    });
                    check(self.control)?;
                }
                let cut = RelCut {
                    version: if self.plan.contains_shared() {
                        3
                    } else if self.plan.contains_union() {
                        2
                    } else {
                        1
                    },
                    rows: 0,
                    input_rows: 0,
                    inputs,
                };
                let SourcePlan::Relational(input) = &self.plan.source else {
                    unreachable!()
                };
                cut.validate(input)?;
                let i = Initial {
                    version: version(self.plan, self.config, layout),
                    job: self.context.job_id.clone(),
                    attempt: self.attempt.into(),
                    fingerprint: fingerprint(self.plan, self.config, layout)?,
                    cut,
                };
                write(
                    &root(self.context)?.join(format!("source-{}.json", self.attempt)),
                    &i,
                )?;
                self.empty(0)
            }
            Action::Execute {
                generation,
                stage,
                inputs,
            } => {
                let i = initial_layout(self.plan, self.config, self.context, generation, layout)?;
                if inputs.iter().map(|r| r.stage).collect::<Vec<_>>() != graph.parents(*stage)? {
                    return Err(Error::validation(
                        "relational deployment input ports mismatch",
                    ));
                }
                let spec = graph
                    .stages
                    .get(stage)
                    .ok_or_else(|| Error::validation("unknown relational stage"))?;
                let mut artifacts = vec![];
                let mut tables = vec![];
                for (port, r) in inputs.iter().enumerate() {
                    let a = inspect_layout(
                        self.plan,
                        self.config,
                        self.context,
                        generation,
                        r,
                        self.control,
                        layout,
                    )
                    .map_err(|e| {
                        if e.code == ErrorCode::Cancelled {
                            e
                        } else {
                            Error::new(
                                ErrorCode::Io,
                                format!("relational input artifact unavailable: {e}"),
                            )
                        }
                    })?;
                    let table = Table {
                        root: folder(&root(self.context)?, r)?,
                        schema: a.schema.clone().into_iter().map(Into::into).collect(),
                        file: a.file(
                            match graph
                                .dag
                                .edges
                                .iter()
                                .find(|e| e.consumer == *stage && e.input_port == port)
                                .map(|e| &e.kind)
                            {
                                Some(
                                    BatchEdgeKind::HashMember { partition }
                                    | BatchEdgeKind::PartitionMember { partition },
                                ) => Some(*partition),
                                _ => None,
                            },
                        )?,
                    };
                    artifacts.push(a);
                    tables.push(table);
                }
                if let RelStageOp::Finalize { plan } = &spec.op {
                    let parent = &artifacts[0];
                    return self.kernel.run(
                        plan,
                        self.config,
                        self.context,
                        self.control,
                        self.observer,
                        MaterializedExecution {
                            input: Box::new(ReadTable {
                                reader: tables[0].reader(self.control)?,
                                cut: parent.cut.clone(),
                            }),
                            output: None,
                            checkpoint_plan: layout.parallel_distinct().then_some(self.plan),
                        },
                    );
                }
                let r = ArtifactRef {
                    stage: *stage,
                    attempt: self.attempt.into(),
                };
                let path = folder(&root(self.context)?, &r)?;
                fs::create_dir_all(&path).map_err(arrow_error)?;
                regular(&path, true)?;
                let lock = path.join("active.lock");
                if lock.exists() {
                    regular(&lock, false)?;
                }
                let lease = File::options()
                    .create(true)
                    .truncate(false)
                    .read(true)
                    .write(true)
                    .open(lock)
                    .map_err(arrow_error)?;
                lease.try_lock().map_err(arrow_error)?;
                check(self.control)?;
                let schema = graph.dag.stages[usize::from(*stage)].output.clone();
                let (data, cuts) = match &spec.op {
                    RelStageOp::Kernel { plan, columns } => {
                        let mut source_state = None;
                        let (input, cuts): (Box<dyn TaskInput>, Vec<LeafCut>) = if artifacts
                            .is_empty()
                        {
                            let c = i
                                .cut
                                .inputs
                                .iter()
                                .find(|c| c.path == spec.sources[0])
                                .ok_or_else(|| Error::validation("Source initial cut missing"))?;
                            let input = Input::restore_with_budget(
                                &plan.source,
                                &c.state,
                                self.config.memory_limit_bytes / 3,
                            )?;
                            let state = Arc::new(Mutex::new(c.state.clone()));
                            source_state = Some(state.clone());
                            (Box::new(Tracked { input, state }), vec![])
                        } else {
                            (
                                Box::new(ReadTable {
                                    reader: tables[0].reader(self.control)?,
                                    cut: artifacts[0].cut.clone(),
                                }),
                                artifacts[0].cut.inputs.clone(),
                            )
                        };
                        let table = self.kernel(plan, columns, input, schema.clone(), &path)?;
                        let cuts = if let Some(state) = source_state {
                            let state = state.lock().unwrap().clone();
                            for f in &state.files {
                                check(self.control)?;
                                if fs::metadata(&f.path).map_err(arrow_error)?.len() != f.size
                                    || storage::hash_file(Path::new(&f.path))? != f.sha256
                                {
                                    return Err(Error::validation(
                                        "relational Source changed during stage",
                                    ));
                                }
                            }
                            vec![LeafCut {
                                path: spec.sources[0].clone(),
                                state,
                            }]
                        } else {
                            cuts
                        };
                        (Data::Table(table.file), cuts)
                    }
                    RelStageOp::Join { kind, condition }
                    | RelStageOp::PartitionJoin {
                        kind, condition, ..
                    } => {
                        let table = join::execute(
                            (&tables[0], &tables[1]),
                            (*kind, condition.as_ref(), &schema),
                            &path,
                            &format!("join-{stage}"),
                            self.config.memory_limit_bytes,
                            self.control,
                            self.observer,
                        )?;
                        (
                            Data::Table(table.file),
                            merge_cuts(&spec.sources, &artifacts)?,
                        )
                    }
                    RelStageOp::HashExchange { hash } => {
                        let budget =
                            (self.config.memory_limit_bytes / 8 / usize::from(hash.partitions))
                                .clamp(1024, 64 * 1024);
                        let mut writers = (0..hash.partitions)
                            .map(|p| {
                                TableWriter::new(
                                    &path,
                                    &format!("member-{p}"),
                                    schema.clone(),
                                    budget,
                                    self.control,
                                )
                            })
                            .collect::<Result<Vec<_>>>()?;
                        let mut rows = Rows::new(&tables[0], self.control)?;
                        while let Some((_, row)) = rows.next()? {
                            let keys = hash
                                .keys
                                .iter()
                                .map(|i| row[*i].clone())
                                .collect::<Vec<_>>();
                            let index = hash.partition(&keys)?;
                            writers[index].row(row)?;
                        }
                        let members = writers
                            .into_iter()
                            .map(|w| w.finish().map(|t| t.file))
                            .collect::<Result<Vec<_>>>()?;
                        (Data::Hash(members), merge_cuts(&spec.sources, &artifacts)?)
                    }
                    RelStageOp::DistinctExchange { routing } => {
                        let budget =
                            (self.config.memory_limit_bytes / 8 / usize::from(routing.partitions))
                                .clamp(1024, 64 * 1024);
                        let mut writers = (0..routing.partitions)
                            .map(|p| {
                                TableWriter::new(
                                    &path,
                                    &format!("distinct-{p}"),
                                    schema.clone(),
                                    budget,
                                    self.control,
                                )
                            })
                            .collect::<Result<Vec<_>>>()?;
                        let mut rows = Rows::new(&tables[0], self.control)?;
                        while let Some((_, row)) = rows.next()? {
                            let index = routing.partition(&row)?;
                            writers[index].row(row)?;
                        }
                        let members = writers
                            .into_iter()
                            .map(|w| w.finish().map(|t| t.file))
                            .collect::<Result<Vec<_>>>()?;
                        (Data::Hash(members), merge_cuts(&spec.sources, &artifacts)?)
                    }
                    RelStageOp::PartitionDistinct { .. } => {
                        let mut plan = RelBatchPlan::output_kernel(&schema);
                        plan.distinct = true;
                        let table = self.kernel(
                            &plan,
                            &(0..schema.len()).collect::<Vec<_>>(),
                            Box::new(ReadTable {
                                reader: tables[0].reader(self.control)?,
                                cut: artifacts[0].cut.clone(),
                            }),
                            schema.clone(),
                            &path,
                        )?;
                        (
                            Data::Table(table.file),
                            merge_cuts(&spec.sources, &artifacts)?,
                        )
                    }
                    RelStageOp::RoundRobin { partitions } => {
                        let budget =
                            (self.config.memory_limit_bytes / 8 / usize::from(*partitions))
                                .clamp(1024, 64 * 1024);
                        let mut writers = (0..*partitions)
                            .map(|p| {
                                TableWriter::new(
                                    &path,
                                    &format!("member-{p}"),
                                    schema.clone(),
                                    budget,
                                    self.control,
                                )
                            })
                            .collect::<Result<Vec<_>>>()?;
                        let mut rows = Rows::new(&tables[0], self.control)?;
                        while let Some((index, row)) = rows.next()? {
                            writers[(index % u64::from(*partitions)) as usize].row(row)?;
                        }
                        let members = writers
                            .into_iter()
                            .map(|w| w.finish().map(|t| t.file))
                            .collect::<Result<Vec<_>>>()?;
                        (
                            Data::RoundRobin(members),
                            merge_cuts(&spec.sources, &artifacts)?,
                        )
                    }
                    RelStageOp::BroadcastBuild => {
                        let t = broadcast::tag(&tables[0], &path, schema.clone(), self.control)?;
                        (Data::Table(t.file), merge_cuts(&spec.sources, &artifacts)?)
                    }
                    RelStageOp::BroadcastProbe {
                        kind, condition, ..
                    } => {
                        let (t, matched) = broadcast::probe(
                            (&tables[0], &tables[1]),
                            (*kind, condition.as_ref(), &schema),
                            &path,
                            &format!("broadcast-{stage}"),
                            self.config.memory_limit_bytes,
                            self.control,
                            self.observer,
                        )?;
                        (
                            Data::Broadcast {
                                table: t.file,
                                matched,
                            },
                            merge_cuts(&spec.sources, &artifacts)?,
                        )
                    }
                    RelStageOp::BroadcastResolve { kind, left_width } => {
                        let last = artifacts.len() - 1;
                        let expected = inputs
                            .last()
                            .ok_or_else(|| Error::validation("broadcast build input missing"))?;
                        let first = artifacts[0].inputs.first();
                        let mut matches = vec![];
                        for (n, a) in artifacts[..last].iter().enumerate() {
                            if a.inputs.len() != 2
                                || a.inputs.get(1) != Some(expected)
                                || a.inputs.first() != first
                            {
                                return Err(Error::validation(
                                    "broadcast probe parents are not the same accepted generation",
                                ));
                            }
                            let Data::Broadcast { matched, .. } = &a.data else {
                                return Err(Error::validation("broadcast probe result required"));
                            };
                            if let Some(m) = matched {
                                matches
                                    .push((folder(&root(self.context)?, &inputs[n])?, m.clone()));
                            }
                        }
                        let table = broadcast::resolve(
                            &tables[..last],
                            &tables[last],
                            &matches,
                            (*kind, *left_width, schema.clone()),
                            &path,
                            self.control,
                        )?;
                        (
                            Data::Table(table.file),
                            merge_cuts(&spec.sources, &artifacts)?,
                        )
                    }
                    RelStageOp::Gather | RelStageOp::UnionAll => {
                        let mut writer = TableWriter::new(
                            &path,
                            "gather",
                            schema.clone(),
                            64 * 1024,
                            self.control,
                        )?;
                        for table in &tables {
                            let mut rows = Rows::new(table, self.control)?;
                            while let Some((_, row)) = rows.next()? {
                                writer.row(row)?;
                            }
                        }
                        (
                            Data::Table(writer.finish()?.file),
                            merge_cuts(&spec.sources, &artifacts)?,
                        )
                    }
                    _ => unreachable!(),
                };
                let input_rows = cuts
                    .iter()
                    .try_fold(0u64, |n, s| n.checked_add(s.state.offset))
                    .ok_or_else(|| Error::validation("relational Source count overflow"))?;
                let a = Artifact {
                    version: version(self.plan, self.config, layout),
                    job: self.context.job_id.clone(),
                    fingerprint: i.fingerprint,
                    generation: generation.clone(),
                    reference: r,
                    inputs: inputs.clone(),
                    schema: schema.iter().map(Into::into).collect(),
                    cut: RelCut {
                        version: if self.plan.contains_shared() {
                            3
                        } else if self.plan.contains_union() {
                            2
                        } else {
                            1
                        },
                        rows: match &data {
                            Data::Table(f) | Data::Broadcast { table: f, .. } => f.rows,
                            Data::Hash(fs) | Data::RoundRobin(fs) => fs
                                .iter()
                                .try_fold(0u64, |n, f| n.checked_add(f.rows))
                                .ok_or_else(|| Error::validation("Hash rows overflow"))?,
                        },
                        input_rows,
                        inputs: cuts,
                    },
                    data,
                };
                a.publish(&path.join("sealed.json"))?;
                self.empty(input_rows)
            }
        }
    }
    fn kernel(
        &mut self,
        plan: &PhysicalPlan,
        columns: &[usize],
        input: Box<dyn TaskInput>,
        schema: Schema,
        path: &Path,
    ) -> Result<Table> {
        let mut writer = TableWriter::new(path, "output", schema, 64 * 1024, self.control)?;
        let mut output = Project {
            writer: &mut writer,
            columns,
        };
        let mut config = self.config.clone();
        config.checkpoint_interval_ms = None;
        config.parallelism = 1;
        if config.state.local_directory.is_none() {
            config.state.local_directory = Some(path.join("state").to_string_lossy().into());
        }
        self.kernel.run(
            plan,
            &config,
            &ExecutionContext::default(),
            self.control,
            &mut NoopObserver,
            MaterializedExecution {
                input,
                output: Some(&mut output),
                checkpoint_plan: None,
            },
        )?;
        writer.finish()
    }
    fn empty(&self, input_rows: u64) -> Result<ExecutionResult> {
        Ok(ExecutionResult {
            stopped: false,
            schema: vec![],
            rows: vec![],
            metrics: Metrics {
                input_rows,
                ..Default::default()
            },
            output_files: vec![],
            preview_truncated: false,
        })
    }
}

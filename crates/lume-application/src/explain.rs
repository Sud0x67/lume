//! Immutable deployment diagnostics, separate from deployable query plans.
use crate::SessionConfig;
use lume_core::*;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug)]
pub struct ExplainedPlan {
    pub plan: PhysicalPlan,
    pub execution: ExecutionExplanation,
}
impl ExplainedPlan {
    pub fn validate(&self) -> Result<()> {
        self.execution.validate()?;
        let ids = self
            .plan
            .nodes
            .iter()
            .map(|n| n.id)
            .collect::<BTreeSet<_>>();
        for node in &self.execution.nodes {
            if node.operator_ids.iter().any(|id| !ids.contains(id)) {
                return Err(Error::validation(
                    "explanation refers to an unknown logical operator",
                ));
            }
        }
        let final_node = self
            .execution
            .nodes
            .iter()
            .find(|n| !self.execution.edges.iter().any(|e| e.producer == n.id))
            .unwrap();
        if final_node.output != self.plan.output_schema {
            return Err(Error::validation(
                "explanation final schema differs from query",
            ));
        }
        Ok(())
    }
}
#[derive(Clone, Debug)]
pub struct ExecutionExplanation {
    pub layout: String,
    pub parallelism: u16,
    pub task_memory_bytes: usize,
    pub nodes: Vec<ExecutionPlanNode>,
    pub edges: Vec<ExecutionPlanEdge>,
    pub notes: Vec<String>,
}
#[derive(Clone, Debug)]
pub struct ExecutionPlanNode {
    pub id: String,
    pub label: String,
    pub detail: String,
    pub partition: Option<u16>,
    pub inputs: Vec<Schema>,
    pub output: Schema,
    pub operator_ids: Vec<usize>,
}
#[derive(Clone, Debug)]
pub struct ExecutionPlanEdge {
    pub id: String,
    pub producer: String,
    pub consumer: String,
    pub input_port: usize,
    pub distribution: String,
    pub partition: Option<u16>,
    pub blocking: bool,
    pub schema: Schema,
}
impl ExecutionExplanation {
    /// Logical time/state requirements accompany the chosen topology. These
    /// are static requirements, never sampled offsets or runtime metrics.
    pub fn describe_query(&mut self, plan: &PhysicalPlan) {
        fn visit(p: &PhysicalPlan, notes: &mut BTreeSet<String>) {
            if p.mode == ExecutionMode::Streaming && p.aggregate {
                notes.insert(
                    "State: keyed aggregate accumulators are maintained across events.".into(),
                );
            }
            if p.mode == ExecutionMode::Streaming && p.distinct {
                notes.insert(
                    "State: incremental DISTINCT membership is retained across events.".into(),
                );
            }
            if let Some(w) = &p.window {
                notes.insert(format!(
                    "Window: time column {}, size {} ms, assignment {:?}, offset {} ms; {}.",
                    w.time_index,
                    w.size_ms,
                    w.kind,
                    w.offset_ms,
                    if p.mode == ExecutionMode::Streaming {
                        "event-time progress and window timers"
                    } else {
                        "finite-input window grouping"
                    }
                ));
            }
            if p.mode == ExecutionMode::Batch && (p.distinct || !p.order_by.is_empty()) {
                notes.insert("Workspace: bounded batch sorting/deduplication can spill; global ORDER/LIMIT belongs to the final output boundary.".into());
            }
            fn source(s: &SourcePlan, notes: &mut BTreeSet<String>) {
                match s {
                    SourcePlan::Table(t) => {
                        if let Some(w) = &t.watermark {
                            notes.insert(format!("Watermark: {}.{} minus {} ms; wall-clock time alone does not close an event-time window.",t.name,w.column,w.delay_ms));
                        }
                    }
                    SourcePlan::Relational(r) => {
                        fn input(r: &RelInput, notes: &mut BTreeSet<String>) {
                            match &r.kind {
                                RelInputKind::Kernel { plan, .. } => visit(plan, notes),
                                RelInputKind::Shared { input: r, .. } => input(r, notes),
                                RelInputKind::Join { left, right, .. }
                                | RelInputKind::UnionAll { left, right } => {
                                    input(left, notes);
                                    input(right, notes);
                                }
                            }
                        }
                        input(r, notes);
                    }
                    _ => {}
                }
            }
            source(&p.source, notes);
        }
        let mut notes = BTreeSet::new();
        visit(plan, &mut notes);
        self.notes.extend(notes);
    }
    pub fn new(layout: &str, parallelism: u16, config: &SessionConfig) -> Self {
        Self {
            layout: layout.into(), parallelism,
            task_memory_bytes: config.memory_limit_bytes,
            nodes: vec![], edges: vec![],
            notes: vec![
                "Planning only: inputs have not been opened or pinned; no tasks or slots have been reserved.".into(),
                "Worker capabilities describe the current cached pool; submission validates them again. Task memory is a budget, not a process RSS limit.".into(),
            ],
        }
    }
    pub fn changing_stages(plan: &PhysicalPlan, config: &SessionConfig) -> Result<Self> {
        let graph = ChangeGraph::compile(plan, ChangelogMode::Retract)?;
        let layout = ChangeStages::compile(&graph)?;
        let mut result = Self::new("change_stages", 1, config);
        for (id, source) in graph.ports.iter().enumerate() {
            result.nodes.push(ExecutionPlanNode {
                id: format!("task-{id}"),
                label: match &source.source {
                    SourcePlan::Table(t) => format!("Source: {}", t.name),
                    _ => "Source".into(),
                },
                detail: format!("{:?} · Append", source.boundedness),
                partition: None,
                inputs: vec![],
                output: source.source.schema(),
                operator_ids: vec![],
            });
        }
        for stage in &layout.stages {
            let id = graph.ports.len() + stage.id;
            let operators = stage
                .program
                .nodes
                .iter()
                .filter_map(|n| match n.op {
                    ChangeOp::Aggregate { .. } => Some("Aggregate"),
                    ChangeOp::Join { .. } => Some("Join"),
                    ChangeOp::Map { .. } => Some("Filter / Project"),
                    ChangeOp::Union { .. } => Some("Union"),
                    ChangeOp::Source { .. } => None,
                })
                .collect::<Vec<_>>();
            result.nodes.push(ExecutionPlanNode {
                id: format!("task-{id}"),
                label: format!("Compute Stage {}", stage.id),
                detail: operators.join(" → "),
                partition: None,
                inputs: stage
                    .program
                    .ports
                    .iter()
                    .map(|p| stage.program.nodes[p.node].schema.clone())
                    .collect(),
                output: stage.program.nodes[stage.program.root].schema.clone(),
                operator_ids: vec![],
            });
            for (port, input) in stage.inputs.iter().enumerate() {
                let producer = match input {
                    ChangeStageInput::Source(p) => *p,
                    ChangeStageInput::Stage(p) => graph.ports.len() + p,
                };
                result.edges.push(ExecutionPlanEdge {
                    id: format!("change-{producer}-{id}"),
                    producer: format!("task-{producer}"),
                    consumer: format!("task-{id}"),
                    input_port: port,
                    distribution: "forward".into(),
                    partition: None,
                    blocking: false,
                    schema: stage.program.nodes[stage.program.ports[port].node]
                        .schema
                        .clone(),
                });
            }
        }
        result.describe_query(plan);
        result.validate()?;
        Ok(result)
    }
    pub fn keyed_stages(plan: &PhysicalPlan, config: &SessionConfig, groups: u16) -> Result<Self> {
        let parallelism = u16::try_from(config.parallelism)
            .map_err(|_| Error::validation("keyed parallelism overflow"))?;
        let graph = ChangeGraph::compile(plan, ChangelogMode::Append)?;
        let layout = ChangeStages::compile(&graph)?;
        let routing = KeyGroupLayout::new(groups, parallelism)?;
        let keyed = layout
            .stages
            .iter()
            .map(|s| KeyedChangeStage::compile(s, routing))
            .collect::<Result<Vec<_>>>()?;
        let mut cursor = graph.ports.len();
        let mut hosts = vec![];
        let mut owners = vec![];
        for k in &keyed {
            hosts.push(cursor);
            owners.push(
                (cursor + 1..cursor + 1 + usize::from(k.layout.parallelism)).collect::<Vec<_>>(),
            );
            cursor += 1 + usize::from(k.layout.parallelism);
        }
        let mut result = Self::new("keyed_stages", parallelism, config);
        for (id, port) in graph.ports.iter().enumerate() {
            result.nodes.push(ExecutionPlanNode {
                id: format!("task-{id}"),
                label: match &port.source {
                    SourcePlan::Table(t) => format!("Source: {}", t.name),
                    _ => "Source".into(),
                },
                detail: format!("{:?} · Append", port.boundedness),
                partition: None,
                inputs: vec![],
                output: port.source.schema(),
                operator_ids: vec![],
            });
        }
        for stage in &layout.stages {
            let k = &keyed[stage.id];
            let host = hosts[stage.id];
            let out = stage.program.nodes[stage.program.root].schema.clone();
            for (port, origin) in stage.inputs.iter().enumerate() {
                let raw = stage.program.nodes[stage.program.ports[port].node]
                    .schema
                    .clone();
                let input = k.routes[port].input;
                let projected = k.program.nodes[k.program.ports[input].node].schema.clone();
                let id = format!("task-{host}-route-{port}");
                result.nodes.push(ExecutionPlanNode {
                    id: id.clone(),
                    label: format!("Stage {} · Route {}", stage.id, port),
                    detail: "按 SQL 键路由状态组；与 Merge 共用宿主任务".into(),
                    partition: None,
                    inputs: vec![raw.clone()],
                    output: projected.clone(),
                    operator_ids: vec![],
                });
                let producer = match origin {
                    ChangeStageInput::Source(p) => *p,
                    ChangeStageInput::Stage(s) => hosts[*s],
                };
                result.edges.push(ExecutionPlanEdge {
                    id: format!("input-{producer}-{host}-{port}"),
                    producer: format!("task-{producer}"),
                    consumer: id.clone(),
                    input_port: 0,
                    distribution: "forward".into(),
                    partition: None,
                    blocking: false,
                    schema: raw,
                });
                for (owner, task) in owners[stage.id].iter().enumerate() {
                    result.edges.push(ExecutionPlanEdge {
                        id: format!("hash-{host}-{port}-{task}"),
                        producer: id.clone(),
                        consumer: format!("task-{task}"),
                        input_port: port,
                        distribution: "hash_stream".into(),
                        partition: Some(owner as u16),
                        blocking: false,
                        schema: projected.clone(),
                    });
                }
            }
            for (owner, task) in owners[stage.id].iter().enumerate() {
                let range = k.layout.range(owner as u16)?;
                result.nodes.push(ExecutionPlanNode {
                    id: format!("task-{task}"),
                    label: format!("Stage {} · Owner {owner}", stage.id),
                    detail: if k.keyed {
                        format!("Key Groups {}–{}", range.first, range.last)
                    } else {
                        "单实例关系程序".into()
                    },
                    partition: Some(owner as u16),
                    inputs: k
                        .routes
                        .iter()
                        .map(|r| {
                            k.program.nodes[k.program.ports[r.input].node]
                                .schema
                                .clone()
                        })
                        .collect(),
                    output: out.clone(),
                    operator_ids: vec![],
                });
                result.edges.push(ExecutionPlanEdge {
                    id: format!("merge-{task}-{host}"),
                    producer: format!("task-{task}"),
                    consumer: format!("task-{host}"),
                    input_port: owner,
                    distribution: "forward".into(),
                    partition: None,
                    blocking: false,
                    schema: out.clone(),
                });
            }
            result.nodes.push(ExecutionPlanNode {
                id: format!("task-{host}"),
                label: format!("Stage {} · Merge", stage.id),
                detail: "归并组内有序变更，与 Router 共用宿主任务".into(),
                partition: None,
                inputs: vec![out.clone(); owners[stage.id].len()],
                output: out,
                operator_ids: vec![],
            });
        }
        result.notes.push(format!(
            "固定 {groups} 个 Key Group；执行并行度 {parallelism}，单实例算子按规范计划降为 1。"
        ));
        result.notes.push(
            "Router 与 Merge 共用一个宿主任务；各 Owner 单独部署。预算按实际组数与通道数预留。"
                .into(),
        );
        result.describe_query(plan);
        result.validate()?;
        Ok(result)
    }
    pub fn single(plan: &PhysicalPlan, config: &SessionConfig, layout: &str) -> Self {
        let mut result = Self::new(layout, 1, config);
        result.nodes.push(ExecutionPlanNode {
            id: "task-0".into(),
            label: "Query Kernel".into(),
            detail: plan
                .nodes
                .iter()
                .map(|n| format!("{}: {}", n.label, n.detail))
                .collect::<Vec<_>>()
                .join("; "),
            partition: None,
            inputs: vec![],
            output: plan.output_schema.clone(),
            operator_ids: plan.nodes.iter().map(|n| n.id).collect(),
        });
        result
    }
    pub fn batch(
        dag: &BatchDag,
        labels: impl Fn(StageId) -> String,
        layout: &str,
        parallelism: u16,
        config: &SessionConfig,
    ) -> Result<Self> {
        dag.validate()?;
        let mut result = Self::new(layout, parallelism, config);
        result.nodes = dag
            .stages
            .iter()
            .map(|s| ExecutionPlanNode {
                id: format!("rel-{}", s.id),
                label: labels(s.id),
                detail: format!("{} output columns", s.output.len()),
                partition: match s.kind {
                    BatchStageKind::Compute { partition } => partition,
                    _ => None,
                },
                inputs: s.inputs.clone(),
                output: s.output.clone(),
                operator_ids: vec![],
            })
            .collect();
        result.edges = dag
            .edges
            .iter()
            .map(|e| ExecutionPlanEdge {
                id: format!("edge-{}", e.id),
                producer: format!("rel-{}", e.producer),
                consumer: format!("rel-{}", e.consumer),
                input_port: e.input_port,
                distribution: match e.kind {
                    BatchEdgeKind::Forward => "forward",
                    BatchEdgeKind::HashMember { .. } => "hash_member",
                    BatchEdgeKind::PartitionMember { .. } => "partition_member",
                }
                .into(),
                partition: match e.kind {
                    BatchEdgeKind::HashMember { partition }
                    | BatchEdgeKind::PartitionMember { partition } => Some(partition),
                    _ => None,
                },
                blocking: true,
                schema: dag
                    .stages
                    .iter()
                    .find(|s| s.id == e.producer)
                    .unwrap()
                    .output
                    .clone(),
            })
            .collect();
        result.validate()?;
        Ok(result)
    }
    pub fn pipeline(plan: &PhysicalPlan, config: &SessionConfig) -> Result<Self> {
        if plan.is_streaming_relational() || plan.is_streaming_changes() {
            let graph = if plan.is_streaming_changes() {
                ExecutionGraph::changing_inputs(plan)?
            } else {
                ExecutionGraph::streaming_inputs(plan)?
            };
            let mut result = Self::new("multi_source_stream", 1, config);
            for task in &graph.tasks {
                let source = graph.exchanges.iter().find(|e| e.producer == task.id);
                result.nodes.push(ExecutionPlanNode {
                    id: format!("task-{}", task.id),
                    label: if task.role == TaskRole::Source {
                        format!("Source {}", task.id)
                    } else {
                        "Compute".into()
                    },
                    detail: plan
                        .nodes
                        .iter()
                        .filter(|n| task.operator_ids.contains(&n.id))
                        .map(|n| format!("{}: {}", n.label, n.detail))
                        .collect::<Vec<_>>()
                        .join("; "),
                    partition: None,
                    inputs: if source.is_some() {
                        vec![]
                    } else {
                        graph.exchanges.iter().map(|e| e.schema.clone()).collect()
                    },
                    output: source.map_or_else(|| plan.output_schema.clone(), |s| s.schema.clone()),
                    operator_ids: task.operator_ids.clone(),
                });
            }
            result.edges = graph
                .exchanges
                .iter()
                .enumerate()
                .map(|(i, e)| ExecutionPlanEdge {
                    id: e.id.clone(),
                    producer: format!("task-{}", e.producer),
                    consumer: format!("task-{}", e.consumer),
                    input_port: i,
                    distribution: "forward".into(),
                    partition: None,
                    blocking: false,
                    schema: e.schema.clone(),
                })
                .collect();
            result.validate()?;
            return Ok(result);
        }
        let graph = ExecutionGraph::source_compute(plan)?;
        let mut result = Self::new("source_compute", 1, config);
        let schema = graph.exchanges[0].schema.clone();
        result.nodes = graph
            .tasks
            .iter()
            .map(|t| ExecutionPlanNode {
                id: format!("task-{}", t.id),
                label: if t.role == TaskRole::Source {
                    "Source"
                } else {
                    "Compute"
                }
                .into(),
                detail: plan
                    .nodes
                    .iter()
                    .filter(|n| t.operator_ids.contains(&n.id))
                    .map(|n| format!("{}: {}", n.label, n.detail))
                    .collect::<Vec<_>>()
                    .join("; "),
                partition: None,
                inputs: if t.role == TaskRole::Source {
                    vec![]
                } else {
                    vec![schema.clone()]
                },
                output: if t.role == TaskRole::Source {
                    schema.clone()
                } else {
                    plan.output_schema.clone()
                },
                operator_ids: t.operator_ids.clone(),
            })
            .collect();
        result.edges.push(ExecutionPlanEdge {
            id: graph.exchanges[0].id.clone(),
            producer: "task-0".into(),
            consumer: "task-1".into(),
            input_port: 0,
            distribution: "forward".into(),
            partition: None,
            blocking: false,
            schema,
        });
        result.validate()?;
        Ok(result)
    }
    pub fn validate(&self) -> Result<()> {
        if self.layout.is_empty()
            || !(1..=32).contains(&self.parallelism)
            || self.task_memory_bytes == 0
            || self.nodes.is_empty()
            || self.nodes.len() > 256
            || self.edges.len() > 4096
        {
            return Err(Error::validation("invalid execution explanation bounds"));
        }
        let mut nodes = BTreeMap::new();
        for n in &self.nodes {
            if n.id.is_empty()
                || n.label.is_empty()
                || nodes.insert(&n.id, n).is_some()
                || n.partition.is_some_and(|p| p >= 32)
            {
                return Err(Error::validation("invalid execution explanation node"));
            }
        }
        let mut edges = BTreeSet::new();
        let mut connections = BTreeSet::new();
        let mut ports = BTreeSet::new();
        let mut parents: BTreeMap<&String, BTreeSet<&String>> = BTreeMap::new();
        for e in &self.edges {
            let from = nodes
                .get(&e.producer)
                .ok_or_else(|| Error::validation("explanation producer missing"))?;
            let to = nodes
                .get(&e.consumer)
                .ok_or_else(|| Error::validation("explanation consumer missing"))?;
            if e.id.is_empty()
                || !edges.insert(&e.id)
                || !connections.insert((&e.producer, &e.consumer, e.input_port))
                || e.producer == e.consumer
                || to.inputs.get(e.input_port) != Some(&e.schema)
                || from.output != e.schema
                || !matches!(
                    e.distribution.as_str(),
                    "forward" | "hash_member" | "partition_member" | "hash_all" | "hash_stream"
                )
                || e.partition.is_some_and(|p| p >= 32)
                || match e.distribution.as_str() {
                    "hash_member" | "partition_member" | "hash_stream" => {
                        e.partition.is_none() || e.partition != to.partition
                    }
                    _ => e.partition.is_some(),
                }
                || (!e.blocking && !matches!(e.distribution.as_str(), "forward" | "hash_stream"))
            {
                return Err(Error::validation("invalid execution explanation edge"));
            }
            ports.insert((&e.consumer, e.input_port));
            parents.entry(&e.consumer).or_default().insert(&e.producer);
        }
        for n in &self.nodes {
            if (0..n.inputs.len()).any(|p| !ports.contains(&(&n.id, p))) {
                return Err(Error::validation("explanation input port uncovered"));
            }
        }
        let mut done = BTreeSet::new();
        loop {
            let ready = nodes
                .keys()
                .filter(|id| {
                    !done.contains(*id) && parents.get(*id).is_none_or(|p| p.is_subset(&done))
                })
                .copied()
                .collect::<Vec<_>>();
            if ready.is_empty() {
                break;
            }
            done.extend(ready);
        }
        if done.len() != nodes.len() {
            return Err(Error::validation("execution explanation contains a cycle"));
        }
        if self
            .nodes
            .iter()
            .filter(|n| !self.edges.iter().any(|e| e.producer == n.id))
            .count()
            != 1
        {
            return Err(Error::validation(
                "execution explanation needs one output boundary",
            ));
        }
        Ok(())
    }
}

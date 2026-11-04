//! A bounded relation tree compiled to schema-checked, blocking stage ports.
use crate::*;
use std::collections::BTreeMap;
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RelBatchLayout {
    #[default]
    Hash,
    Broadcast,
    HashDistinct,
    BroadcastDistinct,
}
impl RelBatchLayout {
    pub fn is_broadcast(self) -> bool {
        matches!(self, Self::Broadcast | Self::BroadcastDistinct)
    }
    pub fn parallel_distinct(self) -> bool {
        matches!(self, Self::HashDistinct | Self::BroadcastDistinct)
    }
    pub fn with_parallel_distinct(self) -> Self {
        if self.is_broadcast() {
            Self::BroadcastDistinct
        } else {
            Self::HashDistinct
        }
    }
}
#[derive(Clone, Debug, PartialEq)]
pub enum RelStageOp {
    DistinctExchange {
        routing: DistinctPartitioning,
    },
    PartitionDistinct {
        partition: u16,
    },
    UnionAll,
    Kernel {
        plan: Box<PhysicalPlan>,
        columns: Vec<usize>,
    },
    Join {
        kind: JoinKind,
        condition: Option<Expr>,
    },
    HashExchange {
        hash: HashPartitioning,
    },
    PartitionJoin {
        kind: JoinKind,
        condition: Option<Expr>,
        partition: u16,
    },
    Gather,
    RoundRobin {
        partitions: u16,
    },
    BroadcastBuild,
    BroadcastProbe {
        kind: JoinKind,
        condition: Option<Expr>,
        partition: u16,
    },
    BroadcastResolve {
        kind: JoinKind,
        left_width: usize,
    },
    Finalize {
        plan: Box<PhysicalPlan>,
    },
}
#[derive(Clone, Debug, PartialEq)]
pub struct RelStage {
    pub id: StageId,
    pub op: RelStageOp,
    pub sources: Vec<String>,
}
#[derive(Clone, Debug, PartialEq)]
pub struct RelBatchPlan {
    pub dag: BatchDag,
    pub stages: BTreeMap<StageId, RelStage>,
    pub final_id: StageId,
    pub shared: BTreeMap<u32, StageId>,
}
impl RelBatchPlan {
    pub fn build(plan: &PhysicalPlan) -> Result<Self> {
        Self::build_parallel(plan, 1)
    }
    pub fn build_parallel(plan: &PhysicalPlan, parallelism: usize) -> Result<Self> {
        Self::build_layout(plan, parallelism, RelBatchLayout::Hash)
    }
    pub fn build_layout(
        plan: &PhysicalPlan,
        parallelism: usize,
        layout: RelBatchLayout,
    ) -> Result<Self> {
        if !(1..=32).contains(&parallelism) {
            return Err(Error::validation("relational parallelism must be 1..32"));
        }
        if layout.parallel_distinct() && (parallelism < 2 || !plan.distinct) {
            return Err(Error::validation(
                "parallel DISTINCT requires a distinct root and 2..32 partitions",
            ));
        }
        let SourcePlan::Relational(input) = &plan.source else {
            return Err(Error::validation(
                "relational DAG requires a composite input",
            ));
        };
        input.validate()?;
        let root_schema_matches = if let Some(window) = &plan.window {
            window.validate()?;
            plan.input_schema.len() == input.schema.len() + 3
                && plan.input_schema.starts_with(&input.schema)
                && matches!(
                    input.schema.get(window.time_index).map(|f| &f.data_type),
                    Some(LogicalType::Timestamp {
                        precision: 0..=3,
                        local_timezone: false
                    })
                )
                && ["window_start", "window_end", "window_time"]
                    .iter()
                    .zip(&plan.input_schema[input.schema.len()..])
                    .all(|(name, f)| {
                        f.name == *name
                            && !f.nullable
                            && f.computed.is_none()
                            && f.data_type
                                == LogicalType::Timestamp {
                                    precision: 3,
                                    local_timezone: false,
                                }
                    })
        } else {
            plan.input_schema == input.schema
        };
        if plan.mode != ExecutionMode::Batch
            || plan.boundedness != Boundedness::Bounded
            || !root_schema_matches
        {
            return Err(Error::validation(
                "relational DAG requires bounded batch and matching root input",
            ));
        }
        let mut graph = Self {
            dag: BatchDag {
                stages: vec![],
                edges: vec![],
            },
            stages: BTreeMap::new(),
            final_id: 0,
            shared: BTreeMap::new(),
        };
        fn visit(
            node: &RelInput,
            path: &str,
            g: &mut RelBatchPlan,
            parallelism: usize,
            layout: RelBatchLayout,
        ) -> Result<StageId> {
            let (op, parents, sources) = match &node.kind {
                RelInputKind::Shared { binding, input } => {
                    if let Some(id) = g.shared.get(binding) {
                        return Ok(*id);
                    }
                    let id = visit(
                        input,
                        &format!("root/shared/{binding}"),
                        g,
                        parallelism,
                        layout,
                    )?;
                    g.shared.insert(*binding, id);
                    return Ok(id);
                }
                RelInputKind::Kernel { plan, columns, .. } => {
                    let (parents, sources) = if let SourcePlan::Relational(child) = &plan.source {
                        let id = visit(child, &format!("{path}/input"), g, parallelism, layout)?;
                        (vec![id], g.stages[&id].sources.clone())
                    } else {
                        (vec![], vec![format!("{path}/source")])
                    };
                    (
                        RelStageOp::Kernel {
                            plan: plan.clone(),
                            columns: columns.clone(),
                        },
                        parents,
                        sources,
                    )
                }
                RelInputKind::UnionAll { left, right } => {
                    let l = visit(left, &format!("{path}/union/left"), g, parallelism, layout)?;
                    let r = visit(
                        right,
                        &format!("{path}/union/right"),
                        g,
                        parallelism,
                        layout,
                    )?;
                    let sources = g.stages[&l]
                        .sources
                        .iter()
                        .chain(&g.stages[&r].sources)
                        .cloned()
                        .fold(Vec::new(), |mut out, path| {
                            if !out.contains(&path) {
                                out.push(path);
                            }
                            out
                        });
                    (RelStageOp::UnionAll, vec![l, r], sources)
                }
                RelInputKind::Join {
                    left,
                    right,
                    kind,
                    condition,
                } => {
                    let l = visit(left, &format!("{path}/left"), g, parallelism, layout)?;
                    let r = visit(right, &format!("{path}/right"), g, parallelism, layout)?;
                    let sources: Vec<String> = g.stages[&l]
                        .sources
                        .iter()
                        .chain(&g.stages[&r].sources)
                        .cloned()
                        .fold(Vec::new(), |mut out, path| {
                            if !out.contains(&path) {
                                out.push(path);
                            }
                            out
                        });
                    if layout.is_broadcast() {
                        let l = g.push(
                            RelStageOp::RoundRobin {
                                partitions: parallelism as u16,
                            },
                            vec![l],
                            g.stages[&l].sources.clone(),
                            left.schema.clone(),
                        )?;
                        let mut tagged = right.schema.clone();
                        let mut suffix = 0;
                        let name = loop {
                            let n = format!("$lume.broadcast.ordinal.{suffix}");
                            if !tagged.iter().any(|f| f.name == n) {
                                break n;
                            }
                            suffix += 1;
                        };
                        tagged.push(Field {
                            name,
                            data_type: LogicalType::Int64,
                            nullable: false,
                            computed: None,
                        });
                        let r = g.push(
                            RelStageOp::BroadcastBuild,
                            vec![r],
                            g.stages[&r].sources.clone(),
                            tagged,
                        )?;
                        let mut shards = vec![];
                        for partition in 0..parallelism as u16 {
                            let id = g.push(
                                RelStageOp::BroadcastProbe {
                                    kind: *kind,
                                    condition: condition.clone(),
                                    partition,
                                },
                                vec![l, r],
                                sources.clone(),
                                node.schema.clone(),
                            )?;
                            for edge in g
                                .dag
                                .edges
                                .iter_mut()
                                .filter(|e| e.consumer == id && e.input_port == 0)
                            {
                                edge.kind = BatchEdgeKind::PartitionMember { partition };
                            }
                            shards.push(id);
                        }
                        shards.push(r);
                        return g.push(
                            RelStageOp::BroadcastResolve {
                                kind: *kind,
                                left_width: left.schema.len(),
                            },
                            shards,
                            sources,
                            node.schema.clone(),
                        );
                    }
                    if parallelism > 1 {
                        let pairs = join_equi_keys(condition.as_ref(), &left.schema, &right.schema);
                        let mut keys = (vec![], vec![]);
                        // A redundant predicate must not create duplicate exchange
                        // columns. Remaining conjuncts are still evaluated by Join.
                        for (l, r) in pairs {
                            if !keys.0.contains(&l) && !keys.1.contains(&r) {
                                keys.0.push(l);
                                keys.1.push(r);
                            }
                        }
                        if !keys.0.is_empty() {
                            let hash = |keys| HashPartitioning {
                                version: 1,
                                partitions: parallelism as u16,
                                keys,
                            };
                            let lh = hash(keys.0);
                            let rh = hash(keys.1);
                            lh.validate(&left.schema)?;
                            rh.validate(&right.schema)?;
                            let l = g.push(
                                RelStageOp::HashExchange { hash: lh },
                                vec![l],
                                g.stages[&l].sources.clone(),
                                left.schema.clone(),
                            )?;
                            let r = g.push(
                                RelStageOp::HashExchange { hash: rh },
                                vec![r],
                                g.stages[&r].sources.clone(),
                                right.schema.clone(),
                            )?;
                            let mut shards = vec![];
                            for partition in 0..parallelism as u16 {
                                let id = g.push(
                                    RelStageOp::PartitionJoin {
                                        kind: *kind,
                                        condition: condition.clone(),
                                        partition,
                                    },
                                    vec![l, r],
                                    sources.clone(),
                                    node.schema.clone(),
                                )?;
                                for edge in g.dag.edges.iter_mut().filter(|e| e.consumer == id) {
                                    edge.kind = BatchEdgeKind::HashMember { partition };
                                }
                                shards.push(id);
                            }
                            return g.push(
                                RelStageOp::Gather,
                                shards,
                                sources,
                                node.schema.clone(),
                            );
                        }
                    }
                    (
                        RelStageOp::Join {
                            kind: *kind,
                            condition: condition.clone(),
                        },
                        vec![l, r],
                        sources,
                    )
                }
            };
            g.push(op, parents, sources, node.schema.clone())
        }
        let mut input = visit(input, "root", &mut graph, parallelism, layout)?;
        let sources = graph.stages[&input].sources.clone();
        let mut final_plan = plan.clone();
        if layout.parallel_distinct() {
            let mut project = plan.clone();
            project.distinct = false;
            project.order_by.clear();
            project.limit = None;
            project.sink = None;
            let identity = !project.aggregate
                && project.window.is_none()
                && project.filter.is_none()
                && project.having.is_none()
                && project.group_by.is_empty()
                && project.input_schema == project.output_schema
                && project
                    .projection
                    .iter()
                    .enumerate()
                    .all(|(i, p)| p.expr == Expr::InputRef(i));
            if !identity {
                input = graph.push(
                    RelStageOp::Kernel {
                        plan: Box::new(project),
                        columns: (0..plan.output_schema.len()).collect(),
                    },
                    vec![input],
                    sources.clone(),
                    plan.output_schema.clone(),
                )?;
            }
            input = graph.push(
                RelStageOp::DistinctExchange {
                    routing: DistinctPartitioning {
                        version: 1,
                        partitions: parallelism as u16,
                    },
                },
                vec![input],
                sources.clone(),
                plan.output_schema.clone(),
            )?;
            let mut shards = vec![];
            for partition in 0..parallelism as u16 {
                let id = graph.push(
                    RelStageOp::PartitionDistinct { partition },
                    vec![input],
                    sources.clone(),
                    plan.output_schema.clone(),
                )?;
                graph
                    .dag
                    .edges
                    .iter_mut()
                    .filter(|e| e.consumer == id)
                    .for_each(|e| e.kind = BatchEdgeKind::HashMember { partition });
                shards.push(id);
            }
            input = graph.push(
                RelStageOp::Gather,
                shards,
                sources.clone(),
                plan.output_schema.clone(),
            )?;
            final_plan = Self::output_kernel(&plan.output_schema);
            final_plan.order_by = plan.order_by.clone();
            final_plan.limit = plan.limit;
            final_plan.sink = plan.sink.clone();
        }
        graph.final_id = graph.push(
            RelStageOp::Finalize {
                plan: Box::new(final_plan),
            },
            vec![input],
            sources,
            plan.output_schema.clone(),
        )?;
        graph.dag.validate()?;
        Ok(graph)
    }
    /// A kernel over already projected rows; the caller retains the original
    /// logical plan as checkpoint identity rather than persisting this input.
    pub fn output_kernel(schema: &Schema) -> PhysicalPlan {
        PhysicalPlan {
            mode: ExecutionMode::Batch,
            source: SourcePlan::Values {
                schema: schema.clone(),
                rows: vec![],
            },
            input_schema: schema.clone(),
            window: None,
            projection: schema
                .iter()
                .enumerate()
                .map(|(i, f)| NamedExpr {
                    expr: Expr::InputRef(i),
                    alias: Some(f.name.clone()),
                })
                .collect(),
            filter: None,
            group_by: vec![],
            having: None,
            order_by: vec![],
            limit: None,
            distinct: false,
            output_schema: schema.clone(),
            sink: None,
            nodes: vec![],
            boundedness: Boundedness::Bounded,
            changelog: ChangelogMode::Append,
            aggregate: false,
        }
    }
    fn push(
        &mut self,
        op: RelStageOp,
        parents: Vec<StageId>,
        sources: Vec<String>,
        output: Schema,
    ) -> Result<StageId> {
        let id = StageId::try_from(self.dag.stages.len())
            .map_err(|_| Error::validation("too many relation stages"))?;
        if id >= 256 {
            return Err(Error::validation("too many relation stages"));
        }
        let kind = if matches!(op, RelStageOp::Finalize { .. }) {
            BatchStageKind::Finalize
        } else if parents.is_empty() {
            BatchStageKind::Source
        } else {
            BatchStageKind::Compute {
                partition: match &op {
                    RelStageOp::PartitionJoin { partition, .. }
                    | RelStageOp::BroadcastProbe { partition, .. }
                    | RelStageOp::PartitionDistinct { partition } => Some(*partition),
                    _ => None,
                },
            }
        };
        let inputs = parents
            .iter()
            .map(|p| self.dag.stages[usize::from(*p)].output.clone())
            .collect();
        for (port, parent) in parents.into_iter().enumerate() {
            self.dag.edges.push(BatchEdge {
                id: self.dag.edges.len() as u16,
                producer: parent,
                consumer: id,
                input_port: port,
                kind: BatchEdgeKind::Forward,
            });
        }
        self.dag.stages.push(BatchStage {
            id,
            kind,
            inputs,
            output,
        });
        self.stages.insert(id, RelStage { id, op, sources });
        Ok(id)
    }
    pub fn parents(&self, id: StageId) -> Result<Vec<StageId>> {
        if !self.stages.contains_key(&id) {
            return Err(Error::validation("unknown relational stage"));
        }
        let mut edges = self
            .dag
            .edges
            .iter()
            .filter(|e| e.consumer == id)
            .collect::<Vec<_>>();
        edges.sort_by_key(|e| e.input_port);
        Ok(edges.into_iter().map(|e| e.producer).collect())
    }
    pub fn label(&self, id: StageId) -> &'static str {
        if self.shared.values().any(|p| *p == id) {
            return "Shared CTE";
        }
        match &self.stages[&id].op {
            RelStageOp::DistinctExchange { .. } => "Distinct Exchange",
            RelStageOp::PartitionDistinct { .. } => "Partition Distinct",
            RelStageOp::Kernel { plan, .. }
                if !matches!(plan.source, SourcePlan::Relational(_)) =>
            {
                "Input"
            }
            RelStageOp::Kernel { .. } => "Kernel",
            RelStageOp::Join { .. } => "Join",
            RelStageOp::PartitionJoin { .. } => "Partition Join",
            RelStageOp::HashExchange { .. } => "Hash Exchange",
            RelStageOp::Gather => "Gather",
            RelStageOp::UnionAll => "Union All",
            RelStageOp::RoundRobin { .. } => "Round Robin",
            RelStageOp::BroadcastBuild => "Broadcast Build",
            RelStageOp::BroadcastProbe { .. } => "Broadcast Probe",
            RelStageOp::BroadcastResolve { .. } => "Broadcast Resolve",
            RelStageOp::Finalize { .. } => "Finalize",
        }
    }
}

/// Direct equalities in conjunctions are routing proofs only when both input
/// types match. Cast/mixed-type/non-equi predicates remain in the full residual.
pub fn join_equi_keys(
    condition: Option<&Expr>,
    left: &Schema,
    right: &Schema,
) -> Vec<(usize, usize)> {
    fn visit(expr: &Expr, left: &Schema, right: &Schema, out: &mut Vec<(usize, usize)>) {
        match expr {
            Expr::Binary {
                left: a,
                op: BinaryOp::And,
                right: b,
            } => {
                visit(a, left, right, out);
                visit(b, left, right, out);
            }
            Expr::Binary {
                left: a,
                op: BinaryOp::Eq,
                right: b,
            } => {
                if let (Expr::InputRef(a), Expr::InputRef(b)) = (a.as_ref(), b.as_ref()) {
                    let (l, r) = if *a < left.len() && *b >= left.len() {
                        (*a, *b - left.len())
                    } else if *b < left.len() && *a >= left.len() {
                        (*b, *a - left.len())
                    } else {
                        return;
                    };
                    if left
                        .get(l)
                        .zip(right.get(r))
                        .is_some_and(|(a, b)| a.data_type == b.data_type)
                        && !out.contains(&(l, r))
                    {
                        out.push((l, r));
                    }
                }
            }
            _ => {}
        }
    }
    let mut out = vec![];
    if let Some(c) = condition {
        visit(c, left, right, &mut out);
    }
    out
}

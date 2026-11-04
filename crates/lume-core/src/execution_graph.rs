//! Framework-free task topology. Transport adapters deploy this graph; they do
//! not own SQL operator membership, exchange schema or distribution semantics.
use crate::*;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskRole {
    Whole,
    Source,
    Compute,
}
impl TaskRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Whole => "whole",
            Self::Source => "source",
            Self::Compute => "compute",
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Distribution {
    Forward,
}
#[derive(Clone, Debug)]
pub struct TaskSpec {
    pub id: usize,
    pub role: TaskRole,
    pub operator_ids: Vec<usize>,
}
#[derive(Clone, Debug)]
pub struct ExchangeSpec {
    pub id: String,
    pub producer: usize,
    pub consumer: usize,
    pub schema: Schema,
    pub distribution: Distribution,
    pub boundedness: Boundedness,
}
#[derive(Clone, Debug)]
pub struct ExecutionGraph {
    pub tasks: Vec<TaskSpec>,
    pub exchanges: Vec<ExchangeSpec>,
}
impl ExecutionGraph {
    /// Split raw logical Source schemas from all stateless branch kernels and
    /// the root computation. No placement or network side effect occurs here.
    pub fn streaming_inputs(plan: &PhysicalPlan) -> Result<Self> {
        if !plan.is_streaming_relational() || plan.is_streaming_changes() {
            return Err(Error::unsupported(
                "multi-Source graph requires a streaming relational plan",
            ));
        }
        let SourcePlan::Relational(input) = &plan.source else {
            unreachable!()
        };
        let leaves = input
            .stream_leaves()?
            .into_iter()
            .map(|leaf| (leaf.kernel.source.schema(), leaf.kernel.boundedness))
            .collect();
        Self::raw_inputs(plan, leaves)
    }
    /// Raw Source tasks for a changing relation; all stateful branch operators
    /// remain on the single Compute task until state partitioning is added.
    pub fn changing_inputs(plan: &PhysicalPlan) -> Result<Self> {
        if !plan.is_streaming_changes() {
            return Err(Error::validation(
                "changing-input graph requires Plan9 semantics",
            ));
        }
        let mut kernel = plan.clone();
        kernel.sink = None;
        let graph = ChangeGraph::compile(&kernel, ChangelogMode::Append)?;
        Self::raw_inputs(
            plan,
            graph
                .ports
                .iter()
                .map(|p| (p.source.schema(), p.boundedness))
                .collect(),
        )
    }
    fn raw_inputs(plan: &PhysicalPlan, leaves: Vec<(Schema, Boundedness)>) -> Result<Self> {
        let SourcePlan::Relational(input) = &plan.source else {
            return Err(Error::validation("raw input topology requires a relation"));
        };
        let roots = plan
            .nodes
            .iter()
            .filter(|n| n.inputs.is_empty())
            .collect::<Vec<_>>();
        let ids = plan
            .nodes
            .iter()
            .map(|n| n.id)
            .collect::<std::collections::BTreeSet<_>>();
        if plan.nodes.len() > 4096
            || roots.len() != leaves.len()
            || ids.len() != plan.nodes.len()
            || plan.nodes.iter().any(|n| {
                n.inputs.len() > MAX_STREAM_SOURCES || n.inputs.iter().any(|id| !ids.contains(id))
            })
            || if let Some(w) = &plan.window {
                w.validate().is_err()
                    || !plan.source.rowtime_columns()?.contains(&w.time_index)
                    || plan.input_schema.len() != input.schema.len() + 3
                    || !plan.input_schema.starts_with(&input.schema)
            } else {
                plan.input_schema != input.schema
            }
            || plan.boundedness != input.boundedness()?
        {
            return Err(Error::validation(
                "multi-Source graph does not match the query topology",
            ));
        }
        let mut ready = roots.iter().map(|n| n.id).collect::<Vec<_>>();
        let mut remaining = plan
            .nodes
            .iter()
            .map(|n| (n.id, n.inputs.len()))
            .collect::<BTreeMap<_, _>>();
        let mut successors: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
        for node in &plan.nodes {
            for parent in &node.inputs {
                successors.entry(*parent).or_default().push(node.id);
            }
        }
        let mut visited = 0;
        while let Some(id) = ready.pop() {
            visited += 1;
            for child in successors.get(&id).into_iter().flatten() {
                let degree = remaining.get_mut(child).unwrap();
                *degree -= 1;
                if *degree == 0 {
                    ready.push(*child);
                }
            }
        }
        if visited != plan.nodes.len() {
            return Err(Error::validation(
                "multi-Source operator graph contains a cycle",
            ));
        }
        let compute = leaves.len();
        let mut tasks = vec![];
        let mut exchanges = vec![];
        let mut source_members = std::collections::BTreeSet::new();
        for (index, (leaf, root)) in leaves.iter().zip(roots).enumerate() {
            let mut operator_ids = vec![root.id];
            let mut last = root.id;
            for node in &plan.nodes {
                if node.label == "ComputedColumns" && node.inputs == [last] {
                    operator_ids.push(node.id);
                    last = node.id;
                }
            }
            source_members.extend(operator_ids.iter().copied());
            tasks.push(TaskSpec {
                id: index,
                role: TaskRole::Source,
                operator_ids,
            });
            exchanges.push(ExchangeSpec {
                id: format!("stream-input-{index}"),
                producer: index,
                consumer: compute,
                schema: leaf.0.clone(),
                distribution: Distribution::Forward,
                boundedness: leaf.1,
            });
        }
        tasks.push(TaskSpec {
            id: compute,
            role: TaskRole::Compute,
            operator_ids: plan
                .nodes
                .iter()
                .filter(|n| !source_members.contains(&n.id))
                .map(|n| n.id)
                .collect(),
        });
        Ok(Self { tasks, exchanges })
    }
    pub fn source_operator_ids(plan: &PhysicalPlan) -> Vec<usize> {
        if matches!(plan.source, SourcePlan::Relational(_)) {
            return vec![];
        }
        plan.nodes
            .iter()
            .take(1)
            .chain(
                plan.nodes
                    .iter()
                    .skip(1)
                    .take_while(|n| n.label == "ComputedColumns"),
            )
            .map(|n| n.id)
            .collect()
    }
    /// The present physical IR has exactly one append-only Source. Keep its
    /// reader separate and preserve all existing compute operator ordering.
    pub fn source_compute(plan: &PhysicalPlan) -> Result<Self> {
        if matches!(plan.source, SourcePlan::Relational(_)) {
            return Err(Error::unsupported(
                "single Source/Compute graph cannot represent relational input",
            ));
        }
        let schema = plan.source.schema();
        let source_ids = Self::source_operator_ids(plan);
        Ok(Self {
            tasks: vec![
                TaskSpec {
                    id: 0,
                    role: TaskRole::Source,
                    operator_ids: source_ids.clone(),
                },
                TaskSpec {
                    id: 1,
                    role: TaskRole::Compute,
                    operator_ids: plan
                        .nodes
                        .iter()
                        .filter(|n| !source_ids.contains(&n.id))
                        .map(|n| n.id)
                        .collect(),
                },
            ],
            exchanges: vec![ExchangeSpec {
                id: "source-compute-0".into(),
                producer: 0,
                consumer: 1,
                schema,
                distribution: Distribution::Forward,
                boundedness: plan.boundedness,
            }],
        })
    }
}

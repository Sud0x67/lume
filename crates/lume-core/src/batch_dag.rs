//! Bounded stage dependency rules. No placement, persistence or I/O belongs here.
use crate::*;
use std::collections::{BTreeMap, BTreeSet};
pub type StageId = u16;
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BatchStageKind {
    Source,
    Compute { partition: Option<u16> },
    Finalize,
}
#[derive(Clone, Debug, PartialEq)]
pub struct BatchStage {
    pub id: StageId,
    pub kind: BatchStageKind,
    pub inputs: Vec<Schema>,
    pub output: Schema,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BatchEdgeKind {
    Forward,
    HashMember { partition: u16 },
    PartitionMember { partition: u16 },
}
#[derive(Clone, Debug, PartialEq)]
pub struct BatchEdge {
    pub id: u16,
    pub producer: StageId,
    pub consumer: StageId,
    pub input_port: usize,
    pub kind: BatchEdgeKind,
}
#[derive(Clone, Debug, PartialEq)]
pub struct BatchDag {
    pub stages: Vec<BatchStage>,
    pub edges: Vec<BatchEdge>,
}
impl BatchDag {
    pub fn partitioned(plan: &PhysicalPlan, hash: &HashPartitioning) -> Result<Self> {
        let split = PartitionComputePlan::build(plan, hash)?;
        let source = plan.source.schema();
        let mut stages = vec![BatchStage {
            id: 0,
            kind: BatchStageKind::Source,
            inputs: vec![],
            output: source.clone(),
        }];
        let mut edges = vec![];
        for partition in 0..hash.partitions {
            stages.push(BatchStage {
                id: partition + 1,
                kind: BatchStageKind::Compute {
                    partition: Some(partition),
                },
                inputs: vec![source.clone()],
                output: split.local.output_schema.clone(),
            });
            edges.push(BatchEdge {
                id: partition,
                producer: 0,
                consumer: partition + 1,
                input_port: 0,
                kind: BatchEdgeKind::HashMember { partition },
            });
            edges.push(BatchEdge {
                id: hash.partitions + partition,
                producer: partition + 1,
                consumer: hash.partitions + 1,
                input_port: 0,
                kind: BatchEdgeKind::Forward,
            });
        }
        stages.push(BatchStage {
            id: hash.partitions + 1,
            kind: BatchStageKind::Finalize,
            inputs: vec![split.local.output_schema],
            output: plan.output_schema.clone(),
        });
        let dag = Self { stages, edges };
        dag.validate()?;
        Ok(dag)
    }
    /// A graph has one final publication boundary. All input ports are covered,
    /// all edges are schema-compatible, every stage reaches that boundary.
    pub fn validate(&self) -> Result<Vec<StageId>> {
        if self.stages.is_empty() || self.stages.len() > 256 || self.edges.len() > 4096 {
            return Err(Error::validation("batch DAG size exceeds limits"));
        }
        let mut stages = BTreeMap::new();
        for stage in &self.stages {
            if stages.insert(stage.id, stage).is_some() {
                return Err(Error::validation("duplicate batch stage identity"));
            }
        }
        let finals = self
            .stages
            .iter()
            .filter(|s| s.kind == BatchStageKind::Finalize)
            .collect::<Vec<_>>();
        if finals.len() != 1 {
            return Err(Error::validation("batch DAG needs exactly one Finalize"));
        }
        let final_id = finals[0].id;
        let mut ids = BTreeSet::new();
        let mut ports = BTreeSet::new();
        let mut parents: BTreeMap<StageId, BTreeSet<StageId>> = BTreeMap::new();
        let mut children: BTreeMap<StageId, BTreeSet<StageId>> = BTreeMap::new();
        let mut connections = BTreeSet::new();
        for edge in &self.edges {
            let from = stages
                .get(&edge.producer)
                .ok_or_else(|| Error::validation("batch edge producer is missing"))?;
            let to = stages
                .get(&edge.consumer)
                .ok_or_else(|| Error::validation("batch edge consumer is missing"))?;
            if !ids.insert(edge.id)
                || !connections.insert((edge.producer, edge.consumer, edge.input_port))
                || edge.producer == edge.consumer
                || edge.producer == final_id
            {
                return Err(Error::validation("invalid or duplicate batch edge"));
            }
            if to.inputs.get(edge.input_port) != Some(&from.output) {
                return Err(Error::validation(
                    "batch edge input port or schema mismatch",
                ));
            }
            match (&edge.kind, &to.kind) {
                (
                    BatchEdgeKind::HashMember { partition }
                    | BatchEdgeKind::PartitionMember { partition },
                    BatchStageKind::Compute {
                        partition: Some(expected),
                    },
                ) if partition == expected => {}
                (BatchEdgeKind::HashMember { .. } | BatchEdgeKind::PartitionMember { .. }, _) => {
                    return Err(Error::validation(
                        "hash member does not match consumer partition",
                    ));
                }
                _ => {}
            }
            ports.insert((edge.consumer, edge.input_port));
            parents
                .entry(edge.consumer)
                .or_default()
                .insert(edge.producer);
            children
                .entry(edge.producer)
                .or_default()
                .insert(edge.consumer);
        }
        for stage in &self.stages {
            if (stage.kind == BatchStageKind::Source) != stage.inputs.is_empty() {
                return Err(Error::validation("batch Source/input port role mismatch"));
            }
            for port in 0..stage.inputs.len() {
                if !ports.contains(&(stage.id, port)) {
                    return Err(Error::validation("batch input port has no producer"));
                }
            }
        }
        let mut order = vec![];
        let mut remaining = parents;
        let mut ready = stages
            .keys()
            .filter(|id| remaining.get(id).is_none_or(BTreeSet::is_empty))
            .copied()
            .collect::<BTreeSet<_>>();
        while let Some(id) = ready.pop_first() {
            order.push(id);
            if let Some(next) = children.get(&id) {
                for child in next {
                    let p = remaining.get_mut(child).unwrap();
                    p.remove(&id);
                    if p.is_empty() {
                        ready.insert(*child);
                    }
                }
            }
        }
        if order.len() != stages.len() {
            return Err(Error::validation("batch DAG contains a cycle"));
        }
        let mut reaches = BTreeSet::from([final_id]);
        for id in order.iter().rev() {
            if children
                .get(id)
                .is_some_and(|next| next.iter().any(|n| reaches.contains(n)))
            {
                reaches.insert(*id);
            }
        }
        if reaches.len() != stages.len() {
            return Err(Error::validation("batch stage cannot reach Finalize"));
        }
        Ok(order)
    }
    /// Completed facts must form a dependency-closed cut; a final task cannot
    /// become runnable merely because a count of arbitrary tasks was observed.
    pub fn ready(&self, completed: &BTreeSet<StageId>) -> Result<Vec<&BatchStage>> {
        let order = self.validate()?;
        let by_id = self
            .stages
            .iter()
            .map(|s| (s.id, s))
            .collect::<BTreeMap<_, _>>();
        if completed.iter().any(|id| !by_id.contains_key(id))
            || self
                .edges
                .iter()
                .any(|e| completed.contains(&e.consumer) && !completed.contains(&e.producer))
        {
            return Err(Error::validation(
                "completed batch cut violates dependencies",
            ));
        }
        Ok(order
            .into_iter()
            .filter(|id| {
                !completed.contains(id)
                    && self
                        .edges
                        .iter()
                        .filter(|e| e.consumer == *id)
                        .all(|e| completed.contains(&e.producer))
            })
            .map(|id| by_id[&id])
            .collect())
    }
}
/// Prefer direct grouping keys so complete groups can be computed locally.
/// Remaining bounded queries distribute on their first Source column; their
/// global operators are retained by PartitionComputePlan.
pub fn automatic_batch_hash(plan: &PhysicalPlan, partitions: u16) -> Result<HashPartitioning> {
    let schema = plan.source.schema();
    if schema.is_empty() {
        return Err(Error::unsupported(
            "parallel batch query has no partitionable input columns",
        ));
    }
    let mut keys = plan
        .group_by
        .iter()
        .filter_map(|e| match e {
            Expr::InputRef(i) if *i < schema.len() => Some(*i),
            _ => None,
        })
        .collect::<Vec<_>>();
    keys.sort_unstable();
    keys.dedup();
    if keys.is_empty() && !schema.is_empty() {
        keys.push(0);
    }
    let hash = HashPartitioning {
        version: 1,
        partitions,
        keys,
    };
    PartitionComputePlan::build(plan, &hash)?;
    Ok(hash)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn schema(name: &str, data_type: LogicalType) -> Schema {
        vec![Field {
            name: name.into(),
            data_type,
            nullable: false,
            computed: None,
        }]
    }
    fn graph() -> BatchDag {
        let a = schema("a", LogicalType::Int64);
        let b = schema("b", LogicalType::Utf8);
        let joined = schema("ok", LogicalType::Boolean);
        BatchDag {
            stages: vec![
                BatchStage {
                    id: 99,
                    kind: BatchStageKind::Finalize,
                    inputs: vec![a.clone()],
                    output: a.clone(),
                },
                BatchStage {
                    id: 30,
                    kind: BatchStageKind::Compute { partition: None },
                    inputs: vec![a.clone(), b.clone()],
                    output: joined.clone(),
                },
                BatchStage {
                    id: 20,
                    kind: BatchStageKind::Source,
                    inputs: vec![],
                    output: b,
                },
                BatchStage {
                    id: 40,
                    kind: BatchStageKind::Compute { partition: None },
                    inputs: vec![joined],
                    output: a.clone(),
                },
                BatchStage {
                    id: 10,
                    kind: BatchStageKind::Source,
                    inputs: vec![],
                    output: a,
                },
            ],
            edges: vec![
                BatchEdge {
                    id: 0,
                    producer: 10,
                    consumer: 30,
                    input_port: 0,
                    kind: BatchEdgeKind::Forward,
                },
                BatchEdge {
                    id: 1,
                    producer: 20,
                    consumer: 30,
                    input_port: 1,
                    kind: BatchEdgeKind::Forward,
                },
                BatchEdge {
                    id: 2,
                    producer: 30,
                    consumer: 40,
                    input_port: 0,
                    kind: BatchEdgeKind::Forward,
                },
                BatchEdge {
                    id: 3,
                    producer: 40,
                    consumer: 99,
                    input_port: 0,
                    kind: BatchEdgeKind::Forward,
                },
            ],
        }
    }
    fn ready(g: &BatchDag, done: &[StageId]) -> Vec<StageId> {
        g.ready(&done.iter().copied().collect())
            .unwrap()
            .iter()
            .map(|s| s.id)
            .collect()
    }
    #[test]
    fn arbitrary_stage_ids_and_two_input_dependencies_define_runnable_cuts() {
        let g = graph();
        assert_eq!(g.validate().unwrap(), vec![10, 20, 30, 40, 99]);
        assert_eq!(ready(&g, &[]), vec![10, 20]);
        assert_eq!(ready(&g, &[10]), vec![20]);
        assert_eq!(ready(&g, &[10, 20]), vec![30]);
        assert_eq!(ready(&g, &[10, 20, 30]), vec![40]);
        assert_eq!(ready(&g, &[10, 20, 30, 40]), vec![99]);
        assert!(ready(&g, &[10, 20, 30, 40, 99]).is_empty());
        assert!(g.ready(&BTreeSet::from([30])).is_err());
        assert!(g.ready(&BTreeSet::from([999])).is_err());
    }
    #[test]
    fn cycles_orphans_and_multiple_finalizers_are_rejected() {
        let mut cycle = graph();
        let schema = cycle
            .stages
            .iter()
            .find(|s| s.id == 40)
            .unwrap()
            .output
            .clone();
        cycle
            .stages
            .iter_mut()
            .find(|s| s.id == 30)
            .unwrap()
            .inputs
            .push(schema);
        cycle.edges.push(BatchEdge {
            id: 4,
            producer: 40,
            consumer: 30,
            input_port: 2,
            kind: BatchEdgeKind::Forward,
        });
        assert!(cycle.validate().unwrap_err().message.contains("cycle"));
        let mut orphan = graph();
        orphan.stages.push(BatchStage {
            id: 100,
            kind: BatchStageKind::Source,
            inputs: vec![],
            output: vec![],
        });
        assert!(
            orphan
                .validate()
                .unwrap_err()
                .message
                .contains("reach Finalize")
        );
        let mut finals = graph();
        let mut second = finals.stages[0].clone();
        second.id = 100;
        finals.stages.push(second);
        assert!(finals.validate().is_err());
    }
    #[test]
    fn invalid_ports_schemas_and_duplicate_dependencies_cannot_be_scheduled() {
        let mut wrong = graph();
        wrong.edges[1].input_port = 0;
        assert!(wrong.validate().is_err());
        let mut missing = graph();
        missing.edges.remove(1);
        assert!(
            missing
                .validate()
                .unwrap_err()
                .message
                .contains("no producer")
        );
        let mut duplicate = graph();
        let mut edge = duplicate.edges[0].clone();
        edge.id = 100;
        duplicate.edges.push(edge);
        assert!(duplicate.validate().is_err());
        let mut identity = graph();
        identity.stages[1].id = 99;
        assert!(identity.validate().is_err());
        let mut absent = graph();
        absent.edges[0].producer = 100;
        assert!(absent.validate().is_err());
    }
}

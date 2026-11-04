//! Independent local change-task graph descriptor. Domain types are never
//! serialized directly; old Plan/Worker/CPF envelopes remain unchanged.
use crate::{change_graph::ChangeGraphRuntime, wire::v1};
use lume_core::*;
use serde::{Deserialize, Serialize};
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Graph {
    pub version: u32,
    pub root: usize,
    pub nodes: Vec<Node>,
    pub ports: Vec<Port>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Node {
    pub schema: v1::Schema,
    pub op: Op,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Op {
    Source {
        port: usize,
    },
    Map {
        input: usize,
        projection: Vec<v1::NamedExpr>,
        filter: Option<v1::Expr>,
        columns: Vec<usize>,
    },
    Union {
        left: usize,
        right: usize,
    },
    Join {
        left: usize,
        right: usize,
        kind: Kind,
        condition: Option<v1::Expr>,
    },
    Aggregate {
        input: usize,
        kernel: Box<v1::PhysicalPlan>,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Inner,
    Left,
    Right,
    Full,
    Cross,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Port {
    pub node: usize,
    pub path: String,
    pub source: v1::SourcePlan,
    pub initial_group: usize,
    pub bounded: bool,
}
impl Graph {
    pub fn encode(graph: &ChangeGraph) -> Result<Self> {
        graph.validate()?;
        ChangeGraphRuntime::validate_types(graph)?;
        for port in &graph.ports {
            if let SourcePlan::Table(table) = &port.source
                && !matches!(
                    table.options.get("connector").map(String::as_str),
                    Some("filesystem" | "datagen")
                )
            {
                return Err(Error::unsupported(
                    "local change-task Source currently supports filesystem/datagen; Kafka task binding remains pending",
                ));
            }
        }

        let nodes = graph
            .nodes
            .iter()
            .map(|n| {
                Ok(Node {
                    schema: n.schema.iter().map(Into::into).collect(),
                    op: match &n.op {
                        ChangeOp::Source { port } => Op::Source { port: *port },
                        ChangeOp::Map {
                            input,
                            transform: t,
                        } => Op::Map {
                            input: *input,
                            projection: t.projection.iter().map(Into::into).collect(),
                            filter: t.filter.as_ref().map(Into::into),
                            columns: t.columns.clone(),
                        },
                        ChangeOp::Union { left, right } => Op::Union {
                            left: *left,
                            right: *right,
                        },
                        ChangeOp::Join {
                            left,
                            right,
                            kind,
                            condition,
                        } => Op::Join {
                            left: *left,
                            right: *right,
                            kind: match kind {
                                JoinKind::Inner => Kind::Inner,
                                JoinKind::Left => Kind::Left,
                                JoinKind::Right => Kind::Right,
                                JoinKind::Full => Kind::Full,
                                JoinKind::Cross => Kind::Cross,
                            },
                            condition: condition.as_ref().map(Into::into),
                        },
                        ChangeOp::Aggregate { input, kernel } => Op::Aggregate {
                            input: *input,
                            kernel: Box::new(kernel.as_ref().try_into()?),
                        },
                    },
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let ports = graph
            .ports
            .iter()
            .map(|p| {
                if p.mode != ChangelogMode::Append {
                    return Err(Error::unsupported(
                        "local change task readers currently deliver append rows",
                    ));
                }
                Ok(Port {
                    node: p.node,
                    path: p.path.clone(),
                    source: (&p.source).try_into()?,
                    initial_group: p.initial_group,
                    bounded: p.boundedness == Boundedness::Bounded,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            version: 1,
            root: graph.root,
            nodes,
            ports,
        })
    }
    pub fn decode(self) -> Result<ChangeGraph> {
        if self.version != 1 {
            return Err(Error::unsupported(
                "unknown local change-task graph version",
            ));
        }
        let nodes = self
            .nodes
            .into_iter()
            .map(|n| {
                let schema: Schema = n.schema.into_iter().map(Into::into).collect();
                let op = match n.op {
                    Op::Source { port } => ChangeOp::Source { port },
                    Op::Map {
                        input,
                        projection,
                        filter,
                        columns,
                    } => ChangeOp::Map {
                        input,
                        transform: StreamTransform {
                            projection: projection.into_iter().map(Into::into).collect(),
                            filter: filter.map(Into::into),
                            columns,
                            schema: schema.clone(),
                        },
                    },
                    Op::Union { left, right } => ChangeOp::Union { left, right },
                    Op::Join {
                        left,
                        right,
                        kind,
                        condition,
                    } => ChangeOp::Join {
                        left,
                        right,
                        kind: match kind {
                            Kind::Inner => JoinKind::Inner,
                            Kind::Left => JoinKind::Left,
                            Kind::Right => JoinKind::Right,
                            Kind::Full => JoinKind::Full,
                            Kind::Cross => JoinKind::Cross,
                        },
                        condition: condition.map(Into::into),
                    },
                    Op::Aggregate { input, kernel } => ChangeOp::Aggregate {
                        input,
                        kernel: Box::new((*kernel).into()),
                    },
                };
                ChangeNode { schema, op }
            })
            .collect();
        let ports = self
            .ports
            .into_iter()
            .map(|p| ChangePort {
                node: p.node,
                path: p.path,
                source: p.source.into(),
                initial_group: p.initial_group,
                mode: ChangelogMode::Append,
                boundedness: if p.bounded {
                    Boundedness::Bounded
                } else {
                    Boundedness::Unbounded
                },
            })
            .collect();
        let g = ChangeGraph {
            nodes,
            ports,
            root: self.root,
        };
        g.validate()?;
        ChangeGraphRuntime::validate_types(&g)?;
        // Reuse admission checks without serializing domain data directly.
        for port in &g.ports {
            if let SourcePlan::Table(table) = &port.source
                && !matches!(
                    table.options.get("connector").map(String::as_str),
                    Some("filesystem" | "datagen")
                )
            {
                return Err(Error::unsupported(
                    "local change-task Source connector is not admitted",
                ));
            }
        }
        Ok(g)
    }
}

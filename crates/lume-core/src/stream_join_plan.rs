//! Incremental relation graph. Source transport stays raw; operators and state
//! belong to the single Compute, with stable postorder node and reader IDs.
use crate::*;

#[derive(Clone, Debug)]
pub enum JoinFlowOp {
    Source {
        leaf: usize,
    },
    Map {
        input: usize,
        transform: StreamTransform,
    },
    Union {
        left: usize,
        right: usize,
    },
    Join {
        left: usize,
        right: usize,
        condition: Option<Expr>,
        keys: Vec<(usize, usize)>,
    },
}
#[derive(Clone, Debug)]
pub struct JoinFlowNode {
    pub schema: Schema,
    pub op: JoinFlowOp,
}
#[derive(Clone, Debug)]
pub struct JoinFlow {
    pub nodes: Vec<JoinFlowNode>,
    pub leaves: Vec<usize>,
    pub root: usize,
}
impl RelInput {
    pub fn contains_join(&self) -> bool {
        match &self.kind {
            RelInputKind::Join { .. } => true,
            RelInputKind::Kernel { plan, .. } => {
                matches!(&plan.source,SourcePlan::Relational(child) if child.contains_join())
            }
            RelInputKind::Shared { input, .. } => input.contains_join(),
            RelInputKind::UnionAll { left, right } => left.contains_join() || right.contains_join(),
        }
    }
}
impl PhysicalPlan {
    pub fn is_streaming_join(&self) -> bool {
        self.is_streaming_relational()
            && matches!(&self.source,SourcePlan::Relational(input) if input.contains_join())
    }
}
impl JoinFlow {
    pub fn compile(input: &RelInput) -> Result<(Self, Vec<StreamLeaf<'_>>)> {
        input.validate()?;
        if input.execution_mode()? != ExecutionMode::Streaming || !input.contains_join() {
            return Err(Error::validation(
                "incremental Join requires streaming Join topology",
            ));
        }
        fn push(g: &mut JoinFlow, schema: Schema, op: JoinFlowOp) -> usize {
            let id = g.nodes.len();
            g.nodes.push(JoinFlowNode { schema, op });
            id
        }
        fn visit<'a>(
            node: &'a RelInput,
            path: &str,
            g: &mut JoinFlow,
            out: &mut Vec<StreamLeaf<'a>>,
        ) -> Result<usize> {
            let op = match &node.kind {
                RelInputKind::Shared { .. } => {
                    return Err(Error::unsupported(
                        "shared streaming producers are not implemented",
                    ));
                }
                RelInputKind::Kernel { plan, columns, .. } => {
                    if !plan.is_stateless_append_kernel()
                        || plan.aggregate
                        || plan.window.is_some()
                        || plan.distinct
                        || !plan.order_by.is_empty()
                        || plan.limit.is_some()
                        || plan.sink.is_some()
                        || plan.input_schema != plan.source.schema()
                        || plan.changelog != ChangelogMode::Append
                    {
                        return Err(Error::unsupported(
                            "streaming Join private kernels require stateless append projection/filter",
                        ));
                    }
                    let child = if let SourcePlan::Relational(child) = &plan.source {
                        visit(child, &format!("{path}/input"), g, out)?
                    } else {
                        if out.len() == MAX_STREAM_SOURCES {
                            return Err(Error::new(
                                ErrorCode::ResourceExhausted,
                                "too many streaming Join readers",
                            ));
                        }
                        let raw = plan.source.schema();
                        let group = out
                            .iter()
                            .position(|l| match (&l.kernel.source, &plan.source) {
                                (SourcePlan::Table(a), SourcePlan::Table(b)) => {
                                    a.name.eq_ignore_ascii_case(&b.name) && a.options == b.options
                                }
                                (a, b) => a == b,
                            })
                            .unwrap_or(out.len());
                        let leaf = out.len();
                        let id = push(g, raw.clone(), JoinFlowOp::Source { leaf });
                        g.leaves.push(id);
                        out.push(StreamLeaf {
                            path: format!("{path}/source"),
                            kernel: plan,
                            initial_group: group,
                            transforms: vec![StreamTransform {
                                projection: raw
                                    .iter()
                                    .enumerate()
                                    .map(|(i, f)| NamedExpr {
                                        expr: Expr::InputRef(i),
                                        alias: Some(f.name.clone()),
                                    })
                                    .collect(),
                                filter: None,
                                columns: (0..raw.len()).collect(),
                                schema: raw,
                            }],
                        });
                        id
                    };
                    JoinFlowOp::Map {
                        input: child,
                        transform: StreamTransform {
                            projection: plan.projection.clone(),
                            filter: plan.filter.clone(),
                            columns: columns.clone(),
                            schema: node.schema.clone(),
                        },
                    }
                }
                RelInputKind::UnionAll { left, right } => JoinFlowOp::Union {
                    left: visit(left, &format!("{path}/union/left"), g, out)?,
                    right: visit(right, &format!("{path}/union/right"), g, out)?,
                },
                RelInputKind::Join {
                    left,
                    right,
                    kind,
                    condition,
                } => {
                    if !matches!(kind, JoinKind::Inner | JoinKind::Cross) {
                        return Err(Error::unsupported(
                            "streaming outer Join requires retractable input operators",
                        ));
                    }
                    let keys = crate::rel_batch::join_equi_keys(
                        condition.as_ref(),
                        &left.schema,
                        &right.schema,
                    );
                    JoinFlowOp::Join {
                        left: visit(left, &format!("{path}/join/left"), g, out)?,
                        right: visit(right, &format!("{path}/join/right"), g, out)?,
                        condition: condition.clone(),
                        keys,
                    }
                }
            };
            Ok(push(g, node.schema.clone(), op))
        }
        let mut graph = Self {
            nodes: vec![],
            leaves: vec![],
            root: 0,
        };
        let mut leaves = vec![];
        graph.root = visit(input, "root", &mut graph, &mut leaves)?;
        Ok((graph, leaves))
    }
}

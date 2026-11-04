//! Connector-independent decomposition shared by colocated and network inputs.
//! The Source produces its logical schema; stateless kernels run in inner-to-outer order.
use crate::*;

pub const MAX_STREAM_SOURCES: usize = 64;

#[derive(Clone, Debug, PartialEq)]
pub struct StreamTransform {
    pub projection: Vec<NamedExpr>,
    pub filter: Option<Expr>,
    pub columns: Vec<usize>,
    pub schema: Schema,
}

#[derive(Clone, Debug)]
pub struct StreamLeaf<'a> {
    pub path: String,
    /// The innermost, nonrelational query kernel, including its original Source.
    /// Kept intact for existing source-selection fingerprints.
    pub kernel: &'a PhysicalPlan,
    pub transforms: Vec<StreamTransform>,
    /// First leaf selecting this logical Source. Consumption remains independent.
    pub initial_group: usize,
}
impl StreamLeaf<'_> {
    pub fn raw_plan(&self) -> Result<PhysicalPlan> {
        if matches!(self.kernel.source, SourcePlan::Relational(_)) {
            return Err(Error::validation(
                "stream leaf still contains relational input",
            ));
        }
        let mut plan = self.kernel.clone();
        plan.input_schema = plan.source.schema();
        plan.output_schema = plan.input_schema.clone();
        plan.projection = plan
            .input_schema
            .iter()
            .enumerate()
            .map(|(i, f)| NamedExpr {
                expr: Expr::InputRef(i),
                alias: Some(f.name.clone()),
            })
            .collect();
        plan.filter = None;
        plan.aggregate = false;
        plan.group_by.clear();
        plan.having = None;
        plan.window = None;
        plan.distinct = false;
        plan.order_by.clear();
        plan.limit = None;
        plan.sink = None;
        plan.changelog = ChangelogMode::Append;
        plan.nodes = plan
            .nodes
            .into_iter()
            .take_while(|n| n.inputs.is_empty() || n.label == "ComputedColumns")
            .collect();
        Ok(plan)
    }
}

fn same_initial_source(a: &SourcePlan, b: &SourcePlan) -> bool {
    match (a, b) {
        (SourcePlan::Table(a), SourcePlan::Table(b)) => {
            a.name.eq_ignore_ascii_case(&b.name) && a.options == b.options
        }
        _ => a == b,
    }
}

impl RelInput {
    pub fn stream_leaves(&self) -> Result<Vec<StreamLeaf<'_>>> {
        if self.contains_join() {
            return JoinFlow::compile(self).map(|(_, leaves)| leaves);
        }
        self.validate()?;
        if self.execution_mode()? != ExecutionMode::Streaming {
            return Err(Error::validation("stream inputs require streaming kernels"));
        }
        fn visit<'a>(
            node: &'a RelInput,
            path: &str,
            outer: Vec<StreamTransform>,
            out: &mut Vec<StreamLeaf<'a>>,
        ) -> Result<()> {
            match &node.kind {
                RelInputKind::Kernel { plan, columns, .. } => {
                    if !plan.is_stateless_append_kernel() {
                        return Err(Error::unsupported(
                            "legacy streaming leaves require stateless append kernels",
                        ));
                    }
                    if plan.input_schema != plan.source.schema()
                        || plan.projection.len() != plan.output_schema.len()
                    {
                        return Err(Error::validation("stream kernel schema mismatch"));
                    }
                    let mut chain = vec![StreamTransform {
                        projection: plan.projection.clone(),
                        filter: plan.filter.clone(),
                        columns: columns.clone(),
                        schema: node.schema.clone(),
                    }];
                    chain.extend(outer);
                    match &plan.source {
                        SourcePlan::Relational(child) => {
                            visit(child, &format!("{path}/input"), chain, out)?;
                        }
                        _ => {
                            if out.len() == MAX_STREAM_SOURCES {
                                return Err(Error::new(
                                    ErrorCode::ResourceExhausted,
                                    "streaming input has more than 64 physical readers",
                                ));
                            }
                            let initial_group = out
                                .iter()
                                .position(|l| same_initial_source(&l.kernel.source, &plan.source))
                                .unwrap_or(out.len());
                            out.push(StreamLeaf {
                                path: format!("{path}/source"),
                                kernel: plan,
                                transforms: chain,
                                initial_group,
                            });
                        }
                    }
                }
                RelInputKind::UnionAll { left, right } => {
                    visit(left, &format!("{path}/union/left"), outer.clone(), out)?;
                    visit(right, &format!("{path}/union/right"), outer, out)?;
                }
                _ => {
                    return Err(Error::unsupported(
                        "streaming inputs require stateless UNION ALL branches",
                    ));
                }
            }
            Ok(())
        }
        let mut out = vec![];
        visit(self, "root", vec![], &mut out)?;
        Ok(out)
    }
}

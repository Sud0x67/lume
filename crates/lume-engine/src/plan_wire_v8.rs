//! Explicit incremental Join contract; old streaming plans remain stateless.
use super::*;
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PhysicalPlan {
    pub wire_version: u32,
    pub kernel: v1::PhysicalPlan,
    pub input: v3::Input,
}
fn typed(p: &lume_core::PhysicalPlan) -> Result<()> {
    if !p.is_streaming_join()
        || p.window.is_some()
        || p.distinct
        || !p.order_by.is_empty()
        || p.limit.is_some()
        || p.input_schema != p.source.schema()
        || p.aggregate
            != (!p.group_by.is_empty() || p.projection.iter().any(|e| e.expr.aggregate()))
        || p.changelog
            != if p.aggregate {
                ChangelogMode::Retract
            } else {
                ChangelogMode::Append
            }
        || p.filter.as_ref().is_some_and(Expr::aggregate)
        || p.group_by.iter().any(Expr::aggregate)
        || p.projection.len() != p.output_schema.len()
    {
        return Err(Error::validation("invalid streaming Join query kernel"));
    }
    let SourcePlan::Relational(input) = &p.source else {
        unreachable!()
    };
    JoinFlow::compile(input)?;
    if input.boundedness()? != p.boundedness {
        return Err(Error::validation("stream Join boundedness mismatch"));
    }
    fn visit(node: &RelInput) -> Result<()> {
        match &node.kind {
            RelInputKind::Kernel { plan, .. } => {
                for (e, f) in plan.projection.iter().zip(&plan.output_schema) {
                    if lume_application::infer(&e.expr, &plan.input_schema)? != f.data_type {
                        return Err(Error::validation(
                            "stream Join private projection type mismatch",
                        ));
                    }
                }
                if let Some(e) = &plan.filter
                    && lume_application::infer(e, &plan.input_schema)? != LogicalType::Boolean
                {
                    return Err(Error::validation(
                        "stream Join private filter must be BOOLEAN",
                    ));
                }
                if let SourcePlan::Relational(child) = &plan.source {
                    visit(child)?;
                }
            }
            RelInputKind::Join {
                left,
                right,
                condition,
                ..
            } => {
                if let Some(e) = condition
                    && lume_application::infer(e, &node.schema)? != LogicalType::Boolean
                {
                    return Err(Error::validation("stream Join predicate must be BOOLEAN"));
                }
                visit(left)?;
                visit(right)?;
            }
            RelInputKind::UnionAll { left, right } => {
                visit(left)?;
                visit(right)?;
            }
            _ => return Err(Error::validation("unsupported stream Join node")),
        }
        Ok(())
    }
    visit(input)?;
    for (e, f) in p.projection.iter().zip(&p.output_schema) {
        if lume_application::infer(&e.expr, &p.input_schema)? != f.data_type {
            return Err(Error::validation("stream Join projection type mismatch"));
        }
    }
    for e in p.filter.iter().chain(p.having.iter()) {
        if lume_application::infer(e, &p.input_schema)? != LogicalType::Boolean {
            return Err(Error::validation("stream Join predicate must be BOOLEAN"));
        }
    }
    for e in &p.group_by {
        lume_application::infer(e, &p.input_schema)?;
    }
    Ok(())
}
impl PhysicalPlan {
    pub fn encode(p: &lume_core::PhysicalPlan) -> Result<Self> {
        typed(p)?;
        let SourcePlan::Relational(input) = &p.source else {
            unreachable!()
        };
        let mut k = p.clone();
        k.source = SourcePlan::Singleton;
        Ok(Self {
            wire_version: 8,
            kernel: (&k).try_into()?,
            input: v3::Input::encode(input)?,
        })
    }
    pub fn decode(self) -> Result<lume_core::PhysicalPlan> {
        if self.wire_version != 8 || !matches!(self.kernel.source, v1::SourcePlan::Singleton) {
            return Err(Error::validation("invalid stream Join envelope"));
        }
        let mut p: lume_core::PhysicalPlan = self.kernel.into();
        p.source = SourcePlan::Relational(Box::new(self.input.decode()?));
        typed(&p)?;
        Ok(p)
    }
}

//! Retracting relational queries. Plan8 remains the append-only Join contract.
use super::*;
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PhysicalPlan {
    pub wire_version: u32,
    pub kernel: v1::PhysicalPlan,
    pub input: v3::Input,
}
/// Compile only after checking the explicit capability marker and complete IR.
pub fn graph(p: &lume_core::PhysicalPlan) -> Result<ChangeGraph> {
    if !p.is_streaming_changes()
        || p.changelog != ChangelogMode::Retract
        || p.input_schema != p.source.schema()
        || p.aggregate
            != (!p.group_by.is_empty() || p.projection.iter().any(|e| e.expr.aggregate()))
    {
        return Err(Error::validation(
            "invalid retracting relation query profile",
        ));
    }
    let SourcePlan::Relational(input) = &p.source else {
        unreachable!()
    };
    input.validate()?;
    if input.execution_mode()? != ExecutionMode::Streaming || input.boundedness()? != p.boundedness
    {
        return Err(Error::validation(
            "retracting relation mode/boundedness mismatch",
        ));
    }
    fn kernel(p: &lume_core::PhysicalPlan) -> Result<()> {
        if p.window.is_some() {
            return Err(Error::unsupported(
                "change plans do not yet support window retractions",
            ));
        }
        if let SourcePlan::Relational(input) = &p.source {
            fn visit(r: &RelInput) -> Result<()> {
                match &r.kind {
                    RelInputKind::Kernel { plan, .. } => kernel(plan),
                    RelInputKind::Join { left, right, .. }
                    | RelInputKind::UnionAll { left, right } => {
                        visit(left)?;
                        visit(right)
                    }
                    RelInputKind::Shared { .. } => Err(Error::unsupported(
                        "change plans require independent producers",
                    )),
                }
            }
            visit(input)?;
        }
        let aggregate = !p.group_by.is_empty() || p.projection.iter().any(|e| e.expr.aggregate());
        let updating =
            aggregate || matches!(&p.source, SourcePlan::Relational(r) if r.requires_changes());
        if p.mode != ExecutionMode::Streaming
            || p.aggregate != aggregate
            || p.changelog
                != if updating {
                    ChangelogMode::Retract
                } else {
                    ChangelogMode::Append
                }
        {
            return Err(Error::validation(
                "change kernel mode/aggregate/changelog differs from its operators",
            ));
        }
        Ok(())
    }
    kernel(p)?;
    let mut query = p.clone();
    query.sink = None;
    let graph = ChangeGraph::compile(&query, ChangelogMode::Append)?;
    crate::change_graph::ChangeGraphRuntime::validate_types(&graph)?;
    Ok(graph)
}
impl PhysicalPlan {
    pub fn encode(p: &lume_core::PhysicalPlan) -> Result<Self> {
        graph(p)?;
        let SourcePlan::Relational(input) = &p.source else {
            unreachable!()
        };
        let mut kernel = p.clone();
        kernel.source = SourcePlan::Singleton;
        Ok(Self {
            wire_version: 9,
            kernel: (&kernel).try_into()?,
            input: v3::Input::encode(input)?,
        })
    }
    pub fn decode(self) -> Result<lume_core::PhysicalPlan> {
        if self.wire_version != 9 || !matches!(self.kernel.source, v1::SourcePlan::Singleton) {
            return Err(Error::validation("invalid retracting relation envelope"));
        }
        let mut p: lume_core::PhysicalPlan = self.kernel.into();
        p.source = SourcePlan::Relational(Box::new(self.input.decode()?));
        graph(&p)?;
        Ok(p)
    }
}

//! Event-time attributes are relational traits, separate from timestamp values.
//! Explicit expressions materialize the value; only positional forwarding
//! preserves the attribute. UNION follows the fixed Flink 2.0 first-input type.
use crate::*;
use std::collections::BTreeSet;

impl SourcePlan {
    pub fn rowtime_columns(&self) -> Result<BTreeSet<usize>> {
        match self {
            Self::Table(t) => {
                let Some(w) = &t.watermark else {
                    return Ok(BTreeSet::new());
                };
                let index = t
                    .schema
                    .iter()
                    .position(|f| f.name.eq_ignore_ascii_case(&w.column))
                    .ok_or_else(|| Error::validation("unknown event-time attribute"))?;
                if w.delay_ms < 0
                    || !matches!(t.schema[index].data_type, LogicalType::Timestamp { .. })
                {
                    return Err(Error::validation("invalid event-time attribute"));
                }
                Ok(BTreeSet::from([index]))
            }
            Self::Relational(input) => input.rowtime_columns(),
            _ => Ok(BTreeSet::new()),
        }
    }
}
impl PhysicalPlan {
    pub fn rowtime_columns(&self) -> Result<BTreeSet<usize>> {
        if self.aggregate || self.window.is_some() || self.mode != ExecutionMode::Streaming {
            return Ok(BTreeSet::new());
        }
        let input = self.source.rowtime_columns()?;
        Ok(self
            .projection
            .iter()
            .enumerate()
            .filter_map(|(i, p)| match p.expr {
                Expr::InputRef(j) if input.contains(&j) => Some(i),
                _ => None,
            })
            .collect())
    }
}
impl RelInput {
    pub fn rowtime_columns(&self) -> Result<BTreeSet<usize>> {
        self.validate()?;
        fn visit(node: &RelInput) -> Result<BTreeSet<usize>> {
            match &node.kind {
                RelInputKind::Kernel { plan, columns, .. } => {
                    let input = plan.rowtime_columns()?;
                    Ok(columns
                        .iter()
                        .enumerate()
                        .filter_map(|(i, j)| input.contains(j).then_some(i))
                        .collect())
                }
                // The right branch still participates in watermark alignment,
                // even when its projected timestamp is a materialized value.
                RelInputKind::UnionAll { left, .. } => visit(left),
                RelInputKind::Shared { input, .. } => visit(input),
                RelInputKind::Join { .. } => Ok(BTreeSet::new()),
            }
        }
        visit(self)
    }
}

//! Semantic decomposition for partition-local work and one final publication.
use crate::*;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchMergeMode {
    CompleteRows,
    FilteredInput,
}
impl BatchMergeMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CompleteRows => "complete_rows",
            Self::FilteredInput => "filtered_input",
        }
    }
}
#[derive(Clone, Debug)]
pub struct PartitionComputePlan {
    pub local: PhysicalPlan,
    pub final_plan: PhysicalPlan,
    pub mode: BatchMergeMode,
}
impl PartitionComputePlan {
    pub fn build(original: &PhysicalPlan, hash: &HashPartitioning) -> Result<Self> {
        if original.mode != ExecutionMode::Batch || original.boundedness != Boundedness::Bounded {
            return Err(Error::unsupported(
                "partition computation requires bounded batch SQL",
            ));
        }
        let source_schema = original.source.schema();
        hash.validate(&source_schema)?;
        let complete = !original.aggregate
            || (!original.group_by.is_empty()
                && hash
                    .keys
                    .iter()
                    .all(|index| original.group_by.contains(&Expr::InputRef(*index))));
        let mut local = original.clone();
        local.sink = None;
        local.order_by.clear();
        local.limit = None;
        local.distinct = false;
        let mut final_plan = original.clone();
        let mode = if complete {
            final_plan.input_schema = original.output_schema.clone();
            final_plan.window = None;
            final_plan.filter = None;
            final_plan.group_by.clear();
            final_plan.having = None;
            final_plan.aggregate = false;
            final_plan.projection = original
                .output_schema
                .iter()
                .enumerate()
                .map(|(i, f)| NamedExpr {
                    expr: Expr::InputRef(i),
                    alias: Some(f.name.clone()),
                })
                .collect();
            BatchMergeMode::CompleteRows
        } else {
            local.input_schema = source_schema.clone();
            local.output_schema = source_schema.clone();
            for field in &mut local.output_schema {
                field.computed = None;
            }
            local.projection = source_schema
                .iter()
                .enumerate()
                .map(|(i, f)| NamedExpr {
                    expr: Expr::InputRef(i),
                    alias: Some(f.name.clone()),
                })
                .collect();
            local.window = None;
            local.group_by.clear();
            local.having = None;
            local.aggregate = false;
            // Window predicates require columns added by the window operator.
            // Keep them for the final kernel, which still runs the original plan.
            let mut safe = true;
            if let Some(filter) = &local.filter {
                filter.visit(&mut |expr| {
                    if matches!(expr,Expr::InputRef(i) if *i>=source_schema.len()) {
                        safe = false;
                    }
                });
            }
            if !safe {
                local.filter = None;
            }
            BatchMergeMode::FilteredInput
        };
        local.changelog = ChangelogMode::Append;
        final_plan.changelog = ChangelogMode::Append;
        Ok(Self {
            local,
            final_plan,
            mode,
        })
    }
}

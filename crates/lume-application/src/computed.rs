//! Pure resolution of logical computed columns and their dependency order.
use crate::{
    expression::{bind_legacy as bind, column_index},
    infer,
};
use lume_core::*;
use std::collections::BTreeSet;

#[derive(Clone, Debug)]
pub struct ComputedColumns {
    pub schema: Schema,
    pub physical: Vec<usize>,
    pub steps: Vec<(usize, Expr)>,
}
impl ComputedColumns {
    pub(crate) fn referenced(expr: &Expr, schema: &Schema) -> Result<BTreeSet<usize>> {
        let mut refs = BTreeSet::new();
        let mut error = None;
        expr.visit(&mut |expr| {
            let index = match expr {
                Expr::Column(name) => Some(column_index(name, schema)),
                Expr::InputRef(i) => Some(if *i < schema.len() {
                    Ok(*i)
                } else {
                    Err(Error::validation(
                        "computed column reference is out of bounds",
                    ))
                }),
                _ => None,
            };
            if let Some(index) = index {
                match index {
                    Ok(i) => {
                        refs.insert(i);
                    }
                    Err(e) => error = Some(e),
                }
            }
        });
        error.map_or(Ok(refs), Err)
    }
    pub fn resolve(schema: &Schema) -> Result<Self> {
        let mut names = BTreeSet::new();
        for field in schema {
            if !names.insert(field.name.to_lowercase()) {
                return Err(Error::validation(format!(
                    "duplicate column {}",
                    field.name
                )));
            }
        }
        let mut resolved = schema.clone();
        let mut steps = vec![];
        let physical = schema
            .iter()
            .enumerate()
            .filter_map(|(i, f)| f.computed.is_none().then_some(i))
            .collect();
        for (i, field) in schema.iter().enumerate() {
            if let Some(expr) = &field.computed {
                if expr.aggregate() {
                    return Err(Error::validation(
                        "computed columns cannot contain aggregates",
                    ));
                }
                let refs = Self::referenced(expr, schema)?;
                if refs
                    .iter()
                    .any(|&reference| schema[reference].computed.is_some())
                {
                    return Err(Error::validation(
                        "computed columns may reference physical columns only",
                    ));
                }
                let expr = bind(expr, &resolved)?;
                let ty = infer(&expr, &resolved)?;
                if matches!(ty,LogicalType::Timestamp{precision,..} if precision>3) {
                    return Err(Error::unsupported(
                        "computed timestamps currently preserve at most milliseconds",
                    ));
                }
                resolved[i].data_type = ty;
                resolved[i].nullable = nullable(&expr, &resolved);
                steps.push((i, expr));
            }
        }
        Ok(Self {
            schema: resolved,
            physical,
            steps,
        })
    }
    pub fn physical_schema(&self) -> Schema {
        self.physical
            .iter()
            .map(|&i| self.schema[i].clone())
            .collect()
    }
}
fn nullable(expr: &Expr, schema: &Schema) -> bool {
    match expr {
        Expr::Literal(v) => v.is_null(),
        Expr::InputRef(i) => schema[*i].nullable,
        Expr::IsNull { .. } => false,
        Expr::Unary { expr, .. } | Expr::Cast { expr, .. } => nullable(expr, schema),
        Expr::Binary { left, right, .. } => nullable(left, schema) || nullable(right, schema),
        Expr::Between {
            expr, low, high, ..
        } => [expr, low, high].iter().any(|e| nullable(e, schema)),
        Expr::InList { expr, list, .. } => {
            nullable(expr, schema) || list.iter().any(|e| nullable(e, schema))
        }
        Expr::Case {
            branches,
            otherwise,
        } => branches.iter().any(|(_, v)| nullable(v, schema)) || nullable(otherwise, schema),
        Expr::Call { name, args, .. } if name == "COALESCE" => {
            args.iter().all(|e| nullable(e, schema))
        }
        Expr::Call { name, .. } if name == "NULLIF" => true,
        Expr::Call { name, args, .. } if name == DECIMAL_ARITHMETIC_V1 => {
            args.iter().any(|e| nullable(e, schema))
        }
        // Conservative until every scalar overload has exact nullability.
        _ => true,
    }
}

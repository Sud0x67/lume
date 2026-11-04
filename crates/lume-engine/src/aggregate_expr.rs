//! Framework-neutral expression traversal around aggregate call values.
use lume_core::*;
pub fn aggregate_calls(expr: &Expr, out: &mut Vec<Expr>) {
    match expr {
        Expr::Call { name, args, .. } => {
            if matches!(name.as_str(), "SUM" | "COUNT" | "AVG" | "MIN" | "MAX") {
                if !out.contains(expr) {
                    out.push(expr.clone());
                }
            } else {
                for a in args {
                    aggregate_calls(a, out);
                }
            }
        }
        Expr::Binary { left, right, .. } => {
            aggregate_calls(left, out);
            aggregate_calls(right, out);
        }
        Expr::Unary { expr, .. } | Expr::Cast { expr, .. } | Expr::IsNull { expr, .. } => {
            aggregate_calls(expr, out)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            aggregate_calls(expr, out);
            aggregate_calls(low, out);
            aggregate_calls(high, out);
        }
        Expr::InList { expr, list, .. } => {
            aggregate_calls(expr, out);
            for item in list {
                aggregate_calls(item, out);
            }
        }
        Expr::Case {
            branches,
            otherwise,
        } => {
            for (a, b) in branches {
                aggregate_calls(a, out);
                aggregate_calls(b, out);
            }
            aggregate_calls(otherwise, out);
        }
        _ => {}
    }
}

pub fn replace(expr: &Expr, calls: &[Expr], values: &[Value]) -> Result<Expr> {
    if let Some(i) = calls.iter().position(|e| e == expr) {
        return values
            .get(i)
            .cloned()
            .map(Expr::Literal)
            .ok_or_else(|| Error::validation("missing aggregate value"));
    }
    Ok(match expr {
        Expr::Binary { left, op, right } => Expr::Binary {
            left: Box::new(replace(left, calls, values)?),
            op: op.clone(),
            right: Box::new(replace(right, calls, values)?),
        },
        Expr::Unary { op, expr } => Expr::Unary {
            op: op.clone(),
            expr: Box::new(replace(expr, calls, values)?),
        },
        Expr::Cast { expr, data_type } => Expr::Cast {
            expr: Box::new(replace(expr, calls, values)?),
            data_type: data_type.clone(),
        },
        Expr::IsNull { expr, negated } => Expr::IsNull {
            expr: Box::new(replace(expr, calls, values)?),
            negated: *negated,
        },
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => Expr::Between {
            expr: Box::new(replace(expr, calls, values)?),
            low: Box::new(replace(low, calls, values)?),
            high: Box::new(replace(high, calls, values)?),
            negated: *negated,
        },
        Expr::InList {
            expr,
            list,
            negated,
        } => Expr::InList {
            expr: Box::new(replace(expr, calls, values)?),
            list: list
                .iter()
                .map(|item| replace(item, calls, values))
                .collect::<Result<_>>()?,
            negated: *negated,
        },
        Expr::Call {
            name,
            args,
            distinct,
        } => Expr::Call {
            name: name.clone(),
            args: args
                .iter()
                .map(|e| replace(e, calls, values))
                .collect::<Result<_>>()?,
            distinct: *distinct,
        },
        Expr::Case {
            branches,
            otherwise,
        } => Expr::Case {
            branches: branches
                .iter()
                .map(|(a, b)| Ok((replace(a, calls, values)?, replace(b, calls, values)?)))
                .collect::<Result<_>>()?,
            otherwise: Box::new(replace(otherwise, calls, values)?),
        },
        _ => expr.clone(),
    })
}

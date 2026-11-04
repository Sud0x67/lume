use chrono::{DateTime, NaiveDateTime};
use lume_core::*;
use std::cmp::Ordering;

pub fn decimal_text(value: i128, scale: i8) -> String {
    if scale <= 0 {
        return value.to_string();
    }
    let digits = value.unsigned_abs().to_string();
    let width = scale as usize;
    let digits = if digits.len() <= width {
        format!("{:0>width$}", digits, width = width + 1)
    } else {
        digits
    };
    let split = digits.len() - width;
    format!(
        "{}{}.{}",
        if value < 0 { "-" } else { "" },
        &digits[..split],
        &digits[split..]
    )
}
pub fn timestamp_text(ms: i64) -> String {
    DateTime::from_timestamp_millis(ms)
        .map(|t| t.format("%Y-%m-%d %H:%M:%S%.3f").to_string())
        .unwrap_or_else(|| ms.to_string())
}
pub fn parse_timestamp(s: &str) -> Result<i64> {
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Ok(dt.timestamp_millis());
    }
    for format in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f"] {
        if let Ok(dt) = NaiveDateTime::parse_from_str(s, format) {
            return Ok(dt.and_utc().timestamp_millis());
        }
    }
    Err(Error::validation(format!("invalid timestamp '{s}'")))
}
pub fn cast(value: Value, ty: &LogicalType) -> Result<Value> {
    if value.is_null() {
        return Ok(Value::Null);
    }
    Ok(match ty {
        LogicalType::Utf8 => Value::String(match value {
            Value::String(v) => v,
            Value::Decimal(v, s) => decimal_text(v, s),
            Value::Timestamp(t) => timestamp_text(t),
            v => format_value(&v),
        }),
        LogicalType::Boolean => match value {
            Value::Boolean(v) => Value::Boolean(v),
            Value::String(v) if v.eq_ignore_ascii_case("true") => Value::Boolean(true),
            Value::String(v) if v.eq_ignore_ascii_case("false") => Value::Boolean(false),
            _ => return Err(Error::validation("cannot cast to BOOLEAN")),
        },
        LogicalType::Int32 | LogicalType::Int64 => {
            let v = match value {
                Value::Int(v) => v,
                Value::Float(v) if v.is_finite() && v >= i64::MIN as f64 && v < i64::MAX as f64 => {
                    v as i64
                }
                Value::String(v) => v
                    .parse()
                    .map_err(|_| Error::validation("invalid integer"))?,
                Value::Decimal(v, s) => i64::try_from(v / 10_i128.pow(s as u32))
                    .map_err(|_| Error::validation("integer overflow"))?,
                _ => return Err(Error::validation("cannot cast to integer")),
            };
            if *ty == LogicalType::Int32 && i32::try_from(v).is_err() {
                return Err(Error::validation("INT overflow"));
            }
            Value::Int(v)
        }
        LogicalType::Float64 => Value::Float(match value {
            Value::Int(v) => v as f64,
            Value::Float(v) => v,
            Value::Decimal(v, s) => v as f64 / 10_f64.powi(s as i32),
            Value::String(v) => v.parse().map_err(|_| Error::validation("invalid DOUBLE"))?,
            _ => return Err(Error::validation("cannot cast to DOUBLE")),
        }),
        LogicalType::Decimal { precision, scale } => {
            let v = match value {
                Value::Int(v) => (v as i128).checked_mul(10_i128.pow(*scale as u32)),
                Value::Decimal(v, s) => rescale(v, s, *scale),
                Value::String(v) => {
                    let neg = v.starts_with('-');
                    let v = v.trim_start_matches(['-', '+']);
                    let (a, b) = v.split_once('.').unwrap_or((v, ""));
                    if !a.chars().chain(b.chars()).all(|c| c.is_ascii_digit()) || a.is_empty() {
                        return Err(Error::validation("invalid DECIMAL"));
                    }
                    let raw = format!("{a}{b}")
                        .parse::<i128>()
                        .map_err(|_| Error::validation("DECIMAL overflow"))?;
                    rescale(
                        if neg { -raw } else { raw },
                        i8::try_from(b.len())
                            .map_err(|_| Error::validation("DECIMAL scale overflow"))?,
                        *scale,
                    )
                }
                _ => return Err(Error::validation("cannot cast to DECIMAL")),
            }
            .ok_or_else(|| Error::validation("DECIMAL overflow"))?;
            if v.unsigned_abs().to_string().len() > *precision as usize {
                return Err(Error::validation(format!(
                    "DECIMAL({precision},{scale}) overflow"
                )));
            }
            Value::Decimal(v, *scale)
        }
        LogicalType::Timestamp {
            precision,
            local_timezone: _,
        } => {
            let t = match value {
                Value::Timestamp(v) => v,
                Value::String(v) => parse_timestamp(&v)?,
                _ => return Err(Error::validation("cannot cast to TIMESTAMP")),
            };
            if *precision > 3 {
                return Err(Error::unsupported(
                    "sub-millisecond timestamps are not implemented",
                ));
            }
            let unit = 10_i64.pow(3 - *precision as u32);
            Value::Timestamp(t.div_euclid(unit) * unit)
        }
    })
}
fn rescale(value: i128, from: i8, to: i8) -> Option<i128> {
    if to >= from {
        value.checked_mul(10_i128.checked_pow((to - from) as u32)?)
    } else {
        let d = 10_i128.checked_pow((from - to) as u32)?;
        let quotient = value / d;
        let rem = value % d;
        if rem.unsigned_abs() >= d.unsigned_abs() / 2 {
            quotient.checked_add(if value < 0 { -1 } else { 1 })
        } else {
            Some(quotient)
        }
    }
}
pub fn format_value(v: &Value) -> String {
    match v {
        Value::Null => "NULL".into(),
        Value::Boolean(v) => v.to_string(),
        Value::Int(v) => v.to_string(),
        Value::Float(v) => v.to_string(),
        Value::String(v) => v.clone(),
        Value::Decimal(v, s) => decimal_text(*v, *s),
        Value::Timestamp(t) => timestamp_text(*t),
    }
}
pub fn eval(expr: &Expr, row: &[Value]) -> Result<Value> {
    Ok(match expr {
        Expr::InputRef(i) => row
            .get(*i)
            .cloned()
            .ok_or_else(|| Error::validation("input reference out of range"))?,
        Expr::Literal(v) => v.clone(),
        Expr::Column(n) => return Err(Error::validation(format!("unbound column {n}"))),
        Expr::Wildcard => return Err(Error::validation("unexpected wildcard")),
        Expr::Binary { left, op, right } => {
            let a = eval(left, row)?;
            if *op == BinaryOp::And && a == Value::Boolean(false) {
                return Ok(a);
            }
            if *op == BinaryOp::Or && a == Value::Boolean(true) {
                return Ok(a);
            }
            binary(a, op, eval(right, row)?)?
        }
        Expr::Unary { op, expr } => {
            let v = eval(expr, row)?;
            match (op, v) {
                (_, Value::Null) => Value::Null,
                (UnaryOp::Not, Value::Boolean(v)) => Value::Boolean(!v),
                (UnaryOp::Negate, Value::Int(v)) => Value::Int(
                    v.checked_neg()
                        .ok_or_else(|| Error::validation("integer overflow"))?,
                ),
                (UnaryOp::Negate, Value::Decimal(v, s)) => Value::Decimal(
                    v.checked_neg()
                        .ok_or_else(|| Error::validation("decimal overflow"))?,
                    s,
                ),
                (UnaryOp::Negate, Value::Float(v)) => Value::Float(-v),
                _ => return Err(Error::validation("invalid unary operand")),
            }
        }
        Expr::Cast { expr, data_type } => cast(eval(expr, row)?, data_type)?,
        Expr::IsNull { expr, negated } => Value::Boolean(eval(expr, row)?.is_null() != *negated),
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let v = eval(expr, row)?;
            let result = binary(
                binary(v.clone(), &BinaryOp::GtEq, eval(low, row)?)?,
                &BinaryOp::And,
                binary(v, &BinaryOp::LtEq, eval(high, row)?)?,
            )?;
            negate(result, *negated)?
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let v = eval(expr, row)?;
            let mut result = Value::Boolean(false);
            for item in list {
                result = binary(
                    result,
                    &BinaryOp::Or,
                    binary(v.clone(), &BinaryOp::Eq, eval(item, row)?)?,
                )?;
            }
            negate(result, *negated)?
        }
        Expr::Case {
            branches,
            otherwise,
        } => {
            let mut found = None;
            for (condition, value) in branches {
                if eval(condition, row)? == Value::Boolean(true) {
                    found = Some(eval(value, row)?);
                    break;
                }
            }
            if let Some(v) = found {
                v
            } else {
                eval(otherwise, row)?
            }
        }
        Expr::Call { name, args, .. } => {
            if name == "COALESCE" {
                let mut result = Value::Null;
                for arg in args {
                    let value = eval(arg, row)?;
                    if !value.is_null() {
                        result = value;
                        break;
                    }
                }
                return Ok(result);
            }
            let values = args
                .iter()
                .map(|e| eval(e, row))
                .collect::<Result<Vec<_>>>()?;
            if name == DECIMAL_ARITHMETIC_V1 {
                let [
                    Value::String(operation),
                    Value::Int(precision),
                    Value::Int(scale),
                    a,
                    b,
                ] = values.as_slice()
                else {
                    return Err(Error::validation("invalid typed decimal expression"));
                };
                let op = match operation.as_str() {
                    "add" => BinaryOp::Add,
                    "subtract" => BinaryOp::Subtract,
                    "multiply" => BinaryOp::Multiply,
                    "divide" => BinaryOp::Divide,
                    "modulo" => BinaryOp::Modulo,
                    _ => return Err(Error::validation("invalid typed decimal operator")),
                };
                if !(1..=38).contains(precision) || *scale < 0 || scale > precision {
                    return Err(Error::validation("invalid typed decimal precision"));
                }
                return crate::decimal::evaluate(
                    a.clone(),
                    &op,
                    b.clone(),
                    *precision as u8,
                    *scale as i8,
                );
            }
            if name == "NULLIF" {
                if values.len() != 2 {
                    return Err(Error::validation("NULLIF requires two arguments"));
                }
                return Ok(
                    if binary(values[0].clone(), &BinaryOp::Eq, values[1].clone())?
                        == Value::Boolean(true)
                    {
                        Value::Null
                    } else {
                        values[0].clone()
                    },
                );
            }
            if values.iter().any(Value::is_null) {
                return Ok(Value::Null);
            }
            match name.as_str() {
                "UPPER" | "LOWER" => {
                    if let [Value::String(v)] = values.as_slice() {
                        Value::String(if name == "UPPER" {
                            v.to_uppercase()
                        } else {
                            v.to_lowercase()
                        })
                    } else {
                        return Err(Error::validation("UPPER/LOWER require one string"));
                    }
                }
                "CHAR_LENGTH" | "LENGTH" => {
                    if let [Value::String(v)] = values.as_slice() {
                        Value::Int(v.chars().count() as i64)
                    } else {
                        return Err(Error::validation("LENGTH requires one string"));
                    }
                }
                "CONCAT" => {
                    if !values.iter().all(|v| matches!(v, Value::String(_))) {
                        return Err(Error::validation("CONCAT requires strings"));
                    }
                    Value::String(values.iter().map(format_value).collect())
                }
                "ABS" => match values.as_slice() {
                    [Value::Int(v)] => Value::Int(
                        v.checked_abs()
                            .ok_or_else(|| Error::validation("ABS overflow"))?,
                    ),
                    [Value::Decimal(v, s)] => Value::Decimal(
                        v.checked_abs()
                            .ok_or_else(|| Error::validation("ABS overflow"))?,
                        *s,
                    ),
                    [Value::Float(v)] => Value::Float(v.abs()),
                    _ => return Err(Error::validation("ABS requires one numeric argument")),
                },
                "SUBSTRING" => {
                    let (text, start, length) = match values.as_slice() {
                        [Value::String(s), Value::Int(start)] => (s, *start, i32::MAX as i64),
                        [Value::String(s), Value::Int(start), Value::Int(length)] => {
                            (s, *start, *length)
                        }
                        _ => {
                            return Err(Error::validation(
                                "SUBSTRING requires string, integer start and optional integer length",
                            ));
                        }
                    };
                    if length < 0 || length > i32::MAX as i64 || start > i32::MAX as i64 {
                        Value::Null
                    } else {
                        let count = text.chars().count() as i128;
                        let offset = if start > 0 {
                            start as i128 - 1
                        } else if start < 0 {
                            count + start as i128
                        } else {
                            0
                        };
                        if offset < 0 || offset >= count {
                            Value::String(String::new())
                        } else {
                            Value::String(
                                text.chars()
                                    .skip(offset as usize)
                                    .take(length as usize)
                                    .collect(),
                            )
                        }
                    }
                }
                "TO_TIMESTAMP" => {
                    if let [Value::String(v)] = values.as_slice() {
                        Value::Timestamp(parse_timestamp(v)?)
                    } else {
                        return Err(Error::unsupported(
                            "TO_TIMESTAMP currently supports one string argument",
                        ));
                    }
                }
                "TO_TIMESTAMP_LTZ" => {
                    if let [Value::Int(v), Value::Int(p)] = values.as_slice() {
                        Value::Timestamp(match p {
                            3 => *v,
                            0 => v
                                .checked_mul(1000)
                                .ok_or_else(|| Error::validation("timestamp overflow"))?,
                            _ => {
                                return Err(Error::validation(
                                    "TO_TIMESTAMP_LTZ precision must be 0 or 3",
                                ));
                            }
                        })
                    } else {
                        return Err(Error::validation(
                            "TO_TIMESTAMP_LTZ requires BIGINT and precision",
                        ));
                    }
                }
                _ => {
                    return Err(Error::unsupported(format!(
                        "function {name} is not available in scalar context"
                    )));
                }
            }
        }
    })
}
fn negate(v: Value, negated: bool) -> Result<Value> {
    if !negated {
        return Ok(v);
    }
    match v {
        Value::Null => Ok(Value::Null),
        Value::Boolean(v) => Ok(Value::Boolean(!v)),
        _ => Err(Error::validation("boolean required")),
    }
}
pub fn binary(a: Value, op: &BinaryOp, b: Value) -> Result<Value> {
    use BinaryOp::*;
    if matches!(op, And | Or) {
        return match (a, b, op) {
            (Value::Boolean(false), _, And) | (_, Value::Boolean(false), And) => {
                Ok(Value::Boolean(false))
            }
            (Value::Boolean(true), _, Or) | (_, Value::Boolean(true), Or) => {
                Ok(Value::Boolean(true))
            }
            (Value::Null, _, _) | (_, Value::Null, _) => Ok(Value::Null),
            (Value::Boolean(a), Value::Boolean(b), And) => Ok(Value::Boolean(a && b)),
            (Value::Boolean(a), Value::Boolean(b), Or) => Ok(Value::Boolean(a || b)),
            _ => Err(Error::validation("boolean operands required")),
        };
    }
    if a.is_null() || b.is_null() {
        return Ok(Value::Null);
    }
    if matches!(op, Eq | NotEq | Lt | LtEq | Gt | GtEq) {
        let c = a
            .sql_cmp(&b)
            .ok_or_else(|| Error::validation("values are not comparable"))?;
        return Ok(Value::Boolean(match op {
            Eq => c == Ordering::Equal,
            NotEq => c != Ordering::Equal,
            Lt => c == Ordering::Less,
            LtEq => c != Ordering::Greater,
            Gt => c == Ordering::Greater,
            GtEq => c != Ordering::Less,
            _ => unreachable!(),
        }));
    }
    if *op == Concat {
        if let (Value::String(a), Value::String(b)) = (a, b) {
            return Ok(Value::String(a + &b));
        }
        return Err(Error::validation("concatenation requires strings"));
    }
    match (a, b) {
        (Value::Int(a), Value::Int(b)) => {
            let v = match op {
                Add => a.checked_add(b),
                Subtract => a.checked_sub(b),
                Multiply => a.checked_mul(b),
                Divide => a.checked_div(b),
                Modulo => a.checked_rem(b),
                _ => None,
            };
            Ok(Value::Int(v.ok_or_else(|| {
                Error::validation("integer overflow or division by zero")
            })?))
        }
        (Value::Decimal(a, sa), Value::Decimal(b, sb)) => {
            if *op == Multiply {
                return Ok(Value::Decimal(
                    a.checked_mul(b)
                        .ok_or_else(|| Error::validation("decimal overflow"))?,
                    sa.checked_add(sb)
                        .filter(|s| *s <= 38)
                        .ok_or_else(|| Error::validation("decimal scale overflow"))?,
                ));
            }
            let s = sa.max(sb);
            let a = rescale(a, sa, s).ok_or_else(|| Error::validation("decimal overflow"))?;
            let b = rescale(b, sb, s).ok_or_else(|| Error::validation("decimal overflow"))?;
            let v = match op {
                Add => a.checked_add(b),
                Subtract => a.checked_sub(b),
                Modulo => a.checked_rem(b),
                Divide => {
                    let target = s.max(6);
                    return Ok(Value::Decimal(
                        a.checked_mul(10_i128.pow(target as u32))
                            .and_then(|a| a.checked_div(b))
                            .ok_or_else(|| {
                                Error::validation("decimal overflow or division by zero")
                            })?,
                        target,
                    ));
                }
                _ => None,
            };
            Ok(Value::Decimal(
                v.ok_or_else(|| Error::validation("decimal overflow or division by zero"))?,
                s,
            ))
        }
        (Value::Int(a), b @ Value::Decimal(..)) => binary(Value::Decimal(a as i128, 0), op, b),
        (a @ Value::Decimal(..), Value::Int(b)) => binary(a, op, Value::Decimal(b as i128, 0)),
        (a, b) => {
            let a = cast(a, &LogicalType::Float64)?;
            let b = cast(b, &LogicalType::Float64)?;
            if let (Value::Float(a), Value::Float(b)) = (a, b) {
                if matches!(op, Divide | Modulo) && b == 0.0 {
                    return Err(Error::validation("division by zero"));
                }
                let v = match op {
                    Add => a + b,
                    Subtract => a - b,
                    Multiply => a * b,
                    Divide => a / b,
                    Modulo => a % b,
                    _ => return Err(Error::validation("invalid arithmetic operator")),
                };
                Ok(Value::Float(v))
            } else {
                Err(Error::validation("numeric operands required"))
            }
        }
    }
}

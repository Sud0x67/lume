//! Pure expression binding, validation and type derivation.
use lume_core::*;

// Common column types are not arithmetic result types: addition reserves a
// carry digit, whereas VALUES only needs room for all input integer/scale digits.
pub(crate) fn common_type(a: &LogicalType, b: &LogicalType) -> Result<LogicalType> {
    use LogicalType::*;
    if a == b {
        return Ok(a.clone());
    }
    if matches!((a, b), (Int32, Int64) | (Int64, Int32)) {
        return Ok(Int64);
    }
    let numeric = |ty: &LogicalType| matches!(ty, Int32 | Int64 | Float64 | Decimal { .. });
    if numeric(a) && numeric(b) {
        if matches!(a, Float64) || matches!(b, Float64) {
            return Ok(Float64);
        }
        let digits = |ty: &LogicalType| match ty {
            Int32 => (10, 0),
            Int64 => (19, 0),
            Decimal { precision, scale } => (*precision, *scale as u8),
            _ => unreachable!(),
        };
        let (pa, sa) = digits(a);
        let (pb, sb) = digits(b);
        let whole = (pa - sa).max(pb - sb).min(38);
        let scale = sa.max(sb).min(38 - whole);
        return Ok(Decimal {
            precision: whole + scale,
            scale: scale as i8,
        });
    }
    if let (
        Timestamp {
            precision: pa,
            local_timezone: za,
        },
        Timestamp {
            precision: pb,
            local_timezone: zb,
        },
    ) = (a, b)
    {
        if za != zb {
            return Err(Error::unsupported(
                "implicit TIMESTAMP/TIMESTAMP_LTZ conversion is not implemented",
            ));
        }
        return Ok(Timestamp {
            precision: (*pa).max(*pb),
            local_timezone: *za,
        });
    }
    Err(Error::validation(format!(
        "no common expression type for {a} and {b}"
    )))
}
pub(crate) fn column_index(name: &str, schema: &Schema) -> Result<usize> {
    let simple = name.rsplit('.').next().unwrap_or(name);
    let matches = schema
        .iter()
        .enumerate()
        .filter(|(_, f)| {
            if schema.iter().any(|f| f.name.contains('.')) {
                if name.contains('.') {
                    f.name.eq_ignore_ascii_case(name)
                        || f.name
                            .to_lowercase()
                            .ends_with(&format!(".{}", name.to_lowercase()))
                } else {
                    f.name
                        .rsplit('.')
                        .next()
                        .is_some_and(|n| n.eq_ignore_ascii_case(name))
                }
            } else {
                f.name.eq_ignore_ascii_case(simple)
            }
        })
        .map(|(i, _)| i)
        .collect::<Vec<_>>();
    match matches.as_slice() {
        [i] => Ok(*i),
        [] => Err(Error::validation(format!("unknown column '{name}'"))),
        _ => Err(Error::validation(format!("ambiguous column '{name}'"))),
    }
}
pub fn bind(expr: &Expr, schema: &Schema) -> Result<Expr> {
    bind_columns(expr, schema, &|name| {
        Ok(Expr::InputRef(column_index(name, schema)?))
    })
}
/// Preserve evaluation of versionless computed-column declarations stored in
/// historical plans. Query arithmetic is lowered explicitly into its wire IR.
pub(crate) fn bind_legacy(expr: &Expr, schema: &Schema) -> Result<Expr> {
    bind_columns_legacy(expr, schema, &|name| {
        Ok(Expr::InputRef(column_index(name, schema)?))
    })
}
pub(crate) fn bind_columns(
    expr: &Expr,
    schema: &Schema,
    resolve: &impl Fn(&str) -> Result<Expr>,
) -> Result<Expr> {
    let mut bound = bind_columns_legacy(expr, schema, resolve)?;
    query_integer_arithmetic(&mut bound, schema)?;
    Ok(bound)
}
fn query_integer_arithmetic(expr: &mut Expr, schema: &Schema) -> Result<()> {
    match expr {
        Expr::Binary { left, right, .. } => {
            query_integer_arithmetic(left, schema)?;
            query_integer_arithmetic(right, schema)?;
        }
        Expr::Unary { expr, .. } | Expr::Cast { expr, .. } | Expr::IsNull { expr, .. } => {
            query_integer_arithmetic(expr, schema)?
        }
        Expr::Call { args, .. } => {
            for arg in args {
                query_integer_arithmetic(arg, schema)?;
            }
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            query_integer_arithmetic(expr, schema)?;
            query_integer_arithmetic(low, schema)?;
            query_integer_arithmetic(high, schema)?;
        }
        Expr::InList { expr, list, .. } => {
            query_integer_arithmetic(expr, schema)?;
            for arg in list {
                query_integer_arithmetic(arg, schema)?;
            }
        }
        Expr::Case {
            branches,
            otherwise,
        } => {
            for (a, b) in branches {
                query_integer_arithmetic(a, schema)?;
                query_integer_arithmetic(b, schema)?;
            }
            query_integer_arithmetic(otherwise, schema)?;
        }
        _ => {}
    }
    let value = match expr {
        Expr::Cast {
            expr,
            data_type: LogicalType::Int32,
        } if matches!(
            expr.as_ref(),
            Expr::Binary {
                op: BinaryOp::Add
                    | BinaryOp::Subtract
                    | BinaryOp::Multiply
                    | BinaryOp::Divide
                    | BinaryOp::Modulo,
                ..
            }
        ) =>
        {
            Some((**expr).clone())
        }
        Expr::Unary {
            op: UnaryOp::Negate,
            ..
        } if infer(expr, schema)? == LogicalType::Int32 => Some(expr.clone()),
        _ => None,
    };
    if let Some(value) = value {
        let binary = |left, op, right| Expr::Binary {
            left: Box::new(left),
            op,
            right: Box::new(right),
        };
        let literal = |n| Expr::Literal(Value::Int(n));
        // INT operands and their product fit i64. Normalize into the signed
        // 32-bit range without a new opcode; historical Workers execute the
        // same expression while old checked-cast plans retain their meaning.
        let shifted = binary(value, BinaryOp::Add, literal(2147483648));
        let reduced = binary(shifted, BinaryOp::Modulo, literal(4294967296));
        let positive = binary(reduced, BinaryOp::Add, literal(4294967296));
        let wrapped = binary(positive, BinaryOp::Modulo, literal(4294967296));
        *expr = Expr::Cast {
            expr: Box::new(binary(wrapped, BinaryOp::Subtract, literal(2147483648))),
            data_type: LogicalType::Int32,
        };
    }
    Ok(())
}
/// Bind through an application-owned SQL namespace, then apply the same typed
/// coercions as ordinary schema binding. Namespace aliases never reach the IR.
pub(crate) fn bind_columns_legacy(
    expr: &Expr,
    schema: &Schema,
    resolve: &impl Fn(&str) -> Result<Expr>,
) -> Result<Expr> {
    if matches!(expr,Expr::Call{name,..} if name==DECIMAL_ARITHMETIC_V1) {
        return Err(Error::validation("reserved internal arithmetic function"));
    }
    let bound = match expr {
        Expr::Column(name) => resolve(name)?,
        Expr::Binary { left, op, right } => Expr::Binary {
            left: Box::new(bind_columns_legacy(left, schema, resolve)?),
            op: op.clone(),
            right: Box::new(bind_columns_legacy(right, schema, resolve)?),
        },
        Expr::Unary { op, expr } => Expr::Unary {
            op: op.clone(),
            expr: Box::new(bind_columns_legacy(expr, schema, resolve)?),
        },
        Expr::Call {
            name,
            args,
            distinct,
        } => Expr::Call {
            name: name.clone(),
            args: args
                .iter()
                .map(|e| bind_columns_legacy(e, schema, resolve))
                .collect::<Result<_>>()?,
            distinct: *distinct,
        },
        Expr::Cast { expr, data_type } => Expr::Cast {
            expr: Box::new(bind_columns_legacy(expr, schema, resolve)?),
            data_type: data_type.clone(),
        },
        Expr::IsNull { expr, negated } => Expr::IsNull {
            expr: Box::new(bind_columns_legacy(expr, schema, resolve)?),
            negated: *negated,
        },
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => Expr::Between {
            expr: Box::new(bind_columns_legacy(expr, schema, resolve)?),
            low: Box::new(bind_columns_legacy(low, schema, resolve)?),
            high: Box::new(bind_columns_legacy(high, schema, resolve)?),
            negated: *negated,
        },
        Expr::InList {
            expr,
            list,
            negated,
        } => Expr::InList {
            expr: Box::new(bind_columns_legacy(expr, schema, resolve)?),
            list: list
                .iter()
                .map(|e| bind_columns_legacy(e, schema, resolve))
                .collect::<Result<_>>()?,
            negated: *negated,
        },
        Expr::Case {
            branches,
            otherwise,
        } => Expr::Case {
            branches: branches
                .iter()
                .map(|(a, b)| {
                    Ok((
                        bind_columns_legacy(a, schema, resolve)?,
                        bind_columns_legacy(b, schema, resolve)?,
                    ))
                })
                .collect::<Result<_>>()?,
            otherwise: Box::new(bind_columns_legacy(otherwise, schema, resolve)?),
        },
        _ => expr.clone(),
    };
    coerce(bound, schema)
}
pub(crate) fn check_grouped(expr: &Expr, groups: &[Expr], inside: bool) -> Result<()> {
    if groups.contains(expr) {
        return Ok(());
    }
    match expr {
        Expr::InputRef(_) if !inside => Err(Error::validation(
            "nonaggregated column must occur in GROUP BY",
        )),
        Expr::Call { name, args, .. } => {
            let agg = matches!(name.as_str(), "SUM" | "COUNT" | "AVG" | "MIN" | "MAX");
            if inside && agg {
                return Err(Error::validation("nested aggregate is invalid"));
            }
            for a in args {
                check_grouped(a, groups, inside || agg)?;
            }
            Ok(())
        }
        Expr::Binary { left, right, .. } => {
            check_grouped(left, groups, inside)?;
            check_grouped(right, groups, inside)
        }
        Expr::Unary { expr, .. } | Expr::Cast { expr, .. } | Expr::IsNull { expr, .. } => {
            check_grouped(expr, groups, inside)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            check_grouped(expr, groups, inside)?;
            check_grouped(low, groups, inside)?;
            check_grouped(high, groups, inside)
        }
        Expr::InList { expr, list, .. } => {
            check_grouped(expr, groups, inside)?;
            for item in list {
                check_grouped(item, groups, inside)?;
            }
            Ok(())
        }
        Expr::Case {
            branches,
            otherwise,
        } => {
            for (a, b) in branches {
                check_grouped(a, groups, inside)?;
                check_grouped(b, groups, inside)?;
            }
            check_grouped(otherwise, groups, inside)
        }
        _ => Ok(()),
    }
}
fn untyped_null(expr: &Expr) -> bool {
    *expr == Expr::Literal(Value::Null)
}
fn numeric(ty: &LogicalType) -> bool {
    matches!(
        ty,
        LogicalType::Int32
            | LogicalType::Int64
            | LogicalType::Float64
            | LogicalType::Decimal { .. }
    )
}
fn integer(ty: &LogicalType) -> bool {
    matches!(ty, LogicalType::Int32 | LogicalType::Int64)
}
pub(crate) fn common_expression_type<'a>(
    expressions: impl IntoIterator<Item = &'a Expr>,
    schema: &Schema,
) -> Result<LogicalType> {
    let mut common = None;
    for expression in expressions {
        if untyped_null(expression) {
            continue;
        }
        let next = infer(expression, schema)?;
        common = Some(match common {
            None => next,
            Some(previous) => common_type(&previous, &next)?,
        });
    }
    common.ok_or_else(|| {
        Error::validation("cannot infer a type from only untyped NULLs; use CAST(NULL AS type)")
    })
}
fn require(
    expr: &Expr,
    schema: &Schema,
    predicate: impl FnOnce(&LogicalType) -> bool,
    message: &str,
) -> Result<()> {
    if !untyped_null(expr) && !predicate(&infer(expr, schema)?) {
        return Err(Error::validation(message));
    }
    Ok(())
}
fn arity(name: &str, args: &[Expr], min: usize, max: usize) -> Result<()> {
    if args.len() < min || args.len() > max {
        return Err(Error::validation(format!(
            "{name} requires {min}..={max} arguments"
        )));
    }
    Ok(())
}
fn validate_cast(expr: &Expr, target: &LogicalType, schema: &Schema) -> Result<()> {
    if let LogicalType::Decimal { precision, scale } = target
        && (!(1..=38).contains(precision) || *scale < 0 || *scale as u8 > *precision)
    {
        return Err(Error::validation("invalid DECIMAL precision or scale"));
    }
    if let LogicalType::Timestamp { precision, .. } = target
        && *precision > 3
    {
        return Err(Error::unsupported(
            "sub-millisecond timestamps are not implemented",
        ));
    }
    if untyped_null(expr) {
        return Ok(());
    }
    let source = infer(expr, schema)?;
    if let (
        LogicalType::Timestamp {
            local_timezone: a, ..
        },
        LogicalType::Timestamp {
            local_timezone: b, ..
        },
    ) = (&source, target)
        && a != b
    {
        return Err(Error::unsupported(
            "TIMESTAMP/TIMESTAMP_LTZ cast requires timezone-aware conversion",
        ));
    }
    if source == LogicalType::Float64 && matches!(target, LogicalType::Decimal { .. }) {
        return Err(Error::unsupported(
            "DOUBLE to DECIMAL cast is not implemented",
        ));
    }
    let supported = source == *target
        || numeric(&source) && numeric(target)
        || *target == LogicalType::Utf8
        || source == LogicalType::Utf8
            && matches!(target, LogicalType::Boolean | LogicalType::Timestamp { .. })
        || source == LogicalType::Utf8 && numeric(target)
        || matches!(
            (&source, target),
            (LogicalType::Timestamp { .. }, LogicalType::Timestamp { .. })
        );
    if !supported {
        return Err(Error::validation(format!(
            "cannot cast {source} to {target}"
        )));
    }
    Ok(())
}
pub fn infer(expr: &Expr, schema: &Schema) -> Result<LogicalType> {
    use LogicalType::*;
    Ok(match expr {
        Expr::InputRef(i) => schema
            .get(*i)
            .ok_or_else(|| Error::validation("input index out of range"))?
            .data_type
            .clone(),
        Expr::Column(n) => return Err(Error::validation(format!("unbound column {n}"))),
        Expr::Literal(value) => match value {
            Value::Null => return Err(Error::validation("untyped NULL requires a type context")),
            Value::String(_) => Utf8,
            Value::Boolean(_) => Boolean,
            Value::Int(v) => {
                if i32::try_from(*v).is_ok() {
                    Int32
                } else {
                    Int64
                }
            }
            Value::Float(_) => Float64,
            Value::Decimal(v, s) => Decimal {
                precision: (v.unsigned_abs().to_string().len() as u8)
                    .max((*s as u8).saturating_add(1))
                    .max(1),
                scale: *s,
            },
            Value::Timestamp(_) => Timestamp {
                precision: 3,
                local_timezone: false,
            },
        },
        Expr::Wildcard => {
            return Err(Error::validation(
                "wildcard only allowed as projection or COUNT(*)",
            ));
        }
        Expr::Binary { left, op, right } => match op {
            BinaryOp::And | BinaryOp::Or => {
                require(
                    left,
                    schema,
                    |t| *t == Boolean,
                    "AND/OR require boolean operands",
                )?;
                require(
                    right,
                    schema,
                    |t| *t == Boolean,
                    "AND/OR require boolean operands",
                )?;
                Boolean
            }
            BinaryOp::Eq
            | BinaryOp::NotEq
            | BinaryOp::Lt
            | BinaryOp::LtEq
            | BinaryOp::Gt
            | BinaryOp::GtEq => {
                common_expression_type([left.as_ref(), right.as_ref()], schema)?;
                Boolean
            }
            BinaryOp::Concat => {
                require(
                    left,
                    schema,
                    |t| *t == Utf8,
                    "concatenation requires strings",
                )?;
                require(
                    right,
                    schema,
                    |t| *t == Utf8,
                    "concatenation requires strings",
                )?;
                Utf8
            }
            _ => {
                let common = common_expression_type([left.as_ref(), right.as_ref()], schema)?;
                let a = if untyped_null(left) {
                    common.clone()
                } else {
                    infer(left, schema)?
                };
                let b = if untyped_null(right) {
                    common
                } else {
                    infer(right, schema)?
                };
                numeric_type(&a, &b, op)?
            }
        },
        Expr::Unary { op, expr } => match op {
            UnaryOp::Not => {
                require(
                    expr,
                    schema,
                    |t| *t == Boolean,
                    "NOT requires a boolean operand",
                )?;
                Boolean
            }
            UnaryOp::Negate => {
                let ty = if let Expr::Literal(Value::Int(value)) = expr.as_ref() {
                    if value
                        .checked_neg()
                        .is_some_and(|v| i32::try_from(v).is_ok())
                    {
                        Int32
                    } else {
                        infer(expr, schema)?
                    }
                } else {
                    infer(expr, schema)?
                };
                if !numeric(&ty) {
                    return Err(Error::validation("unary minus requires a numeric operand"));
                }
                ty
            }
        },
        Expr::Cast { expr, data_type } => {
            validate_cast(expr, data_type, schema)?;
            data_type.clone()
        }
        Expr::IsNull { expr, .. } => {
            if !untyped_null(expr) {
                infer(expr, schema)?;
            }
            Boolean
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            common_expression_type([expr.as_ref(), low.as_ref(), high.as_ref()], schema)?;
            Boolean
        }
        Expr::InList { expr, list, .. } => {
            if list.is_empty() {
                return Err(Error::validation("IN requires a nonempty list"));
            }
            common_expression_type(std::iter::once(expr.as_ref()).chain(list.iter()), schema)?;
            Boolean
        }
        Expr::Case {
            branches,
            otherwise,
        } => {
            if branches.is_empty() {
                return Err(Error::validation("CASE requires at least one WHEN"));
            }
            for (condition, _) in branches {
                require(
                    condition,
                    schema,
                    |t| *t == Boolean,
                    "CASE WHEN requires a boolean condition",
                )?;
            }
            common_expression_type(
                branches
                    .iter()
                    .map(|(_, value)| value)
                    .chain(std::iter::once(otherwise.as_ref())),
                schema,
            )?
        }
        Expr::Call {
            name,
            args,
            distinct,
        } => {
            let aggregate = matches!(name.as_str(), "COUNT" | "SUM" | "AVG" | "MIN" | "MAX");
            if *distinct && !aggregate {
                return Err(Error::validation(
                    "DISTINCT is only supported in aggregate functions",
                ));
            }
            match name.as_str() {
                DECIMAL_ARITHMETIC_V1 => {
                    arity(name, args, 5, 5)?;
                    if !matches!(&args[0],Expr::Literal(Value::String(op)) if matches!(op.as_str(),"add"|"subtract"|"multiply"|"divide"|"modulo"))
                    {
                        return Err(Error::validation("invalid internal decimal operator"));
                    }
                    let (Expr::Literal(Value::Int(p)), Expr::Literal(Value::Int(s))) =
                        (&args[1], &args[2])
                    else {
                        return Err(Error::validation("invalid internal decimal type"));
                    };
                    if !(1..=38).contains(p) || *s < 0 || s > p {
                        return Err(Error::validation("invalid internal decimal precision"));
                    }
                    for arg in &args[3..] {
                        require(
                            arg,
                            schema,
                            |t| numeric(t) && *t != Float64,
                            "exact decimal operands required",
                        )?;
                    }
                    Decimal {
                        precision: *p as u8,
                        scale: *s as i8,
                    }
                }
                "COUNT" => {
                    arity(name, args, 1, 1)?;
                    if args[0] == Expr::Wildcard {
                        if *distinct {
                            return Err(Error::validation("COUNT(DISTINCT *) is invalid"));
                        }
                    } else if !untyped_null(&args[0]) {
                        infer(&args[0], schema)?;
                    }
                    Int64
                }
                "SUM" | "AVG" | "MIN" | "MAX" => {
                    arity(name, args, 1, 1)?;
                    let ty = infer(&args[0], schema)?;
                    match (name.as_str(), ty) {
                        ("SUM", Decimal { scale, .. }) => Decimal {
                            precision: 38,
                            scale,
                        },
                        ("SUM", Int32 | Int64) => Int64,
                        ("AVG", Decimal { scale, .. }) => Decimal {
                            precision: 38,
                            scale: scale.max(6),
                        },
                        ("AVG", Int32 | Int64 | Float64) => Float64,
                        ("SUM", Float64) => Float64,
                        ("MIN" | "MAX", t) => t,
                        _ => {
                            return Err(Error::validation(format!(
                                "{name} requires numeric input"
                            )));
                        }
                    }
                }
                "COALESCE" => {
                    arity(name, args, 1, usize::MAX)?;
                    common_expression_type(args, schema)?
                }
                "NULLIF" => {
                    arity(name, args, 2, 2)?;
                    let first = infer(&args[0], schema)?;
                    common_expression_type(args, schema)?;
                    first
                }
                "ABS" => {
                    arity(name, args, 1, 1)?;
                    let ty = infer(&args[0], schema)?;
                    if !numeric(&ty) {
                        return Err(Error::validation("ABS requires numeric input"));
                    }
                    ty
                }
                "UPPER" | "LOWER" | "CHAR_LENGTH" | "LENGTH" => {
                    arity(name, args, 1, 1)?;
                    require(
                        &args[0],
                        schema,
                        |t| *t == Utf8,
                        "string function requires character input",
                    )?;
                    if matches!(name.as_str(), "CHAR_LENGTH" | "LENGTH") {
                        Int32
                    } else {
                        Utf8
                    }
                }
                "CONCAT" => {
                    arity(name, args, 1, usize::MAX)?;
                    for arg in args {
                        require(arg, schema, |t| *t == Utf8, "CONCAT requires strings")?;
                    }
                    Utf8
                }
                "SUBSTRING" => {
                    arity(name, args, 2, 3)?;
                    require(
                        &args[0],
                        schema,
                        |t| *t == Utf8,
                        "SUBSTRING requires character input",
                    )?;
                    for arg in &args[1..] {
                        require(arg, schema, integer, "SUBSTRING positions require integers")?;
                    }
                    Utf8
                }
                "TO_TIMESTAMP" => {
                    arity(name, args, 1, 1)?;
                    require(
                        &args[0],
                        schema,
                        |t| *t == Utf8,
                        "TO_TIMESTAMP requires a string",
                    )?;
                    Timestamp {
                        precision: 3,
                        local_timezone: false,
                    }
                }
                "TO_TIMESTAMP_LTZ" => {
                    arity(name, args, 2, 2)?;
                    require(
                        &args[0],
                        schema,
                        integer,
                        "TO_TIMESTAMP_LTZ requires integer epoch",
                    )?;
                    if !matches!(&args[1], Expr::Literal(Value::Int(0 | 3))) {
                        return Err(Error::validation(
                            "TO_TIMESTAMP_LTZ precision must be literal 0 or 3",
                        ));
                    }
                    Timestamp {
                        precision: 3,
                        local_timezone: true,
                    }
                }
                _ => {
                    return Err(Error::unsupported(format!(
                        "function '{name}' is not implemented"
                    )));
                }
            }
        }
    })
}
fn implicit_cast(expr: Expr, ty: &LogicalType, schema: &Schema) -> Result<Expr> {
    if !untyped_null(&expr) {
        let source = infer(&expr, schema)?;
        if source == *ty {
            return Ok(expr);
        }
        let timestamp_widening = matches!((&source,ty),(LogicalType::Timestamp{local_timezone:a,..},LogicalType::Timestamp{local_timezone:b,..}) if a==b);
        if (!numeric(&source) || !numeric(ty)) && !timestamp_widening {
            return Err(Error::validation(format!(
                "cannot implicitly cast {source} to {ty}"
            )));
        }
    }
    Ok(Expr::Cast {
        expr: Box::new(expr),
        data_type: ty.clone(),
    })
}
fn coerce(expr: Expr, schema: &Schema) -> Result<Expr> {
    let result = match expr {
        Expr::Call {
            name,
            args,
            distinct,
        } if name == "AVG"
            && args.len() == 1
            && matches!(infer(&args[0], schema)?, LogicalType::Decimal { .. }) =>
        {
            // Flink Decimal AVG rounds to its declared scale. The frozen
            // unlowered accumulator uses legacy truncation; new queries use
            // the existing exact decimal opcode, also available on old Workers.
            let LogicalType::Decimal { scale, .. } = infer(&args[0], schema)? else {
                unreachable!()
            };
            Expr::Call {
                name: DECIMAL_ARITHMETIC_V1.into(),
                args: vec![
                    Expr::Literal(Value::String("divide".into())),
                    Expr::Literal(Value::Int(38)),
                    Expr::Literal(Value::Int(i64::from(scale.max(6)))),
                    Expr::Call {
                        name: "SUM".into(),
                        args: args.clone(),
                        distinct,
                    },
                    Expr::Call {
                        name: "COUNT".into(),
                        args,
                        distinct,
                    },
                ],
                distinct: false,
            }
        }
        Expr::Call {
            name,
            args,
            distinct,
        } if name == "AVG"
            && args.len() == 1
            && matches!(
                infer(&args[0], schema)?,
                LogicalType::Int32 | LogicalType::Int64
            ) =>
        {
            // New SQL integer AVG uses the existing exact decimal operators.
            // Keep frozen, unlowered AVG plans on their original interpretation.
            // Decimal sum fits i32/i64 values times an i64 row count. Reproduce
            // Flink's signed 64-bit sum wrap before division, then remove the
            // remainder so decimal rounding cannot change integer truncation.
            let result_type = infer(&args[0], schema)?;
            let sum = Expr::Call {
                name: "SUM".into(),
                args: vec![Expr::Cast {
                    expr: Box::new(args[0].clone()),
                    data_type: LogicalType::Decimal {
                        precision: 38,
                        scale: 0,
                    },
                }],
                distinct,
            };
            let count = Expr::Call {
                name: "COUNT".into(),
                args: args.clone(),
                distinct,
            };
            let binary = |a: Expr, op: BinaryOp, b: Expr| {
                coerce(
                    Expr::Binary {
                        left: Box::new(a),
                        op,
                        right: Box::new(b),
                    },
                    schema,
                )
            };
            let constant = |n: i128| Expr::Literal(Value::Decimal(n, 0));
            let half = 1i128 << 63;
            let modulus = 1i128 << 64;
            let shifted = binary(sum, BinaryOp::Add, constant(half))?;
            let remainder = binary(shifted, BinaryOp::Modulo, constant(modulus))?;
            let positive = binary(remainder, BinaryOp::Add, constant(modulus))?;
            let remainder = binary(positive, BinaryOp::Modulo, constant(modulus))?;
            let wrapped = binary(remainder, BinaryOp::Subtract, constant(half))?;
            let remainder = binary(wrapped.clone(), BinaryOp::Modulo, count.clone())?;
            let integral = binary(wrapped, BinaryOp::Subtract, remainder)?;
            Expr::Cast {
                expr: Box::new(binary(integral, BinaryOp::Divide, count)?),
                data_type: result_type,
            }
        }
        Expr::Call {
            name,
            args,
            distinct,
        } if name == "SUM" && args.len() == 1 && infer(&args[0], schema)? == LogicalType::Int32 => {
            // New SQL SUM(INT) keeps its signed 32-bit result and wrapping
            // semantics. Use existing exact decimal and integer operators so
            // frozen unlowered SUM kernels retain their legacy interpretation.
            // i32 * u64 row count fits DECIMAL(38,0), including negative sums.
            let sum = Expr::Call {
                name,
                args: vec![Expr::Cast {
                    expr: Box::new(args[0].clone()),
                    data_type: LogicalType::Decimal {
                        precision: 38,
                        scale: 0,
                    },
                }],
                distinct,
            };
            let binary = |left: Expr, op: BinaryOp, right: i64| {
                coerce(
                    Expr::Binary {
                        left: Box::new(left),
                        op,
                        right: Box::new(Expr::Literal(Value::Int(right))),
                    },
                    schema,
                )
            };
            let shifted = binary(sum, BinaryOp::Add, 2_147_483_648)?;
            let modulus = binary(shifted, BinaryOp::Modulo, 4_294_967_296)?;
            let positive = binary(modulus, BinaryOp::Add, 4_294_967_296)?;
            let modulus = binary(positive, BinaryOp::Modulo, 4_294_967_296)?;
            Expr::Cast {
                expr: Box::new(binary(modulus, BinaryOp::Subtract, 2_147_483_648)?),
                data_type: LogicalType::Int32,
            }
        }
        Expr::Call {
            name,
            args,
            distinct,
        } if name == "NULLIF" => {
            let original = Expr::Call {
                name,
                args,
                distinct,
            };
            let first = infer(&original, schema)?;
            let Expr::Call { mut args, .. } = original else {
                unreachable!()
            };
            let common = common_expression_type(&args, schema)?;
            let right = args.pop().unwrap();
            let left = args.pop().unwrap();
            Expr::Case {
                branches: vec![(
                    Expr::Binary {
                        left: Box::new(implicit_cast(left.clone(), &common, schema)?),
                        op: BinaryOp::Eq,
                        right: Box::new(implicit_cast(right, &common, schema)?),
                    },
                    Expr::Cast {
                        expr: Box::new(Expr::Literal(Value::Null)),
                        data_type: first,
                    },
                )],
                otherwise: Box::new(left),
            }
        }
        Expr::Case {
            branches,
            otherwise,
        } => {
            let ty = common_expression_type(
                branches
                    .iter()
                    .map(|(_, v)| v)
                    .chain(std::iter::once(otherwise.as_ref())),
                schema,
            )?;
            let branches = branches
                .into_iter()
                .map(|(c, v)| {
                    Ok((
                        implicit_cast(c, &LogicalType::Boolean, schema)?,
                        implicit_cast(v, &ty, schema)?,
                    ))
                })
                .collect::<Result<_>>()?;
            Expr::Case {
                branches,
                otherwise: Box::new(implicit_cast(*otherwise, &ty, schema)?),
            }
        }
        Expr::Call {
            name,
            args,
            distinct,
        } if name == "COALESCE" => {
            let ty = common_expression_type(&args, schema)?;
            Expr::Call {
                name,
                args: args
                    .into_iter()
                    .map(|a| implicit_cast(a, &ty, schema))
                    .collect::<Result<_>>()?,
                distinct,
            }
        }
        Expr::Binary { left, op, right } => {
            let comparison = matches!(
                op,
                BinaryOp::Eq
                    | BinaryOp::NotEq
                    | BinaryOp::Lt
                    | BinaryOp::LtEq
                    | BinaryOp::Gt
                    | BinaryOp::GtEq
            );
            let ty = if matches!(op, BinaryOp::And | BinaryOp::Or) {
                LogicalType::Boolean
            } else if op == BinaryOp::Concat {
                LogicalType::Utf8
            } else {
                common_expression_type([left.as_ref(), right.as_ref()], schema)?
            };
            if comparison || matches!(op, BinaryOp::And | BinaryOp::Or | BinaryOp::Concat) {
                Expr::Binary {
                    left: Box::new(implicit_cast(*left, &ty, schema)?),
                    op,
                    right: Box::new(implicit_cast(*right, &ty, schema)?),
                }
            } else {
                let left = if untyped_null(&left) {
                    implicit_cast(*left, &ty, schema)?
                } else {
                    *left
                };
                let right = if untyped_null(&right) {
                    implicit_cast(*right, &ty, schema)?
                } else {
                    *right
                };
                let binary = Expr::Binary {
                    left: Box::new(left),
                    op,
                    right: Box::new(right),
                };
                let data_type = infer(&binary, schema)?;
                if let LogicalType::Decimal { precision, scale } = data_type {
                    let Expr::Binary { left, op, right } = binary else {
                        unreachable!()
                    };
                    let operation = match op {
                        BinaryOp::Add => "add",
                        BinaryOp::Subtract => "subtract",
                        BinaryOp::Multiply => "multiply",
                        BinaryOp::Divide => "divide",
                        BinaryOp::Modulo => "modulo",
                        _ => unreachable!(),
                    };
                    Expr::Call {
                        name: DECIMAL_ARITHMETIC_V1.into(),
                        args: vec![
                            Expr::Literal(Value::String(operation.into())),
                            Expr::Literal(Value::Int(precision as i64)),
                            Expr::Literal(Value::Int(scale as i64)),
                            *left,
                            *right,
                        ],
                        distinct: false,
                    }
                } else {
                    Expr::Cast {
                        expr: Box::new(binary),
                        data_type,
                    }
                }
            }
        }
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let ty = common_expression_type([expr.as_ref(), low.as_ref(), high.as_ref()], schema)?;
            Expr::Between {
                expr: Box::new(implicit_cast(*expr, &ty, schema)?),
                low: Box::new(implicit_cast(*low, &ty, schema)?),
                high: Box::new(implicit_cast(*high, &ty, schema)?),
                negated,
            }
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let ty =
                common_expression_type(std::iter::once(expr.as_ref()).chain(list.iter()), schema)?;
            Expr::InList {
                expr: Box::new(implicit_cast(*expr, &ty, schema)?),
                list: list
                    .into_iter()
                    .map(|a| implicit_cast(a, &ty, schema))
                    .collect::<Result<_>>()?,
                negated,
            }
        }
        other => other,
    };
    if !matches!(&result, Expr::Literal(Value::Null) | Expr::Wildcard) {
        infer(&result, schema)?;
    }
    Ok(result)
}
fn numeric_type(a: &LogicalType, b: &LogicalType, op: &BinaryOp) -> Result<LogicalType> {
    use LogicalType::*;
    if !numeric(a) || !numeric(b) {
        return Err(Error::validation("arithmetic requires numeric operands"));
    }
    if matches!(a, Float64) || matches!(b, Float64) {
        return Ok(Float64);
    }
    let dec = |t: &LogicalType| match t {
        Int32 => Some((10_i16, 0_i16)),
        Int64 => Some((19, 0)),
        Decimal { precision, scale } => Some((*precision as i16, *scale as i16)),
        _ => None,
    };
    let (Some((pa, sa)), Some((pb, sb))) = (dec(a), dec(b)) else {
        return Err(Error::validation("arithmetic requires numeric operands"));
    };
    if !matches!(a, Decimal { .. }) && !matches!(b, Decimal { .. }) {
        return Ok(if matches!(a, Int64) || matches!(b, Int64) {
            Int64
        } else {
            Int32
        });
    }
    let (p, s) = match op {
        BinaryOp::Multiply => (pa + pb + 1, sa + sb),
        BinaryOp::Divide => {
            let s = 6.max(sa + pb + 1);
            (pa - sa + sb + s, s)
        }
        BinaryOp::Modulo => ((pa - sa).min(pb - sb) + sa.max(sb), sa.max(sb)),
        _ => (1 + (pa - sa).max(pb - sb) + sa.max(sb), sa.max(sb)),
    };
    let scale = if p > 38 {
        (s - (p - 38)).max(s.min(6))
    } else {
        s
    };
    Ok(Decimal {
        precision: p.min(38) as u8,
        scale: scale.min(38) as i8,
    })
}

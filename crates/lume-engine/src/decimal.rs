//! Bounded exact intermediates for DECIMAL(1..38); no floating-point conversion.
use lume_core::*;
use num_bigint::BigInt;

fn power(scale: u32) -> BigInt {
    BigInt::from(10).pow(scale)
}
fn rounded(numerator: BigInt, denominator: BigInt) -> Result<BigInt> {
    if denominator == BigInt::from(0) {
        return Err(Error::validation("decimal division by zero"));
    }
    let quotient = &numerator / &denominator;
    let remainder = &numerator % &denominator;
    Ok(if remainder.magnitude() << 1 >= *denominator.magnitude() {
        quotient
            + if numerator.sign() == denominator.sign() {
                1
            } else {
                -1
            }
    } else {
        quotient
    })
}
fn scaled(raw: BigInt, from: u32, to: u32) -> Result<BigInt> {
    if to >= from {
        Ok(raw * power(to - from))
    } else {
        rounded(raw, power(from - to))
    }
}
fn divided(numerator: BigInt, denominator: BigInt) -> Result<BigInt> {
    if numerator == BigInt::from(0) {
        return rounded(numerator, denominator);
    }
    if denominator == BigInt::from(0) {
        return Err(Error::validation("decimal division by zero"));
    }
    // Flink 2.0 first divides at 38 significant digits, then rounds to the
    // declared scale. Preserve that order, including possible double rounding.
    let mut exponent = numerator.magnitude().to_str_radix(10).len() as i32
        - denominator.magnitude().to_str_radix(10).len() as i32;
    let below = if exponent >= 0 {
        numerator.magnitude() < &(denominator.magnitude() * power(exponent as u32).magnitude())
    } else {
        &(numerator.magnitude() * power((-exponent) as u32).magnitude()) < denominator.magnitude()
    };
    if below {
        exponent -= 1;
    }
    if exponent >= 38 {
        return Err(Error::validation("DECIMAL overflow"));
    }
    let shift = (37 - exponent) as u32;
    let significant = rounded(numerator * power(shift), denominator)?;
    rounded(significant, power(shift))
}
pub fn evaluate(a: Value, op: &BinaryOp, b: Value, precision: u8, scale: i8) -> Result<Value> {
    if a.is_null() || b.is_null() {
        return Ok(Value::Null);
    }
    if !(1..=38).contains(&precision) || scale < 0 || scale as u8 > precision {
        return Err(Error::validation("invalid DECIMAL result type"));
    }
    fn exact(value: Value) -> Result<(BigInt, u32)> {
        match value {
            Value::Int(v) => Ok((v.into(), 0)),
            Value::Decimal(v, s) if (0..=38).contains(&s) => Ok((v.into(), s as u32)),
            _ => Err(Error::validation(
                "DECIMAL operation requires exact numeric operands",
            )),
        }
    }
    let (a, sa) = exact(a)?;
    let (b, sb) = exact(b)?;
    let target = scale as u32;
    let raw = match op {
        BinaryOp::Multiply => scaled(a * b, sa + sb, target)?,
        BinaryOp::Divide => divided(a * power(sb + target), b * power(sa))?,
        BinaryOp::Add | BinaryOp::Subtract | BinaryOp::Modulo => {
            let common = sa.max(sb);
            let a = a * power(common - sa);
            let b = b * power(common - sb);
            let value = match op {
                BinaryOp::Add => a + b,
                BinaryOp::Subtract => a - b,
                _ => {
                    if b == BigInt::from(0) {
                        return Err(Error::validation("decimal modulo by zero"));
                    }
                    a % b
                }
            };
            scaled(value, common, target)?
        }
        _ => return Err(Error::validation("invalid DECIMAL arithmetic operator")),
    };
    if raw.magnitude().to_str_radix(10).len() > precision as usize {
        return Err(Error::validation("DECIMAL overflow"));
    }
    let value = i128::try_from(raw).map_err(|_| Error::validation("DECIMAL overflow"))?;
    Ok(Value::Decimal(value, scale))
}

/// Exact aggregate average before fitting the declared Decimal output.
pub(crate) fn average(
    sum: BigInt,
    count: u64,
    from: i8,
    precision: u8,
    scale: i8,
) -> Result<Value> {
    if count == 0 {
        return Ok(Value::Null);
    }
    let numerator = sum * power(scale as u32);
    let denominator = BigInt::from(count) * power(from as u32);
    let raw = divided(numerator, denominator)?;
    if raw.magnitude().to_str_radix(10).len() > precision as usize {
        return Err(Error::validation("DECIMAL average overflow"));
    }
    Ok(Value::Decimal(
        i128::try_from(raw).map_err(|_| Error::validation("DECIMAL average overflow"))?,
        scale,
    ))
}

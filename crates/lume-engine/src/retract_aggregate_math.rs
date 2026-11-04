//! Bounded accumulators over a deterministic page scan of value multiplicities.
use lume_core::*;
use num_bigint::BigInt;

pub(crate) struct Accumulator {
    count: u64,
    exact: BigInt,
    float: f64,
    extreme: Value,
}
impl Default for Accumulator {
    fn default() -> Self {
        Self {
            count: 0,
            exact: BigInt::from(0),
            float: 0.0,
            extreme: Value::Null,
        }
    }
}
impl Accumulator {
    pub fn add(&mut self, call: &Expr, value: Value, multiplicity: u64) -> Result<()> {
        let Expr::Call { name, distinct, .. } = call else {
            return Err(Error::validation("expected aggregate call"));
        };
        let weight = if *distinct { 1 } else { multiplicity };
        self.count = self
            .count
            .checked_add(weight)
            .ok_or_else(|| Error::validation("aggregate count overflow"))?;
        match name.as_str() {
            "SUM" | "AVG" => match value {
                Value::Int(n) => self.exact += BigInt::from(n) * BigInt::from(weight),
                Value::Decimal(n, _) => self.exact += BigInt::from(n) * BigInt::from(weight),
                Value::Float(n) => {
                    self.float += n * weight as f64;
                }
                _ => return Err(Error::validation("SUM/AVG require numeric state values")),
            },
            "MIN" | "MAX" => {
                if self.extreme.is_null()
                    || value
                        .sql_cmp(&self.extreme)
                        .is_some_and(|c| if name == "MIN" { c.is_lt() } else { c.is_gt() })
                {
                    self.extreme = value;
                }
            }
            "COUNT" => {}
            _ => return Err(Error::unsupported("unsupported retractable aggregate")),
        }
        Ok(())
    }
    pub fn finish(&self, call: &Expr, schema: &Schema) -> Result<Value> {
        let Expr::Call { name, args, .. } = call else {
            return Err(Error::validation("expected aggregate call"));
        };
        if name == "COUNT" {
            return Ok(Value::Int(
                i64::try_from(self.count).map_err(|_| Error::validation("COUNT exceeds BIGINT"))?,
            ));
        }
        if self.count == 0 {
            return Ok(Value::Null);
        }
        if name == "MIN" || name == "MAX" {
            return Ok(self.extreme.clone());
        }
        let input = lume_application::infer(&args[0], schema)?;
        Ok(match input {
            LogicalType::Int32 | LogicalType::Int64 => {
                let half = BigInt::from(1u64) << 63usize;
                let modulus = &half << 1usize;
                let sum = (((&self.exact + &half) % &modulus) + &modulus) % &modulus - &half;
                let sum = i64::try_from(sum)
                    .map_err(|_| Error::validation("integer aggregate overflow"))?;
                if name == "AVG" {
                    Value::Float(sum as f64 / self.count as f64)
                } else {
                    Value::Int(sum)
                }
            }
            LogicalType::Decimal { scale, .. } => {
                if name == "AVG" {
                    let LogicalType::Decimal {
                        precision,
                        scale: out,
                    } = lume_application::infer(call, schema)?
                    else {
                        unreachable!()
                    };
                    return crate::decimal::average(
                        self.exact.clone(),
                        self.count,
                        scale,
                        precision,
                        out,
                    );
                }
                let raw = i128::try_from(self.exact.clone())
                    .map_err(|_| Error::validation("DECIMAL sum overflow"))?;
                if raw.unsigned_abs() >= 10u128.pow(38) {
                    return Err(Error::validation("DECIMAL sum overflow"));
                }
                Value::Decimal(raw, scale)
            }
            LogicalType::Float64 => {
                let value = if name == "AVG" {
                    self.float / self.count as f64
                } else {
                    self.float
                };
                if !value.is_finite() {
                    return Err(Error::validation("non-finite DOUBLE aggregate result"));
                }
                Value::Float(value)
            }
            _ => return Err(Error::validation("invalid numeric aggregate input")),
        })
    }
}

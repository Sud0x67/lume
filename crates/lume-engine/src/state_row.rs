//! Strict typed state rows; invalid values must never be converted to NULL.
use lume_core::*;
pub(crate) fn validate_row(row: &[Value], schema: &Schema) -> Result<()> {
    validate(row, schema, false)
}
/// Transport preserves Arrow floating point payloads; state kernels keep their
/// stricter finite-number policy at their own input boundary.
pub(crate) fn validate_arrow_row(row: &[Value], schema: &Schema) -> Result<()> {
    validate(row, schema, true)
}
fn validate(row: &[Value], schema: &Schema, allow_nonfinite: bool) -> Result<()> {
    if row.len() != schema.len()
        || row
            .iter()
            .zip(schema)
            .any(|(value, field)| !match (value, &field.data_type) {
                (Value::Null, _) => field.nullable,
                (Value::Boolean(_), LogicalType::Boolean) => true,
                (Value::Int(n), LogicalType::Int32) => i32::try_from(*n).is_ok(),
                (Value::Int(_), LogicalType::Int64) => true,
                (Value::Float(v), LogicalType::Float64) => allow_nonfinite || v.is_finite(),
                (Value::Decimal(n, s), LogicalType::Decimal { precision, scale }) => {
                    s == scale
                        && 10u128
                            .checked_pow(u32::from(*precision))
                            .is_some_and(|limit| n.unsigned_abs() < limit)
                }
                (Value::String(_), LogicalType::Utf8)
                | (Value::Timestamp(_), LogicalType::Timestamp { .. }) => true,
                _ => false,
            })
    {
        return Err(Error::validation(if allow_nonfinite {
            "Arrow row disagrees with its typed schema"
        } else {
            "stream Join row disagrees with its typed port (including finite DOUBLE, nullability, width and Decimal scale)"
        }));
    }
    Ok(())
}

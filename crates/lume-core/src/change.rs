//! Relational changes are domain data; transports encode them at their boundary.
use crate::Value;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowOp {
    Insert,
    UpdateBefore,
    UpdateAfter,
    Delete,
}
impl RowOp {
    pub fn is_add(self) -> bool {
        matches!(self, Self::Insert | Self::UpdateAfter)
    }
}
#[derive(Clone, Debug)]
pub struct Change {
    pub op: RowOp,
    pub row: Vec<Value>,
}

/// Retractions prefer the original payload; SQL numeric equality alone can
/// collapse signed zero before a downstream representation-sensitive function.
pub fn same_row_payload(a: &[Value], b: &[Value]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|(a, b)| match (a, b) {
            (Value::Float(a), Value::Float(b)) => a.to_bits() == b.to_bits(),
            (a, b) => a == b,
        })
}

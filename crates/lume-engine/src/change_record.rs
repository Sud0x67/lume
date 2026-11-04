//! Versioned, lossless RowOp log record shared by task profiles.
use crate::wire::v1;
use lume_core::*;
use serde::{Deserialize, Serialize};
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChangeRecord {
    pub version: u32,
    pub op: String,
    pub values: Vec<v1::Value>,
}
impl ChangeRecord {
    pub fn from_change(c: &Change) -> Self {
        Self {
            version: 1,
            op: match c.op {
                RowOp::Insert => "+I",
                RowOp::UpdateBefore => "-U",
                RowOp::UpdateAfter => "+U",
                RowOp::Delete => "-D",
            }
            .into(),
            values: c.row.iter().map(Into::into).collect(),
        }
    }
    pub fn decode(self) -> Result<Change> {
        if self.version != 1 {
            return Err(Error::unsupported("unknown native change record version"));
        }
        Ok(Change {
            op: match self.op.as_str() {
                "+I" => RowOp::Insert,
                "-U" => RowOp::UpdateBefore,
                "+U" => RowOp::UpdateAfter,
                "-D" => RowOp::Delete,
                _ => return Err(Error::validation("unknown native RowOp")),
            },
            row: self.values.into_iter().map(Into::into).collect(),
        })
    }
}

//! Versioned order-independent row balance for cross-operator cut validation.
use crate::{columnar::arrow_error, wire::v1};
use lume_core::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChangeTally {
    pub added: u64,
    pub removed: u64,
    pub fingerprint: [u64; 4],
}
pub(crate) fn row_key(row: &[Value]) -> Result<Vec<u8>> {
    let normalized = row
        .iter()
        .map(|v| match v {
            Value::Float(n) if *n == 0.0 => v1::Value::from(&Value::Float(0.0)),
            v => v1::Value::from(v),
        })
        .collect::<Vec<_>>();
    serde_json::to_vec(&normalized).map_err(arrow_error)
}
impl ChangeTally {
    pub(crate) fn merge(&mut self, other: &Self) -> Result<()> {
        other.live()?;
        self.added = self
            .added
            .checked_add(other.added)
            .ok_or_else(|| Error::validation("change merge overflow"))?;
        self.removed = self
            .removed
            .checked_add(other.removed)
            .ok_or_else(|| Error::validation("change merge overflow"))?;
        for (a, b) in self.fingerprint.iter_mut().zip(other.fingerprint) {
            *a = a.wrapping_add(b);
        }
        self.live()?;
        Ok(())
    }
    pub fn live(&self) -> Result<u64> {
        self.added
            .checked_sub(self.removed)
            .ok_or_else(|| Error::validation("change balance has negative cardinality"))
    }
    pub fn total(&self) -> Result<u64> {
        self.added
            .checked_add(self.removed)
            .ok_or_else(|| Error::validation("change count overflow"))
    }
    pub(crate) fn observe(&mut self, change: &Change) -> Result<()> {
        self.record(change.op.is_add(), &change.row, 1)
    }
    pub(crate) fn record(&mut self, add: bool, row: &[Value], count: u64) -> Result<()> {
        let slot = if add {
            &mut self.added
        } else {
            &mut self.removed
        };
        *slot = slot
            .checked_add(count)
            .ok_or_else(|| Error::validation("change counter overflow"))?;
        self.live()?;
        let hash = Sha256::digest(row_key(row)?);
        for (i, v) in self.fingerprint.iter_mut().enumerate() {
            let part =
                u64::from_le_bytes(hash[i * 8..i * 8 + 8].try_into().unwrap()).wrapping_mul(count);
            *v = if add {
                v.wrapping_add(part)
            } else {
                v.wrapping_sub(part)
            };
        }
        Ok(())
    }
    pub(crate) fn same_live(&self, other: &Self) -> Result<bool> {
        Ok(self.live()? == other.live()? && self.fingerprint == other.fingerprint)
    }
}

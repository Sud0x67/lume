//! Versioned stable routing, independent of Arrow, transport and persistence.
use crate::*;
/// Whole projected-row identity follows the same typed/bitwise equality as the
/// existing DISTINCT sorter. Empty rows are valid and route to one partition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DistinctPartitioning {
    pub partitions: u16,
    pub version: u32,
}
impl DistinctPartitioning {
    pub fn partition(&self, row: &[Value]) -> Result<usize> {
        if self.version != 1 || !(2..=32).contains(&self.partitions) {
            return Err(Error::validation(
                "DISTINCT routing requires v1 and 2..32 partitions",
            ));
        }
        let mut hash = 0xcbf29ce484222325u64;
        let mut add = |bytes: &[u8]| {
            for byte in bytes {
                hash ^= u64::from(*byte);
                hash = hash.wrapping_mul(0x100000001b3);
            }
        };
        add(b"lume-distinct-v1");
        for value in row {
            let key = value.key();
            add(&(key.len() as u64).to_le_bytes());
            add(key.as_bytes());
        }
        Ok((hash % u64::from(self.partitions)) as usize)
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HashPartitioning {
    pub partitions: u16,
    pub keys: Vec<usize>,
    pub version: u32,
}
impl HashPartitioning {
    pub fn validate(&self, schema: &Schema) -> Result<()> {
        if self.version != 1
            || !(2..=32).contains(&self.partitions)
            || self.keys.is_empty()
            || self.keys.len() > schema.len()
        {
            return Err(Error::validation(
                "hash routing requires v1, 2..32 partitions and source keys",
            ));
        }
        let mut seen = std::collections::BTreeSet::new();
        if self
            .keys
            .iter()
            .any(|key| *key >= schema.len() || !seen.insert(*key))
        {
            return Err(Error::validation(
                "hash routing key is missing or duplicated",
            ));
        }
        Ok(())
    }
    /// FNV-1a over length-delimited, typed Value::key encodings. This deliberately
    /// follows current grouping identity (including float bit patterns), rather
    /// than inventing a different equality relation for the exchange.
    pub fn partition(&self, values: &[Value]) -> Result<usize> {
        if self.version != 1
            || !(2..=32).contains(&self.partitions)
            || self.keys.is_empty()
            || values.len() != self.keys.len()
        {
            return Err(Error::validation(
                "invalid routing version, count or key width",
            ));
        }
        let mut hash = 0xcbf29ce484222325u64;
        let mut add = |bytes: &[u8]| {
            for byte in bytes {
                hash ^= u64::from(*byte);
                hash = hash.wrapping_mul(0x100000001b3);
            }
        };
        add(b"lume-hash-v1");
        for value in values {
            let key = value.key();
            add(&(key.len() as u64).to_le_bytes());
            add(key.as_bytes());
        }
        Ok((hash % u64::from(self.partitions)) as usize)
    }
}

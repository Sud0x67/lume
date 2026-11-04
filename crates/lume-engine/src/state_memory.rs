//! Bounded ordered in-memory implementation of the opaque state port.
use lume_application::*;
use lume_core::*;
use std::{collections::BTreeMap, ops::Bound};
pub(crate) struct Memory {
    data: BTreeMap<Vec<u8>, Vec<u8>>,
    bytes: usize,
    limit: usize,
}
impl Memory {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            data: BTreeMap::new(),
            bytes: 0,
            limit,
        }
    }
}
impl KeyValueState for Memory {
    fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.data.get(key).cloned())
    }
    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        let size = key.len() + value.len();
        if size > self.limit / 8 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "stream Join entry exceeds per-entry budget",
            ));
        }
        let old = self.data.get(key).map_or(0, |v| key.len() + v.len() + 64);
        let next = self.bytes.saturating_sub(old).saturating_add(size + 64);
        if next > self.limit {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "stream Join state exceeds memory budget; configure the disk backend",
            ));
        }
        self.data.insert(key.to_vec(), value.to_vec());
        self.bytes = next;
        Ok(())
    }
    fn remove(&mut self, key: &[u8]) -> Result<()> {
        if let Some(v) = self.data.remove(key) {
            self.bytes -= key.len() + v.len() + 64;
        }
        Ok(())
    }
    fn scan(
        &mut self,
        prefix: &[u8],
        after: Option<&[u8]>,
        entries: usize,
        bytes: usize,
    ) -> Result<StatePage> {
        let mut page = StatePage::default();
        let mut used = 0;
        let lower = after.map_or(Bound::Included(prefix), Bound::Excluded);
        for (key, value) in self.data.range::<[u8], _>((lower, Bound::Unbounded)) {
            if !key.starts_with(prefix) {
                break;
            }
            if page.entries.len() == entries || used + key.len() + value.len() > bytes {
                if page.entries.is_empty() {
                    return Err(Error::new(
                        ErrorCode::ResourceExhausted,
                        "stream Join entry exceeds page budget",
                    ));
                }
                page.continuation = page.entries.last().map(|e| e.key.clone());
                break;
            }
            used += key.len() + value.len();
            page.entries.push(StateEntry {
                key: key.clone(),
                value: value.clone(),
            });
        }
        Ok(page)
    }
    fn finish_batch(&mut self) -> Result<()> {
        Ok(())
    }
    fn stats(&self) -> Result<StateStats> {
        Ok(StateStats {
            entries: self.data.len() as u64,
            logical_bytes: (self.bytes - self.data.len() * 64) as u64,
            cache_bytes: self.bytes,
            ..Default::default()
        })
    }
}

//! Opaque, bounded state access; concrete codecs and storage engines are adapters.
use lume_core::*;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StateBackend {
    #[default]
    Memory,
    Disk,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StateConfig {
    pub backend: StateBackend,
    pub cache_bytes: usize,
    pub local_directory: Option<String>,
}
impl Default for StateConfig {
    fn default() -> Self {
        Self {
            backend: StateBackend::Memory,
            cache_bytes: 256 * 1024,
            local_directory: None,
        }
    }
}
#[derive(Clone, Debug)]
pub struct StateEntry {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}
#[derive(Clone, Debug, Default)]
pub struct StatePage {
    pub entries: Vec<StateEntry>,
    pub continuation: Option<Vec<u8>>,
}
#[derive(Clone, Copy, Debug, Default)]
pub struct StateStats {
    pub entries: u64,
    pub logical_bytes: u64,
    pub disk_bytes: u64,
    pub cache_bytes: usize,
}

pub trait KeyValueState: Send {
    fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>>;
    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()>;
    fn remove(&mut self, key: &[u8]) -> Result<()>;
    /// A continuation is exclusive. Removing earlier keys must not skip later keys.
    fn scan(
        &mut self,
        prefix: &[u8],
        after: Option<&[u8]>,
        max_entries: usize,
        max_bytes: usize,
    ) -> Result<StatePage>;
    /// Close the current write batch before an externally consistent snapshot.
    fn finish_batch(&mut self) -> Result<()>;
    fn stats(&self) -> Result<StateStats>;
}

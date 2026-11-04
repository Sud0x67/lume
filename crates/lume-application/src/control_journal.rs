//! Persistence port for immutable admission identities and control progress.
//! The application owns reconciliation; adapters own versioned encodings/I/O.
use crate::*;
#[derive(Clone, Debug)]
pub struct ControlKey {
    pub key: String,
    pub instance_id: String,
}
#[derive(Clone, Debug)]
pub struct ControlAdmission {
    pub operation: ControlOperation,
    pub scope: String,
    pub payload: String,
    pub origin_instance: String,
    pub keys: Vec<ControlKey>,
}
pub trait ControlJournal: Send + Sync {
    /// Atomically persist the operation together with its Stop/Cancel intent.
    fn admit(&self, admission: &ControlAdmission) -> Result<()>;
    fn save(&self, operation: &ControlOperation) -> Result<()>;
    fn alias(&self, id: &str, key: &ControlKey) -> Result<()>;
    fn recover(&self) -> Result<Vec<ControlAdmission>>;
    fn operation(&self, id: &str) -> Result<ControlOperation>;
    /// Describe an associated historical cut without restoring/advancing it.
    fn checkpoint(&self, job_id: &str, id: u64) -> Result<Option<CheckpointInfo>>;
    fn owns_stop_snapshot(&self, job_id: &str, operation_id: &str, id: u64) -> Result<bool>;
}

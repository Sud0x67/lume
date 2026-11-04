//! Resource admission rules. Measurements and reservations are supplied by the
//! execution adapter; this is not a claim about operating-system RSS limits.
use crate::*;

#[derive(Clone, Copy, Debug)]
pub struct WorkerCapacity {
    pub slots: usize,
    pub memory_bytes: u64,
    pub admission_limit: usize,
}
#[derive(Clone, Copy, Debug, Default)]
pub struct WorkerLoad {
    pub active_tasks: usize,
    pub reserved_bytes: u64,
    pub retained_admissions: usize,
}
impl WorkerCapacity {
    pub fn admit(&self, load: WorkerLoad, task_bytes: u64, reporting_bytes: u64) -> Result<()> {
        let required = task_bytes
            .checked_add(reporting_bytes)
            .ok_or_else(|| Error::validation("task reservation overflows byte count"))?;
        if task_bytes == 0 {
            return Err(Error::validation(
                "task memory reservation must be positive",
            ));
        }
        if load.active_tasks >= self.slots
            || load.retained_admissions >= self.admission_limit
            || required > self.memory_bytes.saturating_sub(load.reserved_bytes)
        {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "Worker slots, byte reservations or retained admission capacity exhausted",
            ));
        }
        Ok(())
    }
}

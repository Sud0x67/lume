//! Control-operation records. Clocks, scheduling and storage stay outside these rules.
use crate::{CheckpointInfo, SnapshotAttempt};
use lume_core::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ControlOutcome {
    SnapshotCreated,
    Stopped,
    Cancelled,
    AlreadyTerminal,
    Restored,
    Superseded,
    Failed,
    RecoveryRequired,
}
#[derive(Clone, Debug)]
pub struct ControlOperation {
    pub revision: u64,
    pub id: String,
    pub kind: OperationKind,
    pub state: OperationState,
    pub job_id: String,
    pub created_at: u64,
    pub started_at: Option<u64>,
    pub finished_at: Option<u64>,
    pub snapshot_id: Option<u64>,
    pub snapshot: Option<CheckpointInfo>,
    pub attempt: Option<SnapshotAttempt>,
    pub restore_from: Option<String>,
    pub outcome: Option<ControlOutcome>,
    pub job_state: Option<JobState>,
    pub error: Option<Error>,
}
impl ControlOperation {
    pub(crate) fn new(id: String, kind: OperationKind, job_id: String, now: u64) -> Self {
        Self {
            revision: 0,
            id,
            kind,
            job_id,
            state: OperationState::Accepted,
            created_at: now,
            started_at: None,
            finished_at: None,
            snapshot_id: None,
            snapshot: None,
            attempt: None,
            restore_from: None,
            outcome: None,
            job_state: None,
            error: None,
        }
    }
    pub(crate) fn begin(&mut self, now: u64) {
        if self.state == OperationState::Accepted {
            self.state = self
                .state
                .transition(OperationState::Running)
                .expect("accepted operation");
            self.started_at = Some(now);
            self.changed();
        }
    }
    pub(crate) fn finish(
        &mut self,
        state: OperationState,
        outcome: ControlOutcome,
        now: u64,
        job_state: JobState,
        error: Option<Error>,
    ) {
        if !self.state.terminal() {
            self.state = self
                .state
                .transition(state)
                .expect("active control operation");
            self.finished_at = Some(now);
            self.outcome = Some(outcome);
            self.job_state = Some(job_state);
            self.error = error;
            self.changed();
        }
    }
    pub(crate) fn changed(&mut self) {
        self.revision = self.revision.saturating_add(1);
    }
}

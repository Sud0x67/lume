//! Arrow input adapter boundary; neither Arrow nor network DTOs enter the domain.
use crate::source::{Input, InputPoll, SourceState};
use lume_application::{SnapshotCommand, SnapshotKind};
use lume_core::Result;
use std::time::Duration;
pub trait TaskInput: Send {
    fn join_progress(&self, _finished: bool) -> Vec<lume_application::JoinProgress> {
        vec![]
    }
    fn source_input_rows(&self) -> Option<u64> {
        None
    }
    fn source_channel(&self) -> Option<usize> {
        None
    }
    fn checkpoint_ready(&self) -> bool {
        true
    }
    fn additional_state_stats(&self) -> Result<lume_application::StateStats> {
        Ok(Default::default())
    }
    fn join_snapshot(
        &self,
        _directory: &std::path::Path,
        _id: u64,
        _control: &dyn lume_application::ExecutionControl,
    ) -> Result<Option<crate::stream_join::JoinSnapshot>> {
        Ok(None)
    }
    fn stream_cut(&self) -> Option<crate::stream_state::StreamCut> {
        None
    }
    fn relational_cut(&self) -> Option<crate::relational_state::RelCut> {
        None
    }
    /// Materialized subplans retain the original logical Source count at Final.
    fn original_input_rows(&self) -> Option<u64> {
        None
    }
    fn initialize(&mut self, _expected: Option<&SourceState>) -> Result<()> {
        Ok(())
    }
    /// Coordinated changing-relation restore keeps Ready frames unacknowledged
    /// until state, output and recovery readiness have been accepted.
    fn resume_after_restore(&mut self) -> Result<()> {
        Ok(())
    }
    fn coordinates_checkpoints(&self) -> bool {
        false
    }
    fn snapshot_command(&mut self) -> Option<SnapshotCommand> {
        None
    }
    /// A network multi-input adapter owns a global round that must be the exact
    /// durable checkpoint ID. Legacy/local adapters have no external epoch.
    fn checkpoint_epoch(&self) -> Option<u64> {
        None
    }
    fn snapshot_completed(&mut self, _command: &SnapshotCommand) -> Result<()> {
        Ok(())
    }
    fn checkpoint_participants(&self) -> usize {
        1
    }
    fn snapshot_cut(&self, _kind: SnapshotKind) -> Result<SourceState> {
        self.snapshot()
    }
    fn initialized(&self) -> bool {
        true
    }
    fn watermark_ready(&self) -> bool {
        true
    }
    fn poll(&mut self) -> Result<InputPoll>;
    fn snapshot(&self) -> Result<SourceState>;
    fn is_partitioned(&self) -> bool;
    fn partition_watermark(&self, delay: i64) -> Option<i64>;
    fn delay(&self, rows: usize) -> Duration;
}
impl TaskInput for Input {
    fn poll(&mut self) -> Result<InputPoll> {
        Input::poll(self)
    }
    fn snapshot(&self) -> Result<SourceState> {
        Ok(Input::snapshot(self))
    }
    fn is_partitioned(&self) -> bool {
        Input::is_partitioned(self)
    }
    fn partition_watermark(&self, delay: i64) -> Option<i64> {
        Input::partition_watermark(self, delay)
    }
    fn delay(&self, rows: usize) -> Duration {
        Input::delay(self, rows)
    }
}

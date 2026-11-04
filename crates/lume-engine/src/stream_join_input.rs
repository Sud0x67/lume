//! Stateful Compute wrapper. Transport acknowledges complete raw batches; the
//! wrapper drains all derived matches before exposing a checkpoint command.
use crate::{
    columnar::{batch_rows, to_batch},
    source::{InputPoll, SourceState},
    stream_join::{JoinSnapshot, JoinState},
    stream_state::StreamCut,
    task_input::TaskInput,
};
use lume_application::*;
use lume_core::*;
use std::{path::Path, sync::Mutex, time::Duration};
struct BoundedPoll;
impl ExecutionControl for BoundedPoll {
    fn cancelled(&self) -> bool {
        false
    }
}
pub struct JoinInput {
    input: Box<dyn TaskInput>,
    state: Mutex<JoinState>,
    schema: Schema,
    pending: Option<Vec<Value>>,
    delivered: u64,
    budget: usize,
}
impl JoinInput {
    pub fn open(
        input: Box<dyn TaskInput>,
        plan: &PhysicalPlan,
        config: &SessionConfig,
        working: Option<&Path>,
        saved: Option<&JoinSnapshot>,
        control: &dyn ExecutionControl,
    ) -> Result<Self> {
        let SourcePlan::Relational(tree) = &plan.source else {
            return Err(Error::validation("stream Join has no input tree"));
        };
        let (flow, _) = JoinFlow::compile(tree)?;
        let state = JoinState::open(flow, config, working, saved, control)?;
        Ok(Self {
            input,
            state: Mutex::new(state),
            schema: tree.schema.clone(),
            pending: None,
            delivered: saved.map_or(0, |s| s.produced),
            budget: config.memory_limit_bytes / 12,
        })
    }
}
impl TaskInput for JoinInput {
    fn join_progress(&self, finished: bool) -> Vec<JoinProgress> {
        self.state.lock().unwrap().progress(finished)
    }
    fn initialize(&mut self, expected: Option<&SourceState>) -> Result<()> {
        if expected
            .is_some_and(|s| s.offset != self.delivered || !s.files.is_empty() || s.kafka.is_some())
        {
            return Err(Error::validation(
                "stream Join output cursor differs from state",
            ));
        }
        let raw = expected.map(|_| SourceState {
            offset: self.input.stream_cut().map_or(0, |c| c.rows),
            files: vec![],
            kafka: None,
        });
        self.input.initialize(raw.as_ref())
    }
    fn original_input_rows(&self) -> Option<u64> {
        self.input.source_input_rows()
    }
    fn checkpoint_ready(&self) -> bool {
        self.pending.is_none() && self.state.lock().unwrap().idle() && self.input.checkpoint_ready()
    }
    fn coordinates_checkpoints(&self) -> bool {
        self.input.coordinates_checkpoints()
    }
    fn snapshot_command(&mut self) -> Option<SnapshotCommand> {
        if self.checkpoint_ready() {
            self.input.snapshot_command()
        } else {
            None
        }
    }
    fn checkpoint_epoch(&self) -> Option<u64> {
        self.input.checkpoint_epoch()
    }
    fn snapshot_completed(&mut self, c: &SnapshotCommand) -> Result<()> {
        self.input.snapshot_completed(c)
    }
    fn checkpoint_participants(&self) -> usize {
        self.input.checkpoint_participants()
    }
    fn snapshot_cut(&self, kind: SnapshotKind) -> Result<SourceState> {
        self.input.snapshot_cut(kind)?;
        self.snapshot()
    }
    fn initialized(&self) -> bool {
        self.input.initialized()
    }
    fn watermark_ready(&self) -> bool {
        false
    }
    fn stream_cut(&self) -> Option<StreamCut> {
        self.input.stream_cut()
    }
    fn additional_state_stats(&self) -> Result<StateStats> {
        self.state.lock().unwrap().stats()
    }
    fn join_snapshot(
        &self,
        path: &Path,
        id: u64,
        control: &dyn ExecutionControl,
    ) -> Result<Option<JoinSnapshot>> {
        if !self.checkpoint_ready() {
            return Err(Error::validation(
                "stream Join checkpoint has pending output",
            ));
        }
        self.state
            .lock()
            .unwrap()
            .snapshot(path, id, control)
            .map(Some)
    }
    fn snapshot(&self) -> Result<SourceState> {
        if !self.checkpoint_ready() {
            return Err(Error::validation(
                "stream Join output has not reached a consistent cut",
            ));
        }
        Ok(SourceState {
            offset: self.delivered,
            files: vec![],
            kafka: None,
        })
    }
    fn is_partitioned(&self) -> bool {
        false
    }
    fn partition_watermark(&self, _: i64) -> Option<i64> {
        None
    }
    fn delay(&self, rows: usize) -> Duration {
        if self.checkpoint_ready() {
            self.input.delay(rows)
        } else {
            Duration::ZERO
        }
    }
    fn poll(&mut self) -> Result<InputPoll> {
        if self.pending.is_none() && self.state.lock().unwrap().idle() {
            match self.input.poll()? {
                InputPoll::Batch(batch) => {
                    let leaf = self.input.source_channel().ok_or_else(|| {
                        Error::validation("stream Join batch lacks its Source identity")
                    })?;
                    self.state.lock().unwrap().feed(leaf, batch_rows(&batch)?)?;
                }
                other => return Ok(other),
            }
        }
        let mut state = self.state.lock().unwrap();
        let mut rows = vec![];
        let mut bytes = 0usize;
        for _ in 0..128 {
            let row = if let Some(row) = self.pending.take() {
                Some(row)
            } else {
                state.next(&BoundedPoll)?
            };
            let Some(row) = row else {
                break;
            };
            let size = row
                .iter()
                .map(|v| {
                    if let Value::String(s) = v {
                        s.len() + 32
                    } else {
                        32
                    }
                })
                .sum::<usize>();
            if size > self.budget {
                return Err(Error::new(
                    ErrorCode::ResourceExhausted,
                    "stream Join row exceeds output budget",
                ));
            }
            if bytes + size > self.budget {
                self.pending = Some(row);
                break;
            }
            bytes += size;
            rows.push(row);
        }
        if rows.is_empty() {
            return Ok(InputPoll::Idle);
        }
        self.delivered = self
            .delivered
            .checked_add(rows.len() as u64)
            .ok_or_else(|| Error::validation("stream Join delivered cursor overflow"))?;
        Ok(InputPoll::Batch(to_batch(&self.schema, &rows)?))
    }
}

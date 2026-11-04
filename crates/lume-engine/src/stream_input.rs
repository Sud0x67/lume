//! Colocated append input kernels. All readers are fixed before the first poll;
//! only complete mapped batches are returned, so every cut contains no in-flight rows.
use crate::{
    columnar::batch_rows,
    genesis,
    source::{Input, InputPoll, SourceState},
    stream_state::{StreamCut, StreamLeafCut},
    task_input::TaskInput,
};
use lume_application::{ExecutionContext, ExecutionControl, SessionConfig, SnapshotKind};
use lume_core::*;
use std::{
    path::Path,
    time::{Duration, Instant},
};

struct Leaf {
    source: SourcePlan,
    transforms: Vec<StreamTransform>,
    input: Option<Input>,
    cut: StreamLeafCut,
    sequence: u64,
    due: Instant,
}
pub struct StreamInput {
    leaves: Vec<Leaf>,
    cursor: usize,
    rows: u64,
    budget: usize,
    gate: InputGate,
}

impl StreamInput {
    pub fn open(
        input: &RelInput,
        config: &SessionConfig,
        context: &ExecutionContext,
        control: &dyn ExecutionControl,
        lineage: Option<&Path>,
        pin: bool,
        restore: Option<&StreamCut>,
    ) -> Result<Self> {
        let plans = input.stream_leaves()?;
        if let Some(cut) = restore {
            cut.validate(input)?;
        }
        let budget = config.memory_limit_bytes / plans.len();
        if budget < 65536 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "streaming reader budgets require 64 KiB per input",
            ));
        }
        let mut leaves: Vec<Leaf> = vec![];
        let mut initial: Vec<SourceState> = vec![];
        let mut gate = InputGate::new(&(0..plans.len() as u32).collect::<Vec<_>>())?;
        for (index, leaf) in plans.into_iter().enumerate() {
            let source = &leaf.kernel.source;
            if control.cancelled() {
                return Err(Error::new(
                    ErrorCode::Cancelled,
                    "streaming input initialization cancelled",
                ));
            }
            let previous = restore.map(|c| c.inputs[index].clone());
            let reader = if previous.as_ref().is_some_and(|c| c.ended) {
                None
            } else if let Some(cut) = &previous {
                Some(Input::restore_with_budget(source, &cut.state, budget)?)
            } else if let Some(state) = initial.get(leaf.initial_group) {
                Some(Input::restore_with_budget(source, state, budget)?)
            } else if pin {
                let root = lineage
                    .ok_or_else(|| Error::validation("pinned streaming readers require a lineage"))?
                    .join("stream-sources");
                let child = ExecutionContext {
                    job_id: format!("reader-{index}"),
                    checkpoint_root: Some(root.to_string_lossy().into_owned()),
                    restore_from: None,
                    ..context.clone()
                };
                Some(genesis::open(leaf.kernel, config, &child, control, budget)?)
            } else {
                Some(Input::open_with_budget(source, budget)?)
            };
            let cut = previous.unwrap_or_else(|| StreamLeafCut {
                path: leaf.path,
                state: reader.as_ref().unwrap().snapshot(),
                delivered: 0,
                max_event: None,
                watermark: None,
                ended: false,
            });
            initial.push(cut.state.clone());
            gate.accept(
                index as u32,
                &InputEvent {
                    sequence: 1,
                    record_position: cut.delivered,
                    rows: 0,
                    batch_last: true,
                    watermark: cut.watermark,
                    kind: InputEventKind::Ready,
                },
            )?;
            leaves.push(Leaf {
                source: source.clone(),
                transforms: leaf.transforms,
                input: reader,
                cut,
                sequence: 1,
                due: Instant::now(),
            });
        }
        gate.initial_cut()?;
        for (index, leaf) in leaves.iter_mut().enumerate() {
            if leaf.cut.ended {
                leaf.sequence += 1;
                gate.accept(
                    index as u32,
                    &InputEvent {
                        sequence: leaf.sequence,
                        record_position: leaf.cut.delivered,
                        rows: 0,
                        batch_last: true,
                        watermark: leaf.cut.watermark,
                        kind: InputEventKind::End,
                    },
                )?;
            }
        }
        Ok(Self {
            leaves,
            cursor: restore.map_or(0, |c| c.cursor),
            rows: restore.map_or(0, |c| c.rows),
            budget,
            gate,
        })
    }
    fn cut(&self) -> StreamCut {
        StreamCut {
            version: 1,
            rows: self.rows,
            input_rows: self.leaves.iter().map(|l| l.cut.state.offset).sum(),
            cursor: self.cursor,
            inputs: self.leaves.iter().map(|l| l.cut.clone()).collect(),
        }
    }
}
impl TaskInput for StreamInput {
    fn source_input_rows(&self) -> Option<u64> {
        Some(self.leaves.iter().map(|l| l.cut.state.offset).sum())
    }

    fn source_channel(&self) -> Option<usize> {
        Some((self.cursor + self.leaves.len() - 1) % self.leaves.len())
    }

    fn stream_cut(&self) -> Option<StreamCut> {
        Some(self.cut())
    }
    fn snapshot_cut(&self, kind: SnapshotKind) -> Result<SourceState> {
        if !self.gate.at_batch_boundary() {
            return Err(Error::validation("streaming cut splits a batch"));
        }
        if kind != SnapshotKind::Final && !self.gate.progress().ended {
            let mut gate = self.gate.clone();
            let mark = InputBarrier {
                epoch: gate.next_epoch()?,
                purpose: match kind {
                    SnapshotKind::Checkpoint => BarrierPurpose::Checkpoint,
                    SnapshotKind::Savepoint => BarrierPurpose::Savepoint,
                    _ => BarrierPurpose::Stop,
                },
                correlation_id: None,
            };
            for (index, leaf) in self.leaves.iter().enumerate() {
                if !leaf.cut.ended {
                    gate.accept(
                        index as u32,
                        &InputEvent {
                            sequence: leaf.sequence.checked_add(1).ok_or_else(|| {
                                Error::validation("streaming input sequence exhausted")
                            })?,
                            record_position: leaf.cut.delivered,
                            rows: 0,
                            batch_last: true,
                            watermark: leaf.cut.watermark,
                            kind: InputEventKind::Barrier(mark.clone()),
                        },
                    )?;
                }
            }
            gate.aligned_cut()?;
        }
        self.snapshot()
    }
    fn initialize(&mut self, expected: Option<&SourceState>) -> Result<()> {
        if expected
            .is_some_and(|s| s.offset != self.rows || !s.files.is_empty() || s.kafka.is_some())
        {
            return Err(Error::validation(
                "streaming merged cursor differs from its vector",
            ));
        }
        Ok(())
    }
    fn snapshot(&self) -> Result<SourceState> {
        Ok(SourceState {
            offset: self.rows,
            files: vec![],
            kafka: None,
        })
    }
    fn is_partitioned(&self) -> bool {
        true
    }
    fn partition_watermark(&self, _: i64) -> Option<i64> {
        self.gate.progress().watermark
    }
    fn delay(&self, _: usize) -> Duration {
        self.leaves
            .iter()
            .filter(|l| !l.cut.ended)
            .map(|l| l.due.saturating_duration_since(Instant::now()))
            .min()
            .unwrap_or_default()
            .min(Duration::from_millis(20))
    }
    fn poll(&mut self) -> Result<InputPoll> {
        if self.gate.progress().ended {
            return Ok(InputPoll::End);
        }
        let count = self.leaves.len();
        for shift in 0..count {
            let index = (self.cursor + shift) % count;
            let leaf = &mut self.leaves[index];
            if leaf.cut.ended || leaf.due > Instant::now() {
                continue;
            }
            self.cursor = (index + 1) % count;
            let reader = leaf.input.as_mut().unwrap();
            let polled = reader.poll()?;
            leaf.cut.state = reader.snapshot();
            let mut rows = 0;
            let mut result = InputPoll::Idle;
            let kind = match polled {
                InputPoll::End => {
                    leaf.cut.ended = true;
                    leaf.input = None;
                    InputEventKind::End
                }
                InputPoll::Idle => InputEventKind::Progress,
                InputPoll::Batch(batch) => {
                    let raw_rows = batch.num_rows();
                    leaf.due = Instant::now() + reader.delay(raw_rows);
                    if batch.get_array_memory_size() > self.budget {
                        return Err(Error::new(
                            ErrorCode::ResourceExhausted,
                            "streaming Source batch exceeds reader budget",
                        ));
                    }
                    if let SourcePlan::Table(t) = &leaf.source
                        && let Some(w) = &t.watermark
                    {
                        let data = batch_rows(&batch)?;
                        let time = t
                            .schema
                            .iter()
                            .position(|f| f.name.eq_ignore_ascii_case(&w.column))
                            .ok_or_else(|| {
                                Error::validation("streaming time attribute is missing")
                            })?;
                        for row in &data {
                            if let Some(Value::Timestamp(ts)) = row.get(time) {
                                leaf.cut.max_event =
                                    Some(leaf.cut.max_event.map_or(*ts, |old| old.max(*ts)));
                            }
                        }
                        let candidate = if reader.is_partitioned() {
                            reader.partition_watermark(w.delay_ms)
                        } else {
                            leaf.cut.max_event.map(|t| t.saturating_sub(w.delay_ms))
                        };
                        if let Some(w) = candidate {
                            leaf.cut.watermark =
                                Some(leaf.cut.watermark.map_or(w, |old| old.max(w)));
                        }
                    }
                    let batch = crate::stream_map::map(&batch, &leaf.transforms, self.budget)?;
                    rows = batch.num_rows() as u64;
                    leaf.cut.delivered = leaf
                        .cut
                        .delivered
                        .checked_add(rows)
                        .ok_or_else(|| Error::validation("streaming delivered row overflow"))?;
                    self.rows = self
                        .rows
                        .checked_add(rows)
                        .ok_or_else(|| Error::validation("streaming merged row overflow"))?;
                    result = InputPoll::Batch(batch);
                    InputEventKind::Data
                }
            };
            leaf.sequence = leaf
                .sequence
                .checked_add(1)
                .ok_or_else(|| Error::validation("streaming input sequence exhausted"))?;
            self.gate.accept(
                index as u32,
                &InputEvent {
                    sequence: leaf.sequence,
                    record_position: leaf.cut.delivered,
                    rows,
                    batch_last: true,
                    watermark: leaf.cut.watermark,
                    kind,
                },
            )?;
            return Ok(if self.gate.progress().ended {
                InputPoll::End
            } else {
                result
            });
        }
        Ok(InputPoll::Idle)
    }
}

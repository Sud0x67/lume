//! Real Source selection and restoration for the local changing-relation task.
use crate::{
    genesis,
    source::{Input, InputPoll},
    stream_state::{StreamCut, StreamLeafCut},
};
use lume_application::*;
use lume_core::*;
use std::{
    path::Path,
    time::{Duration, Instant},
};
struct Leaf {
    reader: Option<Input>,
    cut: StreamLeafCut,
    due: Instant,
}
pub(crate) struct Sources {
    leaves: Vec<Leaf>,
    cursor: usize,
    budget: usize,
}
pub(crate) enum Poll {
    Batch {
        port: usize,
        batch: arrow::record_batch::RecordBatch,
    },
    End {
        port: usize,
    },
    Idle,
    Complete,
}
impl Sources {
    pub fn open(
        graph: &ChangeGraph,
        config: &SessionConfig,
        directory: &Path,
        control: &dyn ExecutionControl,
        saved: Option<&StreamCut>,
    ) -> Result<Self> {
        let budget = config.memory_limit_bytes / (graph.ports.len() * 8);
        if budget < 65536 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "local task Source requires 64 KiB per reader",
            ));
        }
        let mut leaves: Vec<Leaf> = vec![];
        for (index, p) in graph.ports.iter().enumerate() {
            if control.cancelled() {
                return Err(Error::new(
                    ErrorCode::Cancelled,
                    "task Source initialization cancelled",
                ));
            }
            let old = saved.map(|s| s.inputs[index].clone());
            let reader = if old.as_ref().is_some_and(|c| c.ended) {
                None
            } else if let Some(c) = &old {
                Some(Input::restore_with_budget(&p.source, &c.state, budget)?)
            } else if p.initial_group < index {
                Some(Input::restore_with_budget(
                    &p.source,
                    &leaves[p.initial_group].cut.state,
                    budget,
                )?)
            } else {
                let context = ExecutionContext {
                    job_id: format!("source-{index}"),
                    checkpoint_root: Some(
                        directory.join("source-genesis").to_string_lossy().into(),
                    ),
                    ..Default::default()
                };
                Some(genesis::open(
                    &p.raw_plan(),
                    config,
                    &context,
                    control,
                    budget,
                )?)
            };
            let cut = old.unwrap_or_else(|| StreamLeafCut {
                path: p.path.clone(),
                state: reader.as_ref().unwrap().snapshot(),
                delivered: 0,
                max_event: None,
                watermark: None,
                ended: false,
            });
            leaves.push(Leaf {
                reader,
                cut,
                due: Instant::now(),
            });
        }
        Ok(Self {
            leaves,
            cursor: saved.map_or(0, |s| s.cursor),
            budget,
        })
    }
    pub fn poll(&mut self) -> Result<Poll> {
        let n = self.leaves.len();
        if self.leaves.iter().all(|l| l.cut.ended) {
            return Ok(Poll::Complete);
        }
        for shift in 0..n {
            let port = (self.cursor + shift) % n;
            let leaf = &mut self.leaves[port];
            if leaf.cut.ended || leaf.due > Instant::now() {
                continue;
            }
            self.cursor = (port + 1) % n;
            let reader = leaf.reader.as_mut().unwrap();
            let polled = reader.poll()?;
            leaf.cut.state = reader.snapshot();
            match polled {
                InputPoll::Batch(batch) => {
                    if batch.get_array_memory_size() > self.budget {
                        return Err(Error::new(
                            ErrorCode::ResourceExhausted,
                            "task Source Arrow batch exceeds reader budget",
                        ));
                    }
                    leaf.due = Instant::now() + reader.delay(batch.num_rows());
                    return Ok(Poll::Batch { port, batch });
                }
                InputPoll::End => {
                    leaf.cut.ended = true;
                    leaf.reader = None;
                    return Ok(Poll::End { port });
                }
                InputPoll::Idle => {}
            }
        }
        Ok(Poll::Idle)
    }
    pub fn delivered(&mut self, port: usize, sequence: u64) {
        self.leaves[port].cut.delivered = sequence;
    }
    pub fn cut(&self) -> StreamCut {
        let rows = self.leaves.iter().map(|l| l.cut.state.offset).sum();
        StreamCut {
            version: 1,
            rows,
            input_rows: rows,
            cursor: self.cursor,
            inputs: self.leaves.iter().map(|l| l.cut.clone()).collect(),
        }
    }
    pub fn delay(&self) -> Duration {
        self.leaves
            .iter()
            .filter(|l| !l.cut.ended)
            .map(|l| l.due.saturating_duration_since(Instant::now()))
            .min()
            .unwrap_or_default()
            .min(Duration::from_millis(10))
    }
}

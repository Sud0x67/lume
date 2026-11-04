//! v21 raw Source task. Initialization and all Barrier rounds are receiver-owned.
use crate::{
    channel::{self, Binding, Channel, Packet},
    multi_wire as wire,
};
use lume_application::*;
use lume_core::*;
use lume_engine::{
    checkpoint, genesis,
    source::{Input, InputPoll, SourceState},
};
use std::{
    sync::{Condvar, Mutex},
    time::Duration,
};

struct State {
    initial: Option<Option<SourceState>>,
    initial_bytes: Vec<u8>,
    floor: u64,
    pending: Option<wire::Barrier>,
    queued: Option<wire::Barrier>,
    completed: Option<wire::Barrier>,
    ended: bool,
}

pub(crate) struct Control {
    binding: Binding,
    state: Mutex<State>,
    changed: Condvar,
}
fn conflict(message: &str) -> Error {
    Error::new(ErrorCode::Conflict, message)
}
fn encode<T: serde::Serialize>(value: &T) -> Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(|e| Error::validation(e.to_string()))
}
impl Control {
    pub fn new(binding: Binding) -> Self {
        Self {
            binding,
            state: Mutex::new(State {
                initial: None,
                initial_bytes: vec![],
                floor: 0,
                pending: None,
                queued: None,
                completed: None,
                ended: false,
            }),
            changed: Condvar::new(),
        }
    }
    fn check(&self, binding: &Binding) -> Result<()> {
        if binding != &self.binding {
            return Err(conflict("multi-Source channel owner changed"));
        }
        Ok(())
    }
    fn reply(s: &State) -> wire::SourceReply {
        wire::SourceReply {
            version: wire::VERSION,
            ended: s.ended,
            epoch: s.floor,
        }
    }
    pub fn initialize(&self, request: &wire::Initialize) -> Result<wire::SourceReply> {
        self.check(&request.binding)?;
        let bytes = encode(&request.selected)?;
        if bytes.len() > channel::HEADER_LIMIT {
            return Err(Error::validation(
                "initial Source selection exceeds metadata limit",
            ));
        }
        let mut s = self.state.lock().unwrap();
        if s.initial.is_some() && s.initial_bytes != bytes {
            return Err(conflict(
                "Source initialization was retried with a different selection",
            ));
        }
        if s.initial.is_none() {
            s.initial = Some(request.selected.clone());
            s.initial_bytes = bytes;
            self.changed.notify_all();
        }
        Ok(Self::reply(&s))
    }
    pub fn barrier(&self, request: &wire::RequestBarrier) -> Result<wire::SourceReply> {
        self.check(&request.binding)?;
        request.barrier.mark()?;
        let mut s = self.state.lock().unwrap();
        if s.initial.is_none() {
            return Err(Error::validation("Source Barrier precedes initialization"));
        }
        if s.ended || s.completed.as_ref() == Some(&request.barrier) {
            return Ok(Self::reply(&s));
        }
        if s.pending.as_ref() == Some(&request.barrier)
            || s.queued.as_ref() == Some(&request.barrier)
        {
            return Ok(Self::reply(&s));
        }
        let last = s.pending.as_ref().map_or(s.floor, |b| b.epoch);
        if request.barrier.epoch
            != last
                .checked_add(1)
                .ok_or_else(|| Error::validation("Source Barrier epoch exhausted"))?
        {
            return Err(conflict("Source Barrier is stale, skipped or conflicting"));
        }
        if s.pending.is_none() {
            s.pending = Some(request.barrier.clone());
        } else if s.queued.is_none() {
            s.queued = Some(request.barrier.clone());
        } else {
            return Err(conflict("Source Barrier queue is full"));
        }
        self.changed.notify_all();
        Ok(Self::reply(&s))
    }
    fn wait_initial(&self, control: &dyn ExecutionControl) -> Result<Option<SourceState>> {
        loop {
            if control.cancelled() {
                return Err(Error::new(
                    ErrorCode::Cancelled,
                    "multi-Source initialization cancelled",
                ));
            }
            let s = self.state.lock().unwrap();
            if let Some(selected) = &s.initial {
                return Ok(selected.clone());
            }
            drop(
                self.changed
                    .wait_timeout(s, Duration::from_millis(25))
                    .unwrap(),
            );
        }
    }
    fn floor(&self, floor: u64) -> Result<()> {
        let mut s = self.state.lock().unwrap();
        if s.pending
            .as_ref()
            .is_some_and(|b| floor.checked_add(1) != Some(b.epoch))
        {
            return Err(conflict("Source round precedes its restored epoch floor"));
        }
        s.floor = floor;
        Ok(())
    }
    fn next(&self) -> Option<wire::Barrier> {
        self.state.lock().unwrap().pending.clone()
    }
    fn complete(&self, barrier: &wire::Barrier) -> Result<()> {
        let mut s = self.state.lock().unwrap();
        if s.pending.as_ref() != Some(barrier) {
            return Err(conflict(
                "Source completion does not match the held Barrier",
            ));
        }
        s.floor = barrier.epoch;
        s.completed = Some(barrier.clone());
        s.pending = s.queued.take();
        Ok(())
    }
    fn end(&self) {
        self.state.lock().unwrap().ended = true;
    }
}
struct Progress<'a> {
    channel: &'a Channel,
    fallback: &'a SourceState,
    partitioned: bool,
    watermark: Option<i64>,
    delay: i64,
}
impl Progress<'_> {
    fn packet(&self, input: Option<&Input>, kind: &str, files: bool) -> Packet {
        let mut state = input.map_or_else(|| self.fallback.clone(), Input::snapshot);
        if !files {
            state.files.clear();
        }
        Packet {
            version: 2,
            binding: self.channel.binding().clone(),
            sequence: 0,
            kind: kind.into(),
            batch_last: true,
            partitioned: input.map_or(self.partitioned, Input::is_partitioned),
            watermark: input
                .and_then(|i| i.partition_watermark(self.delay))
                .or(self.watermark),
            source: state,
            payload_bytes: 0,
            sha256: String::new(),
        }
    }
}

fn send(
    channel: &Channel,
    packet: Packet,
    bytes: Vec<u8>,
    control: &dyn ExecutionControl,
    barrier: Option<&wire::Barrier>,
    gated: bool,
) -> Result<()> {
    channel.send_envelope(packet, bytes, control, gated, |packet| {
        encode(&wire::Packet21 {
            version: wire::VERSION,
            packet,
            barrier: barrier.cloned(),
        })
    })
}
pub(crate) struct SourceTask<'a> {
    pub plan: &'a PhysicalPlan,
    pub leaf: usize,
    pub config: &'a SessionConfig,
    pub context: &'a ExecutionContext,
    pub channel: &'a Channel,
    pub commands: &'a Control,
    pub control: &'a dyn ExecutionControl,
    pub options: &'a lume_engine::ExecutionOptions,
}
impl SourceTask<'_> {
    pub fn run(self) -> Result<ExecutionResult> {
        let Self {
            plan,
            leaf,
            config,
            context,
            channel,
            commands,
            control,
            options,
        } = self;
        let SourcePlan::Relational(tree) = &plan.source else {
            return Err(Error::validation(
                "multi-Source task has no relational plan",
            ));
        };
        let changes = plan.is_streaming_changes();
        let mut normalized = config.clone();
        if changes {
            normalized.mode = ExecutionMode::Streaming;
        }
        let config = &normalized;
        let raw;
        let legacy = if changes {
            vec![]
        } else {
            tree.stream_leaves()?
        };
        let source_plan = if changes {
            let graph = lume_engine::plan_wire::v9::graph(plan)?;
            raw = graph
                .ports
                .get(leaf)
                .ok_or_else(|| Error::validation("unknown Source port"))?
                .raw_plan();
            &raw
        } else {
            legacy
                .get(leaf)
                .ok_or_else(|| Error::validation("unknown Source leaf"))?
                .kernel
        };
        let count = if changes {
            lume_engine::plan_wire::v9::graph(plan)?.ports.len()
        } else {
            legacy.len()
        };
        let budget = config.memory_limit_bytes / count / if changes { 16 } else { 2 };
        let selected = commands.wait_initial(control)?;
        let (previous, floor) = if changes {
            lume_engine::LocalRuntime.validate_change_task_submission(plan, config, context)?;
            let saved = context
                .restore_from
                .as_deref()
                .map(lume_engine::change_task_checkpoint::read)
                .transpose()?;
            (
                saved.as_ref().map(|s| s.sources.inputs[leaf].clone()),
                saved.as_ref().map_or(0, |s| s.id),
            )
        } else {
            let saved = context
                .restore_from
                .as_deref()
                .map(checkpoint::read)
                .transpose()?;
            if let Some(saved) = &saved {
                let old = saved.plan.clone().decode()?;
                if (old != *plan && old != checkpoint::durable_plan(plan)?)
                    || encode(&saved.config)?
                        != encode(&lume_engine::wire::v1::SessionConfig::from(config))?
                {
                    return Err(Error::validation(
                        "Source restore differs from the frozen query or configuration",
                    ));
                }
            }
            let previous = saved
                .as_ref()
                .map(|s| {
                    s.stream_cut
                        .as_ref()
                        .ok_or_else(|| Error::validation("multi-Source restore requires CPF9"))
                })
                .transpose()?
                .map(|c| c.inputs[leaf].clone());
            (previous, saved.as_ref().map_or(0, |s| s.id))
        };
        commands.floor(floor)?;
        let child = if context.checkpoint_root.is_some() || context.restore_from.is_some() {
            Some(ExecutionContext {
                job_id: if changes {
                    format!("source-{leaf}")
                } else {
                    format!("reader-{leaf}")
                },
                checkpoint_root: Some(
                    if changes {
                        lume_engine::change_task_checkpoint::directory(context)?
                            .join("source-genesis")
                    } else {
                        genesis::directory(context)?.join("stream-sources")
                    }
                    .to_string_lossy()
                    .into_owned(),
                ),
                restore_from: None,
                ..context.clone()
            })
        } else {
            None
        };
        let _lease = child
            .as_ref()
            .map(|c| genesis::reader_lease(c, control))
            .transpose()?;
        let mut input = if previous.as_ref().is_some_and(|p| p.ended) {
            None
        } else if let Some(p) = &previous {
            Some(Input::restore_with_budget(
                &source_plan.source,
                &p.state,
                budget,
            )?)
        } else if let Some(selected) = &selected {
            if selected.offset != 0 {
                return Err(Error::validation(
                    "a new Source selection must start at raw row zero",
                ));
            }
            Some(Input::restore_with_budget(
                &source_plan.source,
                selected,
                budget,
            )?)
        } else if options.pin_source || options.initial_checkpoint {
            Some(genesis::open(
                source_plan,
                config,
                child
                    .as_ref()
                    .ok_or_else(|| Error::validation("Source pinning requires durable storage"))?,
                control,
                budget,
            )?)
        } else {
            Some(Input::open_with_budget(&source_plan.source, budget)?)
        };
        let initial = input
            .as_ref()
            .map(Input::snapshot)
            .or_else(|| previous.as_ref().map(|p| p.state.clone()))
            .unwrap();
        let partitioned = matches!(&source_plan.source, SourcePlan::Table(t) if t.options.get("connector").is_some_and(|s| s == "kafka"));
        let delay = match &source_plan.source {
            SourcePlan::Table(t) => t.watermark.as_ref().map_or(0, |w| w.delay_ms),
            _ => 0,
        };
        let watermark = previous.as_ref().and_then(|p| p.watermark);
        let progress = Progress {
            channel,
            fallback: &initial,
            partitioned,
            watermark,
            delay,
        };
        send(
            channel,
            progress.packet(input.as_ref(), "ready", true),
            vec![],
            control,
            None,
            true,
        )?;
        let mut metrics = Metrics::default();
        loop {
            if control.cancelled() {
                return Err(Error::new(
                    ErrorCode::Cancelled,
                    "multi-Source task cancelled",
                ));
            }
            if let Some(barrier) = commands.next() {
                send(
                    channel,
                    progress.packet(input.as_ref(), "barrier", false),
                    vec![],
                    control,
                    Some(&barrier),
                    true,
                )?;
                commands.complete(&barrier)?;
                if barrier.snapshot.decode()?.kind == SnapshotKind::Stop {
                    return Ok(result(true, metrics));
                }
                // Native zero-cut Stop may already be queued before this ACK.
                if changes {
                    continue;
                }
            }
            let polled = input.as_mut().map_or(Ok(InputPoll::End), Input::poll)?;
            let count = match &polled {
                InputPoll::Batch(b) => b.num_rows(),
                _ => 0,
            };
            match polled {
                InputPoll::Batch(batch) => {
                    if batch.get_array_memory_size() > budget {
                        return Err(Error::new(
                            ErrorCode::ResourceExhausted,
                            "multi-Source batch exceeds its share of the compute budget",
                        ));
                    }
                    let mut offset = 0;
                    loop {
                        let mut take =
                            (batch.num_rows() - offset).min(lume_engine::source::BATCH_SIZE);
                        let bytes = loop {
                            match channel::encode(&batch.slice(offset, take)) {
                                Ok(bytes) => break bytes,
                                Err(_) if take > 1 => take /= 2,
                                Err(error) => return Err(error),
                            }
                        };
                        let mut p = progress.packet(input.as_ref(), "data", false);
                        p.batch_last = offset + take == batch.num_rows();
                        send(channel, p, bytes, control, None, false)?;
                        offset += take;
                        if offset == batch.num_rows() {
                            break;
                        }
                    }
                    metrics.input_rows += count as u64;
                    metrics.batches += 1;
                }
                InputPoll::Idle => send(
                    channel,
                    progress.packet(input.as_ref(), "progress", false),
                    vec![],
                    control,
                    None,
                    false,
                )?,
                InputPoll::End => {
                    send(
                        channel,
                        progress.packet(input.as_ref(), "end", false),
                        vec![],
                        control,
                        None,
                        false,
                    )?;
                    commands.end();
                    return Ok(result(false, metrics));
                }
            }
            let delay = input
                .as_ref()
                .map_or(Duration::ZERO, |i| i.delay(count))
                .max(if count == 0 {
                    Duration::from_millis(10)
                } else {
                    Duration::ZERO
                });
            channel::wait_delay(delay, control)?;
        }
    }
}
fn result(stopped: bool, metrics: Metrics) -> ExecutionResult {
    ExecutionResult {
        stopped,
        schema: vec![],
        rows: vec![],
        metrics,
        output_files: vec![],
        preview_truncated: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn binding() -> Binding {
        Binding {
            job_id: "job".into(),
            edge_id: "stream-input-0".into(),
            coordinator_id: "coordinator".into(),
            producer_instance: "producer".into(),
            producer_attempt: "source-attempt".into(),
            consumer_instance: "consumer".into(),
            consumer_attempt: "compute-attempt".into(),
        }
    }
    fn request(epoch: u64, correlation: &str) -> wire::RequestBarrier {
        wire::RequestBarrier {
            binding: binding(),
            barrier: wire::Barrier::new(
                epoch,
                &SnapshotCommand {
                    kind: SnapshotKind::Savepoint,
                    correlation_id: Some(correlation.into()),
                },
            )
            .unwrap(),
        }
    }
    fn initialize(c: &Control) {
        c.initialize(&wire::Initialize {
            binding: binding(),
            selected: None,
        })
        .unwrap();
    }
    #[test]
    fn source_global_rounds_are_fenced_and_queue_the_ack_race_idempotently() {
        let c = Control::new(binding());
        assert!(c.barrier(&request(8, "operation-a")).is_err());
        initialize(&c);
        c.floor(7).unwrap();
        assert!(c.barrier(&request(7, "operation-a")).is_err());
        assert!(c.barrier(&request(9, "operation-a")).is_err());
        let first = request(8, "operation-a");
        c.barrier(&first).unwrap();
        c.barrier(&first).unwrap();
        assert!(c.barrier(&request(8, "operation-b")).is_err());
        let next = request(9, "operation-b");
        c.barrier(&next).unwrap();
        c.barrier(&next).unwrap();
        assert!(c.barrier(&request(10, "operation-c")).is_err());
        assert_eq!(c.next(), Some(first.barrier.clone()));
        assert!(c.complete(&next.barrier).is_err());
        c.complete(&first.barrier).unwrap();
        c.barrier(&first).unwrap();
        assert_eq!(c.next(), Some(next.barrier.clone()));
        c.complete(&next.barrier).unwrap();
        assert!(c.next().is_none());
        assert!(c.barrier(&first).is_err());
        c.barrier(&request(10, "operation-c")).unwrap();
    }
    #[test]
    fn source_initialization_selection_and_global_marker_have_exact_identity() {
        let c = Control::new(binding());
        initialize(&c);
        initialize(&c);
        let mut wrong = request(1, "operation-a");
        wrong.binding.producer_attempt = "retired-attempt".into();
        assert!(c.barrier(&wrong).is_err());
        assert!(
            c.initialize(&wire::Initialize {
                binding: binding(),
                selected: Some(SourceState {
                    offset: 0,
                    files: vec![],
                    kafka: None
                }),
            })
            .is_err()
        );
        let mut bad = request(1, "operation-a");
        bad.barrier.epoch = 0;
        assert!(c.barrier(&bad).is_err());
        bad.barrier.epoch = 1;
        bad.barrier.snapshot.kind = "final".into();
        assert!(c.barrier(&bad).is_err());
        let accepted = request(1, "operation-a");
        c.barrier(&accepted).unwrap();
        let mut conflicting = request(1, "operation-a");
        conflicting.barrier.snapshot.kind = "checkpoint".into();
        assert!(c.barrier(&conflicting).is_err());
        assert_eq!(c.next(), Some(accepted.barrier));
    }
}

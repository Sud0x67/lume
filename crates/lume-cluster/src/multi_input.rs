//! v21 ordered raw Source inputs and one globally aligned CPF9 vector.
use crate::{
    channel::{self, Pull, RemoteInput},
    client::Http,
    multi_wire as wire,
};
use arrow::record_batch::RecordBatch;
use lume_application::*;
use lume_core::*;
use lume_engine::{
    checkpoint,
    columnar::batch_rows,
    source::{InputPoll, SourceState},
    stream_state::{StreamCut, StreamLeafCut},
    task_input::TaskInput,
};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

struct Leaf {
    remote: wire::RemoteSource,
    input: RemoteInput,
    source: SourcePlan,
    transforms: Vec<StreamTransform>,
    group: usize,
    cut: StreamLeafCut,
    chunks: Vec<RecordBatch>,
    bytes: usize,
}
pub(crate) struct MultiInput {
    http: Http,
    control: Arc<dyn ExecutionControl>,
    leaves: Vec<Leaf>,
    gate: InputGate,
    active: Option<wire::Barrier>,
    delivered_command: bool,
    floor: u64,
    rows: u64,
    raw_rows: u64,
    cursor: usize,
    partial: Option<usize>,
    budget: usize,
    interval: Option<Duration>,
    last_checkpoint: Instant,
    initial: Option<SnapshotCommand>,
    restoring: bool,
    changes: bool,
    held_ready: bool,
    stop: Option<SnapshotCommand>,
}
fn error(message: &str) -> Error {
    Error::validation(message)
}
fn state_bytes(state: &SourceState) -> Result<Vec<u8>> {
    serde_json::to_vec(state).map_err(|e| error(&e.to_string()))
}
impl MultiInput {
    pub fn new(
        http: Http,
        plan: &PhysicalPlan,
        config: &SessionConfig,
        context: &ExecutionContext,
        remotes: Vec<wire::RemoteSource>,
        control: Arc<dyn ExecutionControl>,
        options: &lume_engine::ExecutionOptions,
    ) -> Result<Self> {
        let SourcePlan::Relational(tree) = &plan.source else {
            return Err(error("multi-input receiver requires a relational query"));
        };
        let changes = plan.is_streaming_changes();
        let specs = if changes {
            lume_engine::plan_wire::v9::graph(plan)?
                .ports
                .into_iter()
                .map(|p| (p.source, vec![], p.initial_group, p.path))
                .collect::<Vec<_>>()
        } else {
            tree.stream_leaves()?
                .into_iter()
                .map(|p| {
                    (
                        p.kernel.source.clone(),
                        p.transforms,
                        p.initial_group,
                        p.path,
                    )
                })
                .collect()
        };
        if specs.len() != remotes.len() {
            return Err(error("Source endpoint vector differs from the query"));
        }
        let (cut, floor) = if changes {
            let saved = context
                .restore_from
                .as_deref()
                .map(lume_engine::change_task_checkpoint::read)
                .transpose()?;
            (
                saved.as_ref().map(|d| d.sources.clone()),
                saved.as_ref().map_or(0, |d| d.id),
            )
        } else {
            let saved = context
                .restore_from
                .as_deref()
                .map(checkpoint::read)
                .transpose()?;
            let cut = saved
                .as_ref()
                .map(|s| {
                    s.stream_cut
                        .clone()
                        .ok_or_else(|| error("multi-Source receiver requires CPF9"))
                })
                .transpose()?;
            if let Some(cut) = &cut {
                cut.validate(tree)?;
            }
            (cut, saved.as_ref().map_or(0, |d| d.id))
        };
        let cut = cut.as_ref();
        let budget = config.memory_limit_bytes
            / (if changes {
                8
            } else if plan.is_streaming_join() {
                3
            } else {
                1
            })
            / specs.len();
        let mut leaves = vec![];
        for (i, (spec, remote)) in specs.into_iter().zip(remotes).enumerate() {
            if usize::from(remote.leaf) != i {
                return Err(error("Source endpoint leaf order mismatch"));
            }
            leaves.push(Leaf {
                input: RemoteInput::new(
                    http.clone(),
                    remote.producer_url.clone(),
                    remote.binding.clone(),
                    spec.0.schema(),
                    control.clone(),
                ),
                remote,
                source: spec.0,
                transforms: spec.1,
                group: spec.2,
                cut: cut.map_or_else(
                    || StreamLeafCut {
                        path: spec.3,
                        state: SourceState {
                            offset: 0,
                            files: vec![],
                            kafka: None,
                        },
                        delivered: 0,
                        max_event: None,
                        watermark: None,
                        ended: false,
                    },
                    |c| c.inputs[i].clone(),
                ),
                chunks: vec![],
                bytes: 0,
            });
        }
        let gate = InputGate::resume(&(0..leaves.len() as u32).collect::<Vec<_>>(), floor)?;
        Ok(Self {
            http,
            control,
            leaves,
            gate,
            active: None,
            delivered_command: false,
            floor,
            rows: cut.map_or(0, |c| c.rows),
            raw_rows: cut.map_or(0, |c| c.input_rows),
            cursor: cut.map_or(0, |c| c.cursor),
            partial: None,
            budget,
            interval: config.checkpoint_interval_ms.map(Duration::from_millis),
            last_checkpoint: Instant::now(),
            initial: if changes {
                cut.is_none().then_some(SnapshotCommand {
                    kind: SnapshotKind::Checkpoint,
                    correlation_id: None,
                })
            } else {
                options.stop_before_input.clone().or_else(|| {
                    (options.initial_checkpoint && cut.is_none()).then_some(SnapshotCommand {
                        kind: SnapshotKind::Checkpoint,
                        correlation_id: None,
                    })
                })
            },
            restoring: cut.is_some(),
            changes,
            held_ready: changes && cut.is_some(),
            stop: if changes {
                options.stop_before_input.clone()
            } else {
                None
            },
        })
    }
    fn pull(&self, i: usize) -> Result<Vec<u8>> {
        let leaf = &self.leaves[i];
        self.http.bytes(
            format!(
                "{}/rpc/v21/tasks/{}/pull",
                leaf.remote.producer_url, leaf.remote.binding.producer_attempt
            ),
            Some(&Pull {
                binding: leaf.remote.binding.clone(),
                ack: leaf.input.ack,
                credit_bytes: channel::CAPACITY,
            }),
        )
    }
    fn flush_ack(&self, i: usize) -> Result<()> {
        let until = Instant::now() + Duration::from_secs(5);
        loop {
            match self.pull(i) {
                Ok(_) => return Ok(()),
                Err(e)
                    if e.code == ErrorCode::Io
                        && Instant::now() < until
                        && !self.control.cancelled() =>
                {
                    std::thread::sleep(Duration::from_millis(10))
                }
                Err(e) => return Err(e),
            }
        }
    }
    fn initialize_source(&self, i: usize, selected: Option<SourceState>) -> Result<()> {
        let leaf = &self.leaves[i];
        let request = wire::Initialize {
            binding: leaf.remote.binding.clone(),
            selected,
        };
        let until = Instant::now() + Duration::from_secs(5);
        loop {
            match self.http.call::<wire::SourceReply>(
                format!(
                    "{}/rpc/v21/tasks/{}/initialize",
                    leaf.remote.producer_url, leaf.remote.binding.producer_attempt
                ),
                Some(&request),
            ) {
                Ok(r) if r.version == wire::VERSION => return Ok(()),
                Ok(_) => return Err(error("Source initialization reply version mismatch")),
                Err(e)
                    if e.code == ErrorCode::Io
                        && Instant::now() < until
                        && !self.control.cancelled() =>
                {
                    std::thread::sleep(Duration::from_millis(10))
                }
                Err(e) => return Err(e),
            }
        }
    }
    fn begin(&mut self, command: SnapshotCommand) -> Result<()> {
        let barrier = wire::Barrier::new(
            self.floor
                .checked_add(1)
                .ok_or_else(|| error("global checkpoint epoch exhausted"))?,
            &command,
        )?;
        self.gate.expect_barrier(&barrier.mark()?)?;
        self.request_barrier(&barrier)?;
        self.active = Some(barrier);
        self.delivered_command = false;
        Ok(())
    }
    fn request_barrier(&self, barrier: &wire::Barrier) -> Result<()> {
        for leaf in &self.leaves {
            if leaf.cut.ended {
                continue;
            }
            let request = wire::RequestBarrier {
                binding: leaf.remote.binding.clone(),
                barrier: barrier.clone(),
            };
            let until = Instant::now() + Duration::from_secs(5);
            loop {
                match self.http.call::<wire::SourceReply>(
                    format!(
                        "{}/rpc/v21/tasks/{}/barrier",
                        leaf.remote.producer_url, leaf.remote.binding.producer_attempt
                    ),
                    Some(&request),
                ) {
                    Ok(r) if r.version == wire::VERSION => break,
                    Ok(_) => return Err(error("Source Barrier reply version mismatch")),
                    Err(e)
                        if e.code == ErrorCode::Io
                            && Instant::now() < until
                            && !self.control.cancelled() =>
                    {
                        std::thread::sleep(Duration::from_millis(10))
                    }
                    Err(e) => return Err(e),
                }
            }
        }
        Ok(())
    }
    fn receive(&mut self, i: usize, initial: bool) -> Result<Option<RecordBatch>> {
        if self.control.cancelled() {
            return Err(Error::new(
                ErrorCode::Cancelled,
                "multi-input receive cancelled",
            ));
        }
        let until = Instant::now() + Duration::from_secs(5);
        let bytes = loop {
            match self.pull(i) {
                Ok(bytes) => break bytes,
                Err(e)
                    if e.code == ErrorCode::Io
                        && Instant::now() < until
                        && !self.control.cancelled() =>
                {
                    std::thread::sleep(Duration::from_millis(10))
                }
                Err(e) => return Err(e),
            }
        };
        if bytes.is_empty() {
            return Ok(None);
        }
        if bytes.len() < 4 {
            return Err(error("missing multi-input packet header"));
        }
        let length = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
        if length > channel::HEADER_LIMIT || length + 4 > bytes.len() {
            return Err(error("invalid multi-input packet header length"));
        }
        let mut frame: wire::Packet21 =
            serde_json::from_slice(&bytes[4..4 + length]).map_err(|e| error(&e.to_string()))?;
        if frame.version != wire::VERSION {
            return Err(error("multi-input packet version mismatch"));
        }
        let kind = frame.packet.kind.clone();
        if initial != (kind == "ready") {
            return Err(error("Source Ready/data initialization order mismatch"));
        }
        let marker = if kind == "barrier" {
            let marker = frame
                .barrier
                .as_ref()
                .ok_or_else(|| error("missing global Barrier mark"))?;
            if self.active.as_ref() != Some(marker) {
                return Err(error("unsolicited or mismatched global Source Barrier"));
            }
            Some(marker.mark()?)
        } else {
            if frame.barrier.is_some() {
                return Err(error("global Barrier mark outside a Barrier frame"));
            }
            None
        };
        if matches!(kind.as_str(), "ready" | "barrier") {
            if !frame.packet.batch_last || frame.packet.payload_bytes != 0 {
                return Err(error("Source control frame splits a raw batch"));
            }
            frame.packet.kind = "progress".into();
        }
        let sequence = frame.packet.sequence;
        let position = frame.packet.source.offset;
        let last = frame.packet.batch_last;
        let partitioned = frame.packet.partitioned;
        let source_watermark = frame.packet.watermark;
        let leaf = &mut self.leaves[i];
        let polled = leaf
            .input
            .accept_packet(frame.packet, &bytes[4 + length..])?;
        let new_state = leaf.input.snapshot()?;
        if initial {
            if self.restoring {
                if state_bytes(&new_state)? != state_bytes(&leaf.cut.state)? {
                    return Err(error(
                        "restored Source Ready differs from its decided leaf cut",
                    ));
                }
            } else if position != 0 {
                return Err(error("fresh Source Ready starts after raw row zero"));
            }
            leaf.cut.state = new_state;
        } else {
            let advance = new_state
                .offset
                .checked_sub(leaf.cut.state.offset)
                .ok_or_else(|| error("raw Source position regressed"))?;
            self.raw_rows = self
                .raw_rows
                .checked_add(advance)
                .ok_or_else(|| error("multi-input raw row count overflow"))?;
            leaf.cut.state = new_state;
        }
        let rows = match &polled {
            InputPoll::Batch(b) => b.num_rows() as u64,
            _ => 0,
        };
        if !self.changes
            && let SourcePlan::Table(t) = &leaf.source
            && let Some(w) = &t.watermark
        {
            if let InputPoll::Batch(batch) = &polled {
                let time = t
                    .schema
                    .iter()
                    .position(|f| f.name.eq_ignore_ascii_case(&w.column))
                    .ok_or_else(|| error("Source time attribute is missing"))?;
                for row in batch_rows(batch)? {
                    if let Some(Value::Timestamp(ts)) = row.get(time) {
                        leaf.cut.max_event =
                            Some(leaf.cut.max_event.map_or(*ts, |old| old.max(*ts)));
                    }
                }
            }
            if last {
                let candidate = if partitioned {
                    source_watermark
                } else {
                    leaf.cut.max_event.map(|t| t.saturating_sub(w.delay_ms))
                };
                if let Some(wm) = candidate {
                    if leaf
                        .cut
                        .max_event
                        .is_none_or(|max| wm > max.saturating_sub(w.delay_ms))
                    {
                        return Err(error("Source watermark exceeds observed event time"));
                    }
                    leaf.cut.watermark = Some(leaf.cut.watermark.map_or(wm, |old| old.max(wm)));
                }
            }
        }
        let event = InputEvent {
            sequence,
            record_position: position,
            rows,
            batch_last: last,
            watermark: leaf.cut.watermark,
            kind: match kind.as_str() {
                "ready" => InputEventKind::Ready,
                "barrier" => InputEventKind::Barrier(marker.unwrap()),
                "data" => InputEventKind::Data,
                "progress" => InputEventKind::Progress,
                "end" => InputEventKind::End,
                _ => return Err(error("unknown multi-input frame kind")),
            },
        };
        if let Err(e) = self.gate.accept(i as u32, &event) {
            self.gate.fail();
            return Err(e);
        }
        match polled {
            InputPoll::Batch(batch) => {
                leaf.bytes = leaf
                    .bytes
                    .checked_add(batch.get_array_memory_size())
                    .ok_or_else(|| error("raw Source batch size overflow"))?;
                if leaf.bytes > self.budget / 2 {
                    return Err(Error::new(
                        ErrorCode::ResourceExhausted,
                        "raw Source fragments exceed their receiver budget",
                    ));
                }
                leaf.chunks.push(batch);
                if !last {
                    self.partial = Some(i);
                    return Ok(None);
                }
                let schema = leaf.chunks[0].schema();
                let batch = arrow::compute::concat_batches(&schema, &leaf.chunks)
                    .map_err(|e| error(&e.to_string()))?;
                leaf.chunks.clear();
                leaf.bytes = 0;
                self.partial = None;
                let mapped = if self.changes {
                    batch
                } else {
                    lume_engine::stream_map::map(&batch, &leaf.transforms, self.budget)?
                };
                leaf.cut.delivered = leaf
                    .cut
                    .delivered
                    .checked_add(mapped.num_rows() as u64)
                    .ok_or_else(|| error("mapped Source row count overflow"))?;
                self.rows = self
                    .rows
                    .checked_add(mapped.num_rows() as u64)
                    .ok_or_else(|| error("merged Source row count overflow"))?;
                Ok(Some(mapped))
            }
            InputPoll::End => {
                leaf.cut.ended = true;
                self.flush_ack(i)?;
                Ok(None)
            }
            InputPoll::Idle => Ok(None),
        }
    }
    fn cut(&self) -> StreamCut {
        StreamCut {
            version: 1,
            rows: self.rows,
            input_rows: self.raw_rows,
            cursor: self.cursor,
            inputs: self.leaves.iter().map(|l| l.cut.clone()).collect(),
        }
    }
}
impl TaskInput for MultiInput {
    fn source_input_rows(&self) -> Option<u64> {
        Some(self.raw_rows)
    }

    fn source_channel(&self) -> Option<usize> {
        Some((self.cursor + self.leaves.len() - 1) % self.leaves.len())
    }

    fn initialize(&mut self, expected: Option<&SourceState>) -> Result<()> {
        if expected
            .is_some_and(|s| s.offset != self.rows || !s.files.is_empty() || s.kafka.is_some())
        {
            return Err(error(
                "merged restore cursor differs from its Source vector",
            ));
        }
        let mut selections: Vec<Option<SourceState>> = vec![None; self.leaves.len()];
        for i in 0..self.leaves.len() {
            let selected = if self.restoring {
                None
            } else {
                selections[self.leaves[i].group].clone()
            };
            self.initialize_source(i, selected)?;
            while !self.leaves[i].input.initialized() {
                self.receive(i, true)?;
                if !self.leaves[i].input.initialized() {
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
            selections[i] = Some(self.leaves[i].input.snapshot()?);
        }
        self.gate.initial_cut()?;
        if let Some(command) = self.initial.take() {
            self.begin(command)?;
        }
        if !self.held_ready {
            for i in 0..self.leaves.len() {
                self.flush_ack(i)?;
            }
        }
        Ok(())
    }
    fn resume_after_restore(&mut self) -> Result<()> {
        if self.held_ready {
            if let Some(command) = self.stop.take() {
                self.begin(command)?;
            }
            for i in 0..self.leaves.len() {
                self.flush_ack(i)?;
            }
            self.held_ready = false;
        }
        Ok(())
    }
    fn coordinates_checkpoints(&self) -> bool {
        true
    }
    fn initialized(&self) -> bool {
        self.gate.initialized()
    }
    fn watermark_ready(&self) -> bool {
        self.gate.at_batch_boundary()
    }
    fn checkpoint_participants(&self) -> usize {
        self.leaves.len() + 1
    }
    fn checkpoint_epoch(&self) -> Option<u64> {
        self.active.as_ref().map(|b| b.epoch)
    }
    fn stream_cut(&self) -> Option<StreamCut> {
        Some(self.cut())
    }
    fn snapshot_cut(&self, kind: SnapshotKind) -> Result<SourceState> {
        if !self.gate.at_batch_boundary() || self.partial.is_some() {
            return Err(error("global snapshot splits a raw Source batch"));
        }
        if kind != SnapshotKind::Final {
            let active = self
                .active
                .as_ref()
                .ok_or_else(|| error("missing global snapshot round"))?;
            if active.snapshot.decode()?.kind != kind
                || self.gate.aligned_cut()?.barrier != active.mark()?
            {
                return Err(error(
                    "global snapshot differs from the aligned Source vector",
                ));
            }
        }
        self.snapshot()
    }
    fn snapshot_command(&mut self) -> Option<SnapshotCommand> {
        if self.gate.aligned() && !self.delivered_command {
            self.delivered_command = true;
            self.active.as_ref().and_then(|b| b.snapshot.decode().ok())
        } else {
            None
        }
    }
    fn snapshot_completed(&mut self, command: &SnapshotCommand) -> Result<()> {
        let active = self
            .active
            .clone()
            .ok_or_else(|| error("snapshot completion without a global round"))?;
        if &active.snapshot.decode()? != command
            || !self.delivered_command
            || self.gate.aligned_cut()?.barrier != active.mark()?
        {
            return Err(error(
                "snapshot completion mismatches the held global round",
            ));
        }
        let next = self.stop.take();
        if let Some(command) = &next {
            let barrier = wire::Barrier::new(
                active
                    .epoch
                    .checked_add(1)
                    .ok_or_else(|| error("global epoch exhausted"))?,
                command,
            )?;
            self.request_barrier(&barrier)?;
        }
        for i in 0..self.leaves.len() {
            if !self.leaves[i].cut.ended {
                self.flush_ack(i)?;
            }
        }
        self.gate.complete(&active.mark()?)?;
        self.floor = active.epoch;
        self.active = None;
        self.last_checkpoint = Instant::now();
        self.control.snapshot_completed(command);
        if let Some(next) = next {
            self.begin(next)?;
        }
        Ok(())
    }
    fn poll(&mut self) -> Result<InputPoll> {
        if self.active.is_none() && !self.gate.progress().ended {
            let command = self.control.snapshot_command().or_else(|| {
                self.interval
                    .filter(|d| self.last_checkpoint.elapsed() >= *d)
                    .map(|_| SnapshotCommand {
                        kind: SnapshotKind::Checkpoint,
                        correlation_id: None,
                    })
            });
            if let Some(command) = command {
                self.begin(command)?;
            }
        }
        if self.gate.aligned() {
            return Ok(InputPoll::Idle);
        }
        if self.gate.progress().ended {
            return Ok(InputPoll::End);
        }
        let n = self.leaves.len();
        let index = self.partial.or_else(|| {
            (0..n)
                .map(|d| (self.cursor + d) % n)
                .find(|i| self.gate.can_poll(*i as u32))
        });
        if let Some(i) = index {
            if let Some(batch) = self.receive(i, false)? {
                self.cursor = (i + 1) % n;
                return Ok(InputPoll::Batch(batch));
            }
            if self.partial.is_none() {
                self.cursor = (i + 1) % n;
            }
        }
        Ok(if self.gate.progress().ended && self.active.is_none() {
            InputPoll::End
        } else {
            InputPoll::Idle
        })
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
        Duration::from_millis(1)
    }
}

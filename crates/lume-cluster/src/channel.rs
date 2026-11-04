//! Ordered Arrow data channel v2. Control RPC v1 remains unchanged.
use crate::{
    client::Http,
    protocol::{Deployment, Receipt, v3},
};
use arrow::{ipc::reader::StreamReader, record_batch::RecordBatch};
use lume_application::*;
use lume_core::*;
use lume_engine::{
    columnar::arrow_schema,
    source::{Input, InputPoll, SourceState},
    task_input::TaskInput,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::VecDeque,
    io::Cursor,
    sync::{Arc, Condvar, Mutex},
    time::{Duration, Instant},
};
pub const CAPACITY: u64 = 2 * 1024 * 1024;
pub const FRAME_LIMIT: usize = 256 * 1024;
pub const HEADER_LIMIT: usize = 64 * 1024;
pub const RESERVATION: u64 = 8 * 1024 * 1024;
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub job_id: String,
    pub edge_id: String,
    pub coordinator_id: String,
    pub producer_instance: String,
    pub producer_attempt: String,
    pub consumer_instance: String,
    pub consumer_attempt: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "role", rename_all = "snake_case", deny_unknown_fields)]
pub enum Stage {
    Source {
        binding: Binding,
    },
    Compute {
        binding: Binding,
        producer_url: String,
    },
}
impl Stage {
    pub fn binding(&self) -> &Binding {
        match self {
            Self::Source { binding } | Self::Compute { binding, .. } => binding,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StageDeployment {
    pub version: u32,
    pub base: Deployment,
    pub stage: Stage,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pull {
    pub binding: Binding,
    pub ack: u64,
    pub credit_bytes: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Packet {
    pub version: u32,
    pub binding: Binding,
    pub sequence: u64,
    pub kind: String,
    pub batch_last: bool,
    pub partitioned: bool,
    pub watermark: Option<i64>,
    pub source: SourceState,
    pub payload_bytes: usize,
    pub sha256: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Packet3 {
    pub version: u32,
    pub packet: Packet,
    pub barrier: Option<v3::Snapshot>,
}
pub type Receipt3 = v3::Receipt<ChannelStats>;
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChannelStats {
    pub edge_id: String,
    pub pending_bytes: u64,
    pub capacity_bytes: u64,
    pub granted_bytes: u64,
    pub sequence: u64,
    pub acknowledged: u64,
    pub backpressure_ms: u64,
    pub released: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StageReceipt {
    pub receipt: Receipt,
    pub channel: Option<ChannelStats>,
}
struct State {
    ledger: CreditWindow,
    frames: VecDeque<Arc<Vec<u8>>>,
    error: Option<Error>,
    backpressure: Duration,
}
pub struct Channel {
    binding: Binding,
    state: Mutex<State>,
    changed: Condvar,
    sender: Mutex<()>,
}
fn io(error: impl std::fmt::Display) -> Error {
    Error::new(ErrorCode::Io, error.to_string())
}
impl Channel {
    pub fn new(binding: Binding) -> Self {
        Self {
            binding,
            state: Mutex::new(State {
                ledger: CreditWindow::new(CAPACITY, 256).expect("channel limits"),
                frames: VecDeque::new(),
                error: None,
                backpressure: Duration::ZERO,
            }),
            changed: Condvar::new(),
            sender: Mutex::new(()),
        }
    }
    pub fn stats(&self) -> ChannelStats {
        let s = self.state.lock().unwrap();
        ChannelStats {
            edge_id: self.binding.edge_id.clone(),
            pending_bytes: if s.error.is_some() {
                0
            } else {
                s.ledger.pending_bytes()
            },
            capacity_bytes: CAPACITY,
            granted_bytes: s.ledger.granted_bytes(),
            sequence: s.ledger.sequence(),
            acknowledged: s.ledger.acknowledged(),
            backpressure_ms: s.backpressure.as_millis() as u64,
            released: s.error.is_some() || s.ledger.end_acknowledged(),
        }
    }
    pub fn reserved(&self) -> u64 {
        if self.stats().released {
            0
        } else {
            RESERVATION
        }
    }
    pub fn abort(&self, error: Error) {
        let mut s = self.state.lock().unwrap();
        if s.error.is_none() {
            s.error = Some(error);
            s.frames.clear();
        }
        self.changed.notify_all();
    }
    fn send(&self, packet: Packet, payload: Vec<u8>, control: &dyn ExecutionControl) -> Result<()> {
        self.send_version(packet, payload, control, None, false, false)
    }
    pub(crate) fn send3(
        &self,
        packet: Packet,
        payload: Vec<u8>,
        control: &dyn ExecutionControl,
        barrier: Option<&SnapshotCommand>,
        gated: bool,
    ) -> Result<()> {
        self.send_version(packet, payload, control, barrier, true, gated)
    }
    fn send_version(
        &self,
        packet: Packet,
        payload: Vec<u8>,
        control: &dyn ExecutionControl,
        barrier: Option<&SnapshotCommand>,
        version3: bool,
        gated: bool,
    ) -> Result<()> {
        self.send_envelope(packet, payload, control, gated, |packet| {
            if version3 {
                serde_json::to_vec(&Packet3 {
                    version: 3,
                    packet,
                    barrier: barrier.map(Into::into),
                })
            } else {
                serde_json::to_vec(&packet)
            }
            .map_err(io)
        })
    }
    pub(crate) fn binding(&self) -> &Binding {
        &self.binding
    }
    pub(crate) fn send_envelope(
        &self,
        packet: Packet,
        payload: Vec<u8>,
        control: &dyn ExecutionControl,
        gated: bool,
        encode_header: impl FnOnce(Packet) -> Result<Vec<u8>>,
    ) -> Result<()> {
        self.send_envelope_sequence(packet, payload, control, gated, encode_header)
            .map(|_| ())
    }
    pub(crate) fn send_envelope_sequence(
        &self,
        mut packet: Packet,
        payload: Vec<u8>,
        control: &dyn ExecutionControl,
        gated: bool,
        encode_header: impl FnOnce(Packet) -> Result<Vec<u8>>,
    ) -> Result<u64> {
        let end = packet.kind == "end";
        self.send_frame_sequence(payload, control, gated, end, |sequence, len, sha| {
            packet.payload_bytes = len;
            packet.sha256 = sha;
            packet.sequence = sequence;
            encode_header(packet)
        })
    }
    /// Payload-independent framing. Legacy packet shapes are encoded by their
    /// adapters; a changing Compute never fabricates external Source state.
    pub(crate) fn send_frame_sequence(
        &self,
        payload: Vec<u8>,
        control: &dyn ExecutionControl,
        gated: bool,
        end: bool,
        encode_header: impl FnOnce(u64, usize, String) -> Result<Vec<u8>>,
    ) -> Result<u64> {
        let _sender = self.sender.lock().unwrap();
        let sha = format!("{:x}", Sha256::digest(&payload));
        let mut s = self.state.lock().unwrap();
        let expected = s
            .ledger
            .sequence()
            .checked_add(1)
            .ok_or_else(|| Error::validation("channel sequence exhausted"))?;
        let header = encode_header(expected, payload.len(), sha)?;
        if header.len() > HEADER_LIMIT {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "source progress exceeds channel metadata limit",
            ));
        }
        let mut frame = Vec::with_capacity(4 + header.len() + payload.len());
        frame.extend_from_slice(&(header.len() as u32).to_le_bytes());
        frame.extend_from_slice(&header);
        frame.extend_from_slice(&payload);
        loop {
            if let Some(error) = &s.error {
                return Err(error.clone());
            }
            if control.cancelled() {
                return Err(Error::new(
                    ErrorCode::Cancelled,
                    "Source stage cancelled while waiting for credit",
                ));
            }
            match s.ledger.reserve(frame.len() as u64, end) {
                Ok(sequence) => {
                    debug_assert_eq!(sequence, expected);
                    s.frames.push_back(Arc::new(frame));
                    self.changed.notify_all();
                    if gated {
                        while s.ledger.acknowledged() < sequence
                            && s.error.is_none()
                            && !control.cancelled()
                        {
                            s = self
                                .changed
                                .wait_timeout(s, Duration::from_millis(50))
                                .unwrap()
                                .0;
                        }
                        if let Some(error) = &s.error {
                            return Err(error.clone());
                        }
                        if s.ledger.acknowledged() < sequence {
                            return Err(Error::new(
                                ErrorCode::Cancelled,
                                "Source barrier acknowledgement unavailable",
                            ));
                        }
                    }
                    return Ok(sequence);
                }
                Err(error) if error.code == ErrorCode::ResourceExhausted => {
                    let start = Instant::now();
                    s = self
                        .changed
                        .wait_timeout(s, Duration::from_millis(50))
                        .unwrap()
                        .0;
                    s.backpressure += start.elapsed();
                }
                Err(error) => return Err(error),
            }
        }
    }
    pub fn pull(&self, request: &Pull) -> Result<Option<Arc<Vec<u8>>>> {
        if request.binding != self.binding {
            return Err(Error::new(
                ErrorCode::Conflict,
                "data channel ownership changed",
            ));
        }
        let mut s = self.state.lock().unwrap();
        if let Some(error) = &s.error {
            return Err(error.clone());
        }
        let before = s.ledger.acknowledged();
        let mut ledger = s.ledger.clone();
        ledger.acknowledge(request.ack)?;
        ledger.grant(request.credit_bytes)?;
        s.ledger = ledger;
        for _ in before..request.ack {
            s.frames
                .pop_front()
                .expect("credit and packet queues agree");
        }
        self.changed.notify_all();
        if let Some(frame) = s.frames.front().cloned() {
            let sequence = s.ledger.acknowledged() + 1;
            s.ledger.deliver(sequence)?;
            Ok(Some(frame))
        } else {
            Ok(None)
        }
    }
    /// Fanout control is enqueued on every destination before waiting for any
    /// acknowledgement, otherwise a global Ready/Barrier can deadlock.
    pub(crate) fn wait_acknowledged(
        &self,
        sequence: u64,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        if sequence > state.ledger.sequence() {
            return Err(Error::validation("wait exceeds produced channel sequence"));
        }
        while state.ledger.acknowledged() < sequence {
            if let Some(e) = &state.error {
                return Err(e.clone());
            }
            if control.cancelled() {
                return Err(Error::new(
                    ErrorCode::Cancelled,
                    "channel acknowledgement cancelled",
                ));
            }
            state = self
                .changed
                .wait_timeout(state, Duration::from_millis(50))
                .unwrap()
                .0;
        }
        Ok(())
    }
}
pub(crate) fn encode(batch: &RecordBatch) -> Result<Vec<u8>> {
    lume_engine::ipc::encode(batch)
}
pub(crate) fn wait_delay(duration: Duration, control: &dyn ExecutionControl) -> Result<()> {
    let until = Instant::now() + duration;
    while Instant::now() < until {
        if control.cancelled() {
            return Err(Error::new(ErrorCode::Cancelled, "Source stage cancelled"));
        }
        std::thread::sleep(
            until
                .saturating_duration_since(Instant::now())
                .min(Duration::from_millis(20)),
        );
    }
    Ok(())
}
pub fn produce(
    plan: &PhysicalPlan,
    config: &SessionConfig,
    channel: &Channel,
    control: &dyn ExecutionControl,
) -> Result<ExecutionResult> {
    produce_input(
        plan,
        config,
        channel,
        control,
        Input::open_with_budget(&plan.source, config.memory_limit_bytes / 2)?,
        false,
    )
}
pub(crate) fn produce3(
    plan: &PhysicalPlan,
    config: &SessionConfig,
    context: &ExecutionContext,
    channel: &Channel,
    control: &dyn ExecutionControl,
) -> Result<ExecutionResult> {
    produce7(plan, config, context, channel, control, None)
}
pub(crate) fn produce7(
    plan: &PhysicalPlan,
    config: &SessionConfig,
    context: &ExecutionContext,
    channel: &Channel,
    control: &dyn ExecutionControl,
    options: Option<&lume_engine::ExecutionOptions>,
) -> Result<ExecutionResult> {
    {
        let mut state = channel.state.lock().unwrap();
        while state.ledger.granted_bytes() == 0 && state.error.is_none() && !control.cancelled() {
            state = channel
                .changed
                .wait_timeout(state, Duration::from_millis(50))
                .unwrap()
                .0;
        }
        if let Some(error) = &state.error {
            return Err(error.clone());
        }
        if control.cancelled() {
            return Err(Error::new(
                ErrorCode::Cancelled,
                "Source cancelled before initialization",
            ));
        }
    }
    let _source_lease = if options.is_some() {
        Some(lume_engine::genesis::reader_lease(context, control)?)
    } else {
        None
    };
    let input = if let Some(path) = context.restore_from.as_deref() {
        let saved = lume_engine::checkpoint::read(path)?;
        Input::restore_with_budget(
            &plan.source,
            &saved.state.source,
            config.memory_limit_bytes / 2,
        )?
    } else if options.is_some_and(|o| o.pin_source || o.initial_checkpoint) {
        lume_engine::genesis::open(
            plan,
            config,
            context,
            control,
            config.memory_limit_bytes / 2,
        )?
    } else {
        Input::open_with_budget(&plan.source, config.memory_limit_bytes / 2)?
    };
    let ready = packet_for(&input, plan, channel, "ready", true);
    channel.send3(ready, vec![], control, None, true)?;
    // The receiver only ACKs Ready after state restoration/readiness has completed.
    if let Some(command) = options
        .and_then(|o| o.stop_before_input.clone())
        .or_else(|| {
            (options.is_some_and(|o| o.initial_checkpoint) && context.restore_from.is_none())
                .then_some(SnapshotCommand {
                    kind: SnapshotKind::Checkpoint,
                    correlation_id: None,
                })
        })
    {
        channel.send3(
            packet_for(&input, plan, channel, "barrier", false),
            vec![],
            control,
            Some(&command),
            true,
        )?;
        control.snapshot_completed(&command);
        if command.kind == SnapshotKind::Stop {
            return Ok(ExecutionResult {
                stopped: true,
                schema: vec![],
                rows: vec![],
                metrics: Metrics::default(),
                output_files: vec![],
                preview_truncated: false,
            });
        }
    }
    produce_input(plan, config, channel, control, input, true)
}
fn packet_for(
    input: &Input,
    plan: &PhysicalPlan,
    channel: &Channel,
    kind: &str,
    files: bool,
) -> Packet {
    let mut source = input.snapshot();
    if !files {
        source.files.clear();
    }
    let delay = match &plan.source {
        SourcePlan::Table(t) => t.watermark.as_ref().map_or(0, |w| w.delay_ms),
        _ => 0,
    };
    Packet {
        version: 2,
        binding: channel.binding.clone(),
        sequence: 0,
        kind: kind.into(),
        batch_last: true,
        partitioned: input.is_partitioned(),
        watermark: input.partition_watermark(delay),
        source,
        payload_bytes: 0,
        sha256: String::new(),
    }
}
fn produce_input(
    plan: &PhysicalPlan,
    config: &SessionConfig,
    channel: &Channel,
    control: &dyn ExecutionControl,
    mut input: Input,
    version3: bool,
) -> Result<ExecutionResult> {
    let mut first = !version3;
    let mut metrics = Metrics::default();
    let mut last_checkpoint = Instant::now();
    loop {
        if control.cancelled() {
            return Err(Error::new(ErrorCode::Cancelled, "Source stage cancelled"));
        }
        if version3 {
            let command = control.snapshot_command().or_else(|| {
                (plan.mode == ExecutionMode::Streaming
                    && config.checkpoint_interval_ms.is_some_and(|interval| {
                        last_checkpoint.elapsed() >= Duration::from_millis(interval)
                    }))
                .then_some(SnapshotCommand {
                    kind: SnapshotKind::Checkpoint,
                    correlation_id: None,
                })
            });
            if let Some(command) = command {
                channel.send3(
                    packet_for(&input, plan, channel, "barrier", false),
                    vec![],
                    control,
                    Some(&command),
                    true,
                )?;
                control.snapshot_completed(&command);
                last_checkpoint = Instant::now();
                if command.kind == SnapshotKind::Stop {
                    return Ok(ExecutionResult {
                        stopped: true,
                        schema: vec![],
                        rows: vec![],
                        metrics,
                        output_files: vec![],
                        preview_truncated: false,
                    });
                }
            }
        }
        let polled = input.poll()?;
        let mut state = input.snapshot();
        if !first {
            state.files.clear();
        }
        let delay = match &plan.source {
            SourcePlan::Table(t) => t.watermark.as_ref().map_or(0, |w| w.delay_ms),
            _ => 0,
        };
        let packet = Packet {
            version: 2,
            binding: channel.binding.clone(),
            sequence: 0,
            kind: String::new(),
            batch_last: true,
            partitioned: input.is_partitioned(),
            watermark: input.partition_watermark(delay),
            source: state,
            payload_bytes: 0,
            sha256: String::new(),
        };
        let count = match &polled {
            InputPoll::Batch(batch) => batch.num_rows(),
            _ => 0,
        };
        match polled {
            InputPoll::Batch(batch) => {
                if batch.get_array_memory_size() > config.memory_limit_bytes / 2 {
                    return Err(Error::new(
                        ErrorCode::ResourceExhausted,
                        "Source Arrow batch exceeds stage encode budget",
                    ));
                }
                let mut offset = 0;
                loop {
                    let mut take = (batch.num_rows() - offset).min(lume_engine::source::BATCH_SIZE);
                    let payload = loop {
                        match encode(&batch.slice(offset, take)) {
                            Ok(bytes) => break bytes,
                            Err(error) if take > 1 => {
                                let _ = error;
                                take /= 2;
                            }
                            Err(error) => {
                                return Err(Error::new(
                                    ErrorCode::ResourceExhausted,
                                    format!(
                                        "single Arrow row/schema exceeds channel frame limit: {error}"
                                    ),
                                ));
                            }
                        }
                    };
                    let mut current = packet.clone();
                    current.kind = "data".into();
                    current.batch_last = offset + take == batch.num_rows();
                    // A split only carries the frozen file manifest once.
                    if !first {
                        current.source.files.clear();
                    }
                    if version3 {
                        channel.send3(current, payload, control, None, false)?;
                    } else {
                        channel.send(current, payload, control)?;
                    }
                    first = false;
                    offset += take;
                    if offset == batch.num_rows() {
                        break;
                    }
                }
                metrics.input_rows += count as u64;
                metrics.batches += 1;
            }
            InputPoll::Idle => {
                let mut packet = packet;
                packet.kind = "progress".into();
                if version3 {
                    channel.send3(packet, vec![], control, None, false)?;
                } else {
                    channel.send(packet, vec![], control)?;
                }
                first = false;
            }
            InputPoll::End => {
                let mut packet = packet;
                packet.kind = "end".into();
                if version3 {
                    channel.send3(packet, vec![], control, None, false)?;
                } else {
                    channel.send(packet, vec![], control)?;
                }
                return Ok(ExecutionResult {
                    stopped: false,
                    schema: vec![],
                    rows: vec![],
                    metrics,
                    output_files: vec![],
                    preview_truncated: false,
                });
            }
        }
        wait_delay(
            input.delay(count).max(if count == 0 {
                Duration::from_millis(10)
            } else {
                Duration::ZERO
            }),
            control,
        )?;
    }
}
/// Check IPC framing before the Arrow reader can allocate a declared body. Only
/// uncompressed Schema + RecordBatch streams are accepted; dictionaries are absent
/// from the supported SQL types. This prevents small wire frames inflating a body.
fn validate_ipc(bytes: &[u8]) -> Result<()> {
    lume_engine::ipc::validate(bytes)
}
/// Shared strict decoder. Transport ownership/ACK and Source progress are
/// validated by the owning receiver; both legacy and staged paths use this
/// exact Arrow schema and framing check.
pub(crate) fn decode_batch(schema: &lume_core::Schema, payload: &[u8]) -> Result<RecordBatch> {
    validate_ipc(payload)?;
    let mut reader = StreamReader::try_new(Cursor::new(payload), None).map_err(io)?;
    if reader.schema() != arrow_schema(schema) {
        return Err(Error::validation(
            "Arrow channel schema differs from compiled Source",
        ));
    }
    let batch = reader
        .next()
        .ok_or_else(|| io("missing Arrow batch"))?
        .map_err(io)?;
    if reader.next().is_some() {
        return Err(io("extra Arrow batch"));
    }
    Ok(batch)
}
pub struct RemoteInput {
    pub(crate) http: Http,
    pub(crate) url: String,
    pub(crate) binding: Binding,
    pub(crate) schema: lume_core::Schema,
    pub(crate) ack: u64,
    pub(crate) state: Option<SourceState>,
    watermark: Option<i64>,
    partitioned: bool,
    pub(crate) ready: bool,
    ended: bool,
    pub(crate) control: Arc<dyn ExecutionControl>,
}
impl RemoteInput {
    pub fn new(
        http: Http,
        url: String,
        binding: Binding,
        schema: lume_core::Schema,
        control: Arc<dyn ExecutionControl>,
    ) -> Self {
        Self {
            http,
            url,
            binding,
            schema,
            ack: 0,
            state: None,
            watermark: None,
            partitioned: false,
            ready: false,
            ended: false,
            control,
        }
    }
    fn pull(&self, ack: u64) -> Result<Vec<u8>> {
        self.http.bytes(
            format!(
                "{}/rpc/v2/tasks/{}/pull",
                self.url, self.binding.producer_attempt
            ),
            Some(&Pull {
                binding: self.binding.clone(),
                ack,
                credit_bytes: CAPACITY,
            }),
        )
    }
}
impl RemoteInput {
    pub(crate) fn accept_packet(&mut self, packet: Packet, payload: &[u8]) -> Result<InputPoll> {
        if packet.version != 2 || packet.binding != self.binding || packet.sequence != self.ack + 1
        {
            return Err(Error::new(
                ErrorCode::Conflict,
                "channel identity/version/sequence mismatch",
            ));
        }
        if packet.payload_bytes != payload.len()
            || payload.len() > FRAME_LIMIT
            || packet.sha256 != format!("{:x}", Sha256::digest(payload))
        {
            return Err(io("Arrow payload length or checksum mismatch"));
        }
        if let Some(previous) = &self.state
            && (packet.source.offset < previous.offset || packet.partitioned != self.partitioned)
        {
            return Err(io("source progress regressed or changed partitioning"));
        }
        let polled = match packet.kind.as_str() {
            "data" => {
                let batch = decode_batch(&self.schema, payload)?;
                InputPoll::Batch(batch)
            }
            "progress" if payload.is_empty() => InputPoll::Idle,
            "end" if payload.is_empty() => InputPoll::End,
            _ => return Err(io("invalid channel event")),
        };
        let mut state = packet.source;
        if let Some(previous) = &self.state {
            if !state.files.is_empty() {
                return Err(io("source manifest repeated after initialization"));
            }
            state.files = previous.files.clone();
        }
        self.state = Some(state);
        self.watermark = packet.watermark;
        self.partitioned = packet.partitioned;
        self.ready = packet.batch_last;
        self.ack = packet.sequence;
        if matches!(polled, InputPoll::End) {
            self.ended = true;
        }
        Ok(polled)
    }
}
impl TaskInput for RemoteInput {
    fn initialized(&self) -> bool {
        self.state.is_some()
    }
    fn poll(&mut self) -> Result<InputPoll> {
        if self.control.cancelled() {
            return Err(Error::new(ErrorCode::Cancelled, "compute input cancelled"));
        }
        if self.ended {
            return Ok(InputPoll::End);
        }
        let until = Instant::now() + Duration::from_secs(5);
        let bytes = loop {
            match self.pull(self.ack) {
                Ok(bytes) => break bytes,
                Err(e)
                    if e.code == ErrorCode::Io
                        && Instant::now() < until
                        && !self.control.cancelled() =>
                {
                    std::thread::sleep(Duration::from_millis(20));
                }
                Err(_) if self.control.cancelled() => {
                    return Err(Error::new(
                        ErrorCode::Cancelled,
                        "compute receive cancelled",
                    ));
                }
                Err(e) => return Err(e),
            }
        };
        if self.control.cancelled() {
            return Err(Error::new(
                ErrorCode::Cancelled,
                "compute input cancelled during receive",
            ));
        }
        if bytes.is_empty() {
            self.ready = false;
            return Ok(InputPoll::Idle);
        }
        if bytes.len() < 4 {
            return Err(io("missing channel header"));
        }
        let length = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
        if length > HEADER_LIMIT || 4 + length > bytes.len() {
            return Err(io("invalid channel metadata length"));
        }
        let packet: Packet = serde_json::from_slice(&bytes[4..4 + length]).map_err(io)?;
        let payload = &bytes[4 + length..];
        let polled = self.accept_packet(packet, payload)?;
        if matches!(polled, InputPoll::End) {
            let _ = self.pull(self.ack);
        }
        Ok(polled)
    }
    fn snapshot(&self) -> Result<SourceState> {
        self.state
            .clone()
            .ok_or_else(|| Error::validation("no consumed source progress for final commit"))
    }
    fn watermark_ready(&self) -> bool {
        self.ready
    }
    fn is_partitioned(&self) -> bool {
        self.partitioned
    }
    fn partition_watermark(&self, _: i64) -> Option<i64> {
        self.watermark
    }
    fn delay(&self, _: usize) -> Duration {
        Duration::from_millis(1)
    }
}
pub fn source_schema(plan: &PhysicalPlan) -> lume_core::Schema {
    plan.source.schema()
}

#[cfg(test)]
mod tests {
    use super::*;
    struct Control;
    impl ExecutionControl for Control {
        fn cancelled(&self) -> bool {
            false
        }
    }
    fn binding() -> Binding {
        Binding {
            job_id: "job".into(),
            edge_id: "edge".into(),
            coordinator_id: "owner".into(),
            producer_instance: "p".into(),
            producer_attempt: "pa".into(),
            consumer_instance: "c".into(),
            consumer_attempt: "ca".into(),
        }
    }
    fn packet(kind: &str) -> Packet {
        Packet {
            version: 2,
            binding: binding(),
            sequence: 0,
            kind: kind.into(),
            batch_last: true,
            partitioned: false,
            watermark: None,
            source: SourceState {
                offset: 0,
                files: vec![],
                kafka: None,
            },
            payload_bytes: 0,
            sha256: String::new(),
        }
    }
    #[test]
    fn packet_replay_and_rejected_ack_leave_the_credit_cut_unchanged() {
        let channel = Channel::new(binding());
        channel
            .pull(&Pull {
                binding: binding(),
                ack: 0,
                credit_bytes: CAPACITY,
            })
            .unwrap();
        channel.send(packet("progress"), vec![], &Control).unwrap();
        channel.send(packet("end"), vec![], &Control).unwrap();
        let request = Pull {
            binding: binding(),
            ack: 0,
            credit_bytes: CAPACITY,
        };
        let frame = channel.pull(&request).unwrap().unwrap();
        assert_eq!(frame, channel.pull(&request).unwrap().unwrap());
        assert!(
            channel
                .pull(&Pull {
                    ack: 2,
                    ..request.clone()
                })
                .is_err()
        );
        assert!(
            channel
                .pull(&Pull {
                    ack: 1,
                    credit_bytes: 0,
                    ..request.clone()
                })
                .is_err()
        );
        assert_eq!(channel.stats().acknowledged, 0);
        let end = channel
            .pull(&Pull {
                ack: 1,
                ..request.clone()
            })
            .unwrap()
            .unwrap();
        assert_ne!(end, frame);
        assert!(channel.pull(&Pull { ack: 2, ..request }).unwrap().is_none());
        assert_eq!(channel.reserved(), 0);
        assert_eq!(
            channel
                .send(packet("progress"), vec![], &Control)
                .unwrap_err()
                .code,
            ErrorCode::Conflict
        );
    }
    #[test]
    fn ipc_zero_column_singleton_preserves_its_row_count() {
        let batch = lume_engine::columnar::to_batch(&vec![], &[vec![]]).unwrap();
        let bytes = encode(&batch).unwrap();
        validate_ipc(&bytes).unwrap();
        let mut reader = StreamReader::try_new(Cursor::new(bytes), None).unwrap();
        assert_eq!(reader.next().unwrap().unwrap().num_rows(), 1);
        assert!(reader.next().is_none());
    }
    #[test]
    fn malformed_ipc_lengths_and_missing_terminator_are_rejected_before_decode() {
        let batch = lume_engine::columnar::to_batch(&vec![], &[vec![]]).unwrap();
        let mut bytes = encode(&batch).unwrap();
        assert!(validate_ipc(&bytes[..bytes.len() - 8]).is_err());
        bytes[4..8].copy_from_slice(&(4 * 1024 * 1024_i32).to_le_bytes());
        assert!(validate_ipc(&bytes).is_err());
    }
    #[test]
    fn encoding_a_single_large_row_cannot_grow_a_wire_frame_past_budget() {
        let schema = vec![Field {
            name: "payload".into(),
            data_type: LogicalType::Utf8,
            nullable: false,
            computed: None,
        }];
        let batch = lume_engine::columnar::to_batch(
            &schema,
            &[vec![Value::String("x".repeat(FRAME_LIMIT * 2))]],
        )
        .unwrap();
        assert!(encode(&batch).is_err());
    }
}

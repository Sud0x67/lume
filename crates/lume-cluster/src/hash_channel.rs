//! Native data31: bounded owner fanout, exact replay and ordered controls.
//! This does not add a Worker admission or public SQL capability by itself.
pub use crate::channel::{Binding, CAPACITY, ChannelStats, FRAME_LIMIT, Pull};
use crate::channel::{Channel, HEADER_LIMIT};
use lume_application::*;
use lume_core::*;
use lume_engine::{change_batch, keyed_plan::KeyedStagePlan};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::{Arc, Mutex};
pub const VERSION: u32 = 31;
fn error(e: impl std::fmt::Display) -> Error {
    Error::validation(e.to_string())
}
fn hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Side {
    Input,
    Output,
}
#[derive(Clone)]
pub struct StreamSpec {
    plan: KeyedStagePlan,
    owner: u16,
    side: Side,
    eof: Vec<bool>,
    floor: u64,
    fingerprint: String,
}
impl StreamSpec {
    pub fn new(
        plan: KeyedStagePlan,
        owner: u16,
        side: Side,
        eof: Vec<bool>,
        floor: u64,
    ) -> Result<Self> {
        plan.spec().layout.range(owner)?;
        if eof.len() != plan.spec().original.ports.len() {
            return Err(error("hash stream EOF vector mismatch"));
        }
        let layout = plan.spec().layout;
        let fingerprint = hash(
            &serde_json::to_vec(&(
                VERSION,
                "keyed_hash_exchange",
                plan.identity(),
                layout.version,
                layout.groups,
                layout.parallelism,
                owner,
                side,
                &eof,
                floor,
            ))
            .map_err(error)?,
        );
        Ok(Self {
            plan,
            owner,
            side,
            eof,
            floor,
            fingerprint,
        })
    }
    pub fn plan(&self) -> &KeyedStagePlan {
        &self.plan
    }
    pub fn owner(&self) -> u16 {
        self.owner
    }
    pub fn fingerprint(&self) -> &str {
        &self.fingerprint
    }
    fn input(&self, r: &KeyedInput) -> Result<()> {
        if self.side != Side::Input
            || r.group_sequence == 0
            || self.plan.spec().layout.owner(r.group)? != self.owner
            || self.plan.group_for(r.source_port, &r.change.row)? != r.group
            || self.plan.spec().original.ports[r.source_port].mode == ChangelogMode::Append
                && r.change.op != RowOp::Insert
        {
            return Err(error("hash input schema, group, side or mode mismatch"));
        }
        Ok(())
    }
    fn output(&self, r: &KeyedOutput) -> Result<()> {
        if self.side != Side::Output
            || r.group_sequence == 0
            || self.plan.spec().layout.owner(r.group)? != self.owner
        {
            return Err(error("hash output side, group or cursor mismatch"));
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Message {
    Ready,
    Input {
        position: u64,
        group: u16,
        source_port: usize,
        group_sequence: u64,
    },
    Output {
        position: u64,
        group: u16,
        group_sequence: u64,
    },
    SourceEnd {
        position: u64,
        source_port: usize,
    },
    Boundary {
        position: u64,
    },
    Barrier {
        position: u64,
        epoch: u64,
        purpose: String,
        correlation_id: Option<String>,
    },
    End {
        position: u64,
    },
}
impl Message {
    fn mark(&self) -> Result<InputBarrier> {
        let Self::Barrier {
            epoch,
            purpose,
            correlation_id,
            ..
        } = self
        else {
            return Err(error("not a hash Barrier"));
        };
        let purpose = match purpose.as_str() {
            "checkpoint" => BarrierPurpose::Checkpoint,
            "savepoint" => BarrierPurpose::Savepoint,
            "stop" => BarrierPurpose::Stop,
            _ => return Err(error("unknown hash Barrier purpose")),
        };
        Ok(InputBarrier {
            epoch: *epoch,
            purpose,
            correlation_id: correlation_id.clone(),
        })
    }
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Packet {
    version: u32,
    binding: Binding,
    spec_sha256: String,
    sequence: u64,
    message: Message,
    payload_bytes: usize,
    sha256: String,
}
struct SenderState {
    ready: bool,
    position: u64,
    eof: Vec<bool>,
    ended: bool,
}
pub struct HashChannel {
    channel: Channel,
    spec: StreamSpec,
    state: Mutex<SenderState>,
}
impl HashChannel {
    pub fn new(binding: Binding, spec: StreamSpec) -> Result<Self> {
        for id in [
            &binding.job_id,
            &binding.edge_id,
            &binding.coordinator_id,
            &binding.producer_instance,
            &binding.producer_attempt,
            &binding.consumer_instance,
            &binding.consumer_attempt,
        ] {
            if id.is_empty() || id.len() > 256 {
                return Err(error("invalid hash channel identity"));
            }
        }
        let eof = spec.eof.clone();
        Ok(Self {
            channel: Channel::new(binding),
            spec,
            state: Mutex::new(SenderState {
                ready: false,
                position: 0,
                eof,
                ended: false,
            }),
        })
    }
    pub fn spec(&self) -> &StreamSpec {
        &self.spec
    }
    pub fn pull(&self, request: &Pull) -> Result<Option<Arc<Vec<u8>>>> {
        self.channel.pull(request)
    }
    pub fn stats(&self) -> ChannelStats {
        self.channel.stats()
    }
    pub fn abort(&self, e: Error) {
        self.channel.abort(e);
    }
    pub fn binding(&self) -> &Binding {
        self.channel.binding()
    }
    fn send(
        &self,
        message: Message,
        payload: Vec<u8>,
        control: &dyn ExecutionControl,
    ) -> Result<u64> {
        if payload.len() > FRAME_LIMIT {
            return Err(error("hash payload exceeds frame limit"));
        }
        let end = matches!(message, Message::End { .. });
        self.channel.send_frame_sequence(
            payload,
            control,
            false,
            end,
            |sequence, payload_bytes, sha256| {
                serde_json::to_vec(&Packet {
                    version: VERSION,
                    binding: self.binding().clone(),
                    spec_sha256: self.spec.fingerprint.clone(),
                    sequence,
                    message,
                    payload_bytes,
                    sha256,
                })
                .map_err(error)
            },
        )
    }
    pub fn ready(&self, control: &dyn ExecutionControl) -> Result<u64> {
        let mut s = self.state.lock().unwrap();
        if s.ready {
            return Err(error("hash Ready duplicated"));
        }
        let seq = self.send(Message::Ready, vec![], control)?;
        s.ready = true;
        Ok(seq)
    }
    pub fn input(&self, record: &KeyedInput, control: &dyn ExecutionControl) -> Result<()> {
        self.spec.input(record)?;
        let mut s = self.state.lock().unwrap();
        if !s.ready
            || s.ended
            || s.position.checked_add(1) != Some(record.sequence)
            || s.eof[record.source_port]
        {
            return Err(error("hash input stream/EOF violation"));
        }
        let bytes = change_batch::encode(
            self.spec.plan.input_schema(record.source_port)?,
            std::slice::from_ref(&record.change),
            FRAME_LIMIT,
        )?;
        self.send(
            Message::Input {
                position: record.sequence,
                group: record.group,
                source_port: record.source_port,
                group_sequence: record.group_sequence,
            },
            bytes,
            control,
        )?;
        s.position = record.sequence;
        Ok(())
    }
    pub fn output(&self, record: &KeyedOutput, control: &dyn ExecutionControl) -> Result<()> {
        self.spec.output(record)?;
        let mut s = self.state.lock().unwrap();
        if !s.ready || s.ended || s.position.checked_add(1) != Some(record.sequence) {
            return Err(error("hash output stream violation"));
        }
        let bytes = change_batch::encode(
            self.spec.plan.output_schema(),
            std::slice::from_ref(&record.change),
            FRAME_LIMIT,
        )?;
        self.send(
            Message::Output {
                position: record.sequence,
                group: record.group,
                group_sequence: record.group_sequence,
            },
            bytes,
            control,
        )?;
        s.position = record.sequence;
        Ok(())
    }
    pub fn source_end(&self, port: usize, control: &dyn ExecutionControl) -> Result<u64> {
        let mut s = self.state.lock().unwrap();
        if !s.ready
            || s.ended
            || self.spec.side != Side::Input
            || s.eof.get(port).is_none_or(|e| *e)
        {
            return Err(error("hash Source EOF duplicated or invalid"));
        }
        let seq = self.send(
            Message::SourceEnd {
                position: s.position,
                source_port: port,
            },
            vec![],
            control,
        )?;
        s.eof[port] = true;
        Ok(seq)
    }
    pub fn boundary(&self, control: &dyn ExecutionControl) -> Result<u64> {
        let s = self.state.lock().unwrap();
        if !s.ready || s.ended || self.spec.side != Side::Output {
            return Err(error("invalid hash output boundary"));
        }
        self.send(
            Message::Boundary {
                position: s.position,
            },
            vec![],
            control,
        )
    }
    pub fn barrier(&self, mark: &InputBarrier, control: &dyn ExecutionControl) -> Result<u64> {
        let s = self.state.lock().unwrap();
        if !s.ready || s.ended {
            return Err(error("hash Barrier outside live stream"));
        }
        let purpose = match mark.purpose {
            BarrierPurpose::Checkpoint => "checkpoint",
            BarrierPurpose::Savepoint => "savepoint",
            BarrierPurpose::Stop => "stop",
        };
        self.send(
            Message::Barrier {
                position: s.position,
                epoch: mark.epoch,
                purpose: purpose.into(),
                correlation_id: mark.correlation_id.clone(),
            },
            vec![],
            control,
        )
    }
    pub fn end(&self, control: &dyn ExecutionControl) -> Result<u64> {
        let mut s = self.state.lock().unwrap();
        if !s.ready || s.ended || self.spec.side == Side::Input && s.eof.iter().any(|e| !*e) {
            return Err(error("hash End precedes logical EOF or is duplicated"));
        }
        let seq = self.send(
            Message::End {
                position: s.position,
            },
            vec![],
            control,
        )?;
        s.ended = true;
        Ok(seq)
    }
    pub fn wait(&self, sequence: u64, control: &dyn ExecutionControl) -> Result<()> {
        self.channel.wait_acknowledged(sequence, control)
    }
}
pub struct HashFanout {
    channels: Vec<Arc<HashChannel>>,
}
pub struct FanoutFence {
    sequences: Vec<u64>,
    streams: Vec<(Binding, String)>,
}
impl HashFanout {
    pub fn enqueue_ready(&self, c: &dyn ExecutionControl) -> Result<FanoutFence> {
        self.enqueue(|ch| ch.ready(c))
    }
    pub fn enqueue_end(&self, c: &dyn ExecutionControl) -> Result<FanoutFence> {
        self.enqueue(|ch| ch.end(c))
    }
    fn enqueue(&self, send: impl Fn(&HashChannel) -> Result<u64>) -> Result<FanoutFence> {
        let sequences = self
            .channels
            .iter()
            .map(|c| send(c))
            .collect::<Result<Vec<_>>>()?;
        Ok(FanoutFence {
            sequences,
            streams: self.streams(),
        })
    }
    fn streams(&self) -> Vec<(Binding, String)> {
        self.channels
            .iter()
            .map(|c| (c.binding().clone(), c.spec.fingerprint.clone()))
            .collect()
    }
    pub fn enqueue_barrier(
        &self,
        mark: &InputBarrier,
        control: &dyn ExecutionControl,
    ) -> Result<FanoutFence> {
        let mut sequences = vec![];
        for c in &self.channels {
            sequences.push(c.barrier(mark, control)?);
        }
        Ok(FanoutFence {
            sequences,
            streams: self.streams(),
        })
    }
    pub fn wait_fence(&self, fence: &FanoutFence, control: &dyn ExecutionControl) -> Result<()> {
        if fence.sequences.len() != self.channels.len() || fence.streams != self.streams() {
            return Err(error("foreign fanout fence"));
        }
        for (c, s) in self.channels.iter().zip(&fence.sequences) {
            c.wait(*s, control)?;
        }
        Ok(())
    }
    pub fn new(
        plan: KeyedStagePlan,
        bindings: Vec<Binding>,
        eof: Vec<bool>,
        floor: u64,
    ) -> Result<Self> {
        if bindings.len() != usize::from(plan.spec().layout.parallelism) {
            return Err(error("hash fanout missing owners"));
        }
        let first = &bindings[0];
        let mut consumers = std::collections::BTreeSet::new();
        let mut edges = std::collections::BTreeSet::new();
        for b in &bindings {
            if b.job_id != first.job_id
                || b.coordinator_id != first.coordinator_id
                || b.producer_attempt != first.producer_attempt
                || b.producer_instance != first.producer_instance
                || !consumers.insert(b.consumer_attempt.clone())
                || !edges.insert(b.edge_id.clone())
            {
                return Err(error("hash fanout bindings are not a unique owner set"));
            }
        }
        let channels = bindings
            .into_iter()
            .enumerate()
            .map(|(owner, b)| {
                Ok(Arc::new(HashChannel::new(
                    b,
                    StreamSpec::new(plan.clone(), owner as u16, Side::Input, eof.clone(), floor)?,
                )?))
            })
            .collect::<Result<_>>()?;
        Ok(Self { channels })
    }
    pub fn channels(&self) -> &[Arc<HashChannel>] {
        &self.channels
    }
    pub fn input(&self, record: &KeyedInput, control: &dyn ExecutionControl) -> Result<()> {
        let owner = self.channels[0]
            .spec
            .plan
            .spec()
            .layout
            .owner(record.group)?;
        self.channels[usize::from(owner)].input(record, control)
    }
    pub fn ready(&self, control: &dyn ExecutionControl) -> Result<()> {
        self.broadcast(|c| c.ready(control), control)
    }
    pub fn barrier(&self, mark: &InputBarrier, control: &dyn ExecutionControl) -> Result<()> {
        self.broadcast(|c| c.barrier(mark, control), control)
    }
    pub fn source_end(&self, port: usize, control: &dyn ExecutionControl) -> Result<()> {
        self.broadcast(|c| c.source_end(port, control), control)
    }
    pub fn end(&self, control: &dyn ExecutionControl) -> Result<()> {
        self.broadcast(|c| c.end(control), control)
    }
    fn broadcast(
        &self,
        send: impl Fn(&HashChannel) -> Result<u64>,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        let mut sequences = vec![];
        for channel in &self.channels {
            sequences.push(send(channel)?);
        }
        for (channel, seq) in self.channels.iter().zip(sequences) {
            channel.wait(seq, control)?;
        }
        Ok(())
    }
}
#[derive(Clone, Debug)]
pub enum Received {
    Ready,
    Input(KeyedInput),
    Output(KeyedOutput),
    SourceEnd(usize),
    Boundary,
    Barrier(InputBarrier),
    End,
    Replay,
}
#[derive(Clone)]
pub struct HashReceiver {
    binding: Binding,
    spec: StreamSpec,
    gate: InputGate,
    sequence: u64,
    position: u64,
    ack: u64,
    digest: String,
    pending: Option<Message>,
    eof: Vec<bool>,
}
impl HashReceiver {
    pub fn new(binding: Binding, spec: StreamSpec) -> Result<Self> {
        let gate = InputGate::resume_typed(&[(0, InputPositionKind::Changes)], spec.floor)?;
        let eof = spec.eof.clone();
        Ok(Self {
            binding,
            spec,
            gate,
            sequence: 0,
            position: 0,
            ack: 0,
            digest: String::new(),
            pending: None,
            eof,
        })
    }
    pub fn ack(&self) -> u64 {
        self.ack
    }
    pub fn position(&self) -> u64 {
        self.position
    }
    pub fn expect_barrier(&mut self, mark: &InputBarrier) -> Result<()> {
        self.gate.expect_barrier(mark)
    }
    pub fn accept(&mut self, bytes: &[u8]) -> Result<Received> {
        let mut next = self.clone();
        let result = next.accept_inner(bytes)?;
        *self = next;
        Ok(result)
    }
    fn accept_inner(&mut self, bytes: &[u8]) -> Result<Received> {
        if bytes.len() < 4 || bytes.len() > FRAME_LIMIT + HEADER_LIMIT + 4 {
            return Err(error("invalid hash frame size"));
        }
        let length = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
        if length > HEADER_LIMIT || length + 4 > bytes.len() {
            return Err(error("invalid hash header size"));
        }
        let p: Packet = serde_json::from_slice(&bytes[4..length + 4]).map_err(error)?;
        let payload = &bytes[length + 4..];
        if p.version != VERSION
            || p.binding != self.binding
            || p.spec_sha256 != self.spec.fingerprint
            || p.payload_bytes != payload.len()
            || p.sha256 != hash(payload)
        {
            return Err(error("hash profile, binding or payload mismatch"));
        }
        let digest = hash(bytes);
        if p.sequence == self.sequence && self.sequence > 0 {
            return if digest == self.digest {
                Ok(Received::Replay)
            } else {
                Err(error("conflicting hash frame replay"))
            };
        }
        if self.pending.is_some() || self.sequence.checked_add(1) != Some(p.sequence) {
            return Err(error("hash frame skips sequence or advances before apply"));
        }
        let (position, rows, batch_last, kind, event) = match &p.message {
            Message::Ready => (0, 0, true, InputEventKind::Ready, Received::Ready),
            Message::Input {
                position,
                group,
                source_port,
                group_sequence,
            } => {
                let rows = change_batch::decode(
                    self.spec.plan.input_schema(*source_port)?,
                    payload,
                    FRAME_LIMIT,
                )?;
                if rows.len() != 1 || self.eof.get(*source_port).is_none_or(|e| *e) {
                    return Err(error("invalid hash input rows or EOF"));
                }
                let record = KeyedInput {
                    sequence: *position,
                    group: *group,
                    source_port: *source_port,
                    group_sequence: *group_sequence,
                    change: rows.into_iter().next().unwrap(),
                };
                self.spec.input(&record)?;
                (
                    *position,
                    1,
                    true,
                    InputEventKind::Data,
                    Received::Input(record),
                )
            }
            Message::Output {
                position,
                group,
                group_sequence,
            } => {
                let rows =
                    change_batch::decode(self.spec.plan.output_schema(), payload, FRAME_LIMIT)?;
                if rows.len() != 1 {
                    return Err(error("invalid hash output row count"));
                }
                let record = KeyedOutput {
                    sequence: *position,
                    group: *group,
                    group_sequence: *group_sequence,
                    change: rows.into_iter().next().unwrap(),
                };
                self.spec.output(&record)?;
                (
                    *position,
                    1,
                    false,
                    InputEventKind::Data,
                    Received::Output(record),
                )
            }
            Message::SourceEnd {
                position,
                source_port,
            } => {
                if self.spec.side != Side::Input || self.eof.get(*source_port).is_none_or(|e| *e) {
                    return Err(error("invalid hash logical Source EOF"));
                }
                self.eof[*source_port] = true;
                (
                    *position,
                    0,
                    true,
                    InputEventKind::Progress,
                    Received::SourceEnd(*source_port),
                )
            }
            Message::Boundary { position } => {
                if self.spec.side != Side::Output {
                    return Err(error("input stream has an output boundary"));
                }
                (
                    *position,
                    0,
                    true,
                    InputEventKind::TransitionEnd,
                    Received::Boundary,
                )
            }
            Message::Barrier { position, .. } => {
                let mark = p.message.mark()?;
                if self.gate.pending_barrier() != Some(&mark) {
                    return Err(error("unsolicited hash Barrier"));
                }
                (
                    *position,
                    0,
                    true,
                    InputEventKind::Barrier(mark.clone()),
                    Received::Barrier(mark),
                )
            }
            Message::End { position } => {
                if self.spec.side == Side::Input && self.eof.iter().any(|e| !*e) {
                    return Err(error("hash End precedes Source EOF"));
                }
                (*position, 0, true, InputEventKind::End, Received::End)
            }
        };
        if rows == 0 && !payload.is_empty() {
            return Err(error("hash control carries data"));
        }
        if rows == 1 && self.position.checked_add(1) != Some(position)
            || rows == 0 && position != self.position
        {
            return Err(error("hash data cursor mismatch"));
        }
        self.gate.accept(
            0,
            &InputEvent {
                sequence: p.sequence,
                record_position: position,
                rows,
                batch_last,
                watermark: None,
                kind,
            },
        )?;
        self.sequence = p.sequence;
        self.position = position;
        self.digest = digest;
        self.pending = Some(p.message);
        Ok(event)
    }
    /// Call only after the owner/merger has applied the record. Barrier release
    /// uses its explicit durable-round completion method instead.
    pub fn applied(&mut self) -> Result<()> {
        if self.pending.is_none() || matches!(self.pending, Some(Message::Barrier { .. })) {
            return Err(error("no applicable hash record"));
        }
        self.pending = None;
        self.ack = self.sequence;
        Ok(())
    }
    pub fn barrier_committed(&mut self, mark: &InputBarrier) -> Result<()> {
        if !matches!(self.pending, Some(Message::Barrier { .. }))
            || self.gate.aligned_cut()?.barrier != *mark
        {
            return Err(error("hash Barrier release does not match held cut"));
        }
        self.gate.complete(mark)?;
        self.pending = None;
        self.ack = self.sequence;
        Ok(())
    }
}

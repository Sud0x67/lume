//! Compute RowOp data protocol 28. This is a transport component; no Worker
//! admission route or SQL layout is enabled until global task decisions exist.
pub use crate::channel::{Binding, ChannelStats, Pull};
use crate::{
    channel::{Channel, FRAME_LIMIT, HEADER_LIMIT},
    multi_wire::Barrier,
};
use lume_application::*;
use lume_core::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Arc;
pub const VERSION: u32 = 28;
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Message {
    Ready {
        position: u64,
    },
    Data {
        start: u64,
        rows: u64,
        batch_last: bool,
    },
    Boundary {
        position: u64,
    },
    Barrier {
        position: u64,
        epoch: u64,
        snapshot: Snapshot,
    },
    End {
        position: u64,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub kind: String,
    pub correlation_id: Option<String>,
}
impl Snapshot {
    fn from_command(c: &SnapshotCommand) -> Result<Self> {
        if c.kind == SnapshotKind::Final {
            return Err(Error::validation("Final is not a Compute Barrier"));
        }
        Ok(Self {
            kind: match c.kind {
                SnapshotKind::Checkpoint => "checkpoint",
                SnapshotKind::Savepoint => "savepoint",
                SnapshotKind::Stop => "stop",
                SnapshotKind::Final => unreachable!(),
            }
            .into(),
            correlation_id: c.correlation_id.clone(),
        })
    }
    fn mark(&self, epoch: u64) -> Result<InputBarrier> {
        let kind = match self.kind.as_str() {
            "checkpoint" => SnapshotKind::Checkpoint,
            "savepoint" => SnapshotKind::Savepoint,
            "stop" => SnapshotKind::Stop,
            _ => return Err(err("invalid Compute Barrier purpose")),
        };
        Barrier::new(
            epoch,
            &SnapshotCommand {
                kind,
                correlation_id: self.correlation_id.clone(),
            },
        )?
        .mark()
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Packet {
    pub version: u32,
    pub binding: Binding,
    pub sequence: u64,
    pub schema_sha256: String,
    pub message: Message,
    pub payload_bytes: usize,
    pub sha256: String,
}
fn err(e: impl std::fmt::Display) -> Error {
    Error::validation(e.to_string())
}
fn hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn schema_hash(schema: &Schema, mode: &ChangelogMode) -> Result<String> {
    let mode = match mode {
        ChangelogMode::Append => "append",
        ChangelogMode::Retract => "retract",
        _ => return Err(Error::unsupported("Compute Upsert needs normalization")),
    };
    Ok(hash(
        &serde_json::to_vec(&(
            1u32,
            "change_edge",
            schema
                .iter()
                .map(lume_engine::wire::v1::Field::from)
                .collect::<Vec<_>>(),
            mode,
        ))
        .map_err(err)?,
    ))
}
pub struct ChangeChannel {
    channel: Channel,
    schema: Schema,
    mode: ChangelogMode,
    fingerprint: String,
}
impl ChangeChannel {
    pub fn enqueue_ready(&self, position: u64, control: &dyn ExecutionControl) -> Result<u64> {
        self.send_sequence(Message::Ready { position }, vec![], false, control)
    }
    pub fn enqueue_barrier(
        &self,
        position: u64,
        epoch: u64,
        command: &SnapshotCommand,
        control: &dyn ExecutionControl,
    ) -> Result<u64> {
        let snapshot = Snapshot::from_command(command)?;
        snapshot.mark(epoch)?;
        self.send_sequence(
            Message::Barrier {
                position,
                epoch,
                snapshot,
            },
            vec![],
            false,
            control,
        )
    }
    pub fn enqueue_end(&self, position: u64, control: &dyn ExecutionControl) -> Result<u64> {
        self.send_sequence(Message::End { position }, vec![], false, control)
    }
    pub fn wait(&self, sequence: u64, control: &dyn ExecutionControl) -> Result<()> {
        self.channel.wait_acknowledged(sequence, control)
    }
    pub fn new(binding: Binding, schema: Schema, mode: ChangelogMode) -> Result<Self> {
        Ok(Self {
            fingerprint: schema_hash(&schema, &mode)?,
            channel: Channel::new(binding),
            schema,
            mode,
        })
    }
    pub fn pull(&self, p: &Pull) -> Result<Option<Arc<Vec<u8>>>> {
        self.channel.pull(p)
    }
    pub fn binding(&self) -> &Binding {
        self.channel.binding()
    }
    pub fn stats(&self) -> ChannelStats {
        self.channel.stats()
    }
    pub fn abort(&self, e: Error) {
        self.channel.abort(e)
    }
    fn send(
        &self,
        message: Message,
        payload: Vec<u8>,
        gated: bool,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        self.send_sequence(message, payload, gated, control)
            .map(|_| ())
    }
    fn send_sequence(
        &self,
        message: Message,
        payload: Vec<u8>,
        gated: bool,
        control: &dyn ExecutionControl,
    ) -> Result<u64> {
        if payload.len() > FRAME_LIMIT {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "Compute frame exceeds payload limit",
            ));
        }
        let end = matches!(message, Message::End { .. });
        self.channel.send_frame_sequence(
            payload,
            control,
            gated,
            end,
            |sequence, payload_bytes, sha256| {
                serde_json::to_vec(&Packet {
                    version: VERSION,
                    binding: self.channel.binding().clone(),
                    sequence,
                    schema_sha256: self.fingerprint.clone(),
                    message,
                    payload_bytes,
                    sha256,
                })
                .map_err(err)
            },
        )
    }
    pub fn ready(&self, position: u64, control: &dyn ExecutionControl) -> Result<()> {
        self.send(Message::Ready { position }, vec![], true, control)
    }
    pub fn data(
        &self,
        start: u64,
        changes: &[Change],
        batch_last: bool,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        if start == 0
            || self.mode == ChangelogMode::Append && changes.iter().any(|c| c.op != RowOp::Insert)
        {
            return Err(Error::validation("Compute data position/mode mismatch"));
        }
        self.send(
            Message::Data {
                start,
                rows: changes.len() as u64,
                batch_last,
            },
            lume_engine::change_batch::encode(&self.schema, changes, FRAME_LIMIT)?,
            false,
            control,
        )
    }
    /// A stateful transition may finish by filtering its remaining rows. Close
    /// the output transition explicitly even when there is no final data row.
    pub fn boundary(&self, position: u64, control: &dyn ExecutionControl) -> Result<()> {
        self.send(Message::Boundary { position }, vec![], false, control)
    }
    pub fn barrier(
        &self,
        position: u64,
        epoch: u64,
        command: &SnapshotCommand,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        let snapshot = Snapshot::from_command(command)?;
        snapshot.mark(epoch)?;
        self.send(
            Message::Barrier {
                position,
                epoch,
                snapshot,
            },
            vec![],
            true,
            control,
        )
    }
    pub fn end(&self, position: u64, control: &dyn ExecutionControl) -> Result<()> {
        self.send(Message::End { position }, vec![], true, control)
    }
}
#[derive(Clone, Debug)]
pub enum Received {
    Ready,
    Data(Vec<Change>),
    Boundary,
    Barrier(InputBarrier),
    End,
    Replay,
}
#[derive(Clone)]
pub struct ChangeReceiver {
    binding: Binding,
    schema: Schema,
    mode: ChangelogMode,
    fingerprint: String,
    expected: u64,
    position: u64,
    sequence: u64,
    ack: u64,
    gate: InputGate,
    frame_hash: String,
    pending: Option<Message>,
    event: Option<InputEvent>,
}
impl ChangeReceiver {
    pub fn new(
        binding: Binding,
        schema: Schema,
        mode: ChangelogMode,
        expected: u64,
        floor: u64,
    ) -> Result<Self> {
        Ok(Self {
            fingerprint: schema_hash(&schema, &mode)?,
            binding,
            schema,
            mode,
            expected,
            position: expected,
            sequence: 0,
            ack: 0,
            gate: InputGate::resume_typed(&[(0, InputPositionKind::Changes)], floor)?,
            frame_hash: String::new(),
            pending: None,
            event: None,
        })
    }
    pub fn event(&self) -> Option<&InputEvent> {
        self.event.as_ref()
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
            return Err(err("Compute frame length is invalid"));
        }
        let length = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
        if length > HEADER_LIMIT || length + 4 > bytes.len() {
            return Err(err("Compute header length is invalid"));
        }
        let packet: Packet = serde_json::from_slice(&bytes[4..4 + length]).map_err(err)?;
        let payload = &bytes[4 + length..];
        if packet.version != VERSION
            || packet.binding != self.binding
            || packet.schema_sha256 != self.fingerprint
        {
            return Err(err("Compute frame profile/binding/schema mismatch"));
        }
        if packet.payload_bytes != payload.len() || packet.sha256 != hash(payload) {
            return Err(err("Compute payload integrity mismatch"));
        }
        let digest = hash(bytes);
        if packet.sequence == self.sequence && self.sequence != 0 {
            return if digest == self.frame_hash {
                Ok(Received::Replay)
            } else {
                Err(err("conflicting Compute frame replay"))
            };
        }
        if self.pending.is_some() || self.sequence.checked_add(1) != Some(packet.sequence) {
            return Err(err(
                "Compute input advances before acknowledgement or skips sequence",
            ));
        }
        let (position, rows, batch_last, kind, received) = match &packet.message {
            Message::Ready { position } => {
                if *position != self.expected {
                    return Err(err("Compute Ready differs from decided input cursor"));
                }
                (*position, 0, true, InputEventKind::Ready, Received::Ready)
            }
            Message::Data {
                start,
                rows,
                batch_last,
            } => {
                let changes =
                    lume_engine::change_batch::decode(&self.schema, payload, FRAME_LIMIT)?;
                if self.position.checked_add(1) != Some(*start)
                    || *rows != changes.len() as u64
                    || self.mode == ChangelogMode::Append
                        && changes.iter().any(|c| c.op != RowOp::Insert)
                {
                    return Err(err("Compute RowOp batch cursor/count/mode mismatch"));
                }
                let position = self
                    .position
                    .checked_add(*rows)
                    .ok_or_else(|| err("Compute position overflow"))?;
                (
                    position,
                    *rows,
                    *batch_last,
                    InputEventKind::Data,
                    Received::Data(changes),
                )
            }
            Message::Boundary { position } => (
                *position,
                0,
                true,
                InputEventKind::TransitionEnd,
                Received::Boundary,
            ),
            Message::Barrier {
                position,
                epoch,
                snapshot,
            } => {
                let mark = snapshot.mark(*epoch)?;
                if self.gate.pending_barrier() != Some(&mark) {
                    return Err(err("unsolicited Compute Barrier"));
                }
                (
                    *position,
                    0,
                    true,
                    InputEventKind::Barrier(mark.clone()),
                    Received::Barrier(mark),
                )
            }
            Message::End { position } => (*position, 0, true, InputEventKind::End, Received::End),
        };
        if !matches!(packet.message, Message::Data { .. }) && !payload.is_empty() {
            return Err(err("control frame has a payload"));
        }
        let event = InputEvent {
            sequence: packet.sequence,
            record_position: position,
            rows,
            batch_last,
            watermark: None,
            kind,
        };
        self.gate.accept(0, &event)?;
        self.event = Some(event);
        self.sequence = packet.sequence;
        self.position = position;
        self.frame_hash = digest;
        self.pending = Some(packet.message);
        Ok(received)
    }
    /// Called after the owning task validates state/output and reports Ready.
    pub fn ready_applied(&mut self) -> Result<()> {
        if !matches!(self.pending, Some(Message::Ready { .. })) {
            return Err(err("no held Compute Ready"));
        }
        self.release();
        Ok(())
    }
    /// Called after the receiving program consumes this fragment. A fragment
    /// ACK frees bytes; batch_last still fences the next global Barrier.
    pub fn data_applied(&mut self) -> Result<()> {
        if !matches!(self.pending, Some(Message::Data { .. })) {
            return Err(err("no held Compute data"));
        }
        self.release();
        Ok(())
    }
    pub fn transition_applied(&mut self) -> Result<()> {
        if !matches!(self.pending, Some(Message::Boundary { .. })) {
            return Err(err("no held Compute transition boundary"));
        }
        self.release();
        Ok(())
    }
    pub fn barrier_committed(&mut self, mark: &InputBarrier) -> Result<()> {
        if !matches!(self.pending, Some(Message::Barrier { .. }))
            || self.gate.aligned_cut()?.barrier != *mark
        {
            return Err(err("Compute Barrier completion mismatch"));
        }
        self.gate.complete(mark)?;
        self.release();
        Ok(())
    }
    pub fn end_applied(&mut self) -> Result<()> {
        if !matches!(self.pending, Some(Message::End { .. })) {
            return Err(err("no held Compute End"));
        }
        self.release();
        Ok(())
    }
    fn release(&mut self) {
        self.ack = self.sequence;
        self.pending = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::{Read, Write},
        net::{TcpListener, TcpStream},
        thread,
        time::{Duration, Instant},
    };
    struct Control;
    impl ExecutionControl for Control {
        fn cancelled(&self) -> bool {
            false
        }
    }
    fn binding() -> Binding {
        Binding {
            job_id: "job".into(),
            edge_id: "compute-0-1".into(),
            coordinator_id: "owner".into(),
            producer_instance: "worker-a".into(),
            producer_attempt: "compute-a".into(),
            consumer_instance: "worker-b".into(),
            consumer_attempt: "compute-b".into(),
        }
    }
    fn schema() -> Schema {
        vec![Field {
            name: "k".into(),
            data_type: LogicalType::Int64,
            nullable: false,
            computed: None,
        }]
    }
    fn mark() -> InputBarrier {
        InputBarrier {
            epoch: 1,
            purpose: BarrierPurpose::Savepoint,
            correlation_id: Some("save".into()),
        }
    }
    fn query(address: std::net::SocketAddr, p: Option<Pull>) -> Vec<u8> {
        let mut socket = TcpStream::connect(address).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let bytes = serde_json::to_vec(&p).unwrap();
        socket
            .write_all(&(bytes.len() as u32).to_le_bytes())
            .unwrap();
        socket.write_all(&bytes).unwrap();
        let mut length = [0; 4];
        socket.read_exact(&mut length).unwrap();
        let mut result = vec![0; u32::from_le_bytes(length) as usize];
        socket.read_exact(&mut result).unwrap();
        result
    }
    fn pull(address: std::net::SocketAddr, ack: u64) -> Vec<u8> {
        let until = Instant::now() + Duration::from_secs(5);
        loop {
            let bytes = query(
                address,
                Some(Pull {
                    binding: binding(),
                    ack,
                    credit_bytes: 2 * 1024 * 1024,
                }),
            );
            if !bytes.is_empty() {
                return bytes;
            }
            assert!(Instant::now() < until);
            thread::yield_now();
        }
    }
    fn packet(bytes: &[u8]) -> Packet {
        let len = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
        serde_json::from_slice(&bytes[4..4 + len]).unwrap()
    }
    fn frame(packet: &Packet) -> Vec<u8> {
        let header = serde_json::to_vec(packet).unwrap();
        let mut bytes = (header.len() as u32).to_le_bytes().to_vec();
        bytes.extend(header);
        bytes
    }
    #[test]
    fn tcp_compute_changes_hold_ready_and_barrier_and_replay_without_duplicate_delivery() {
        let channel =
            Arc::new(ChangeChannel::new(binding(), schema(), ChangelogMode::Retract).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn({
            let channel = channel.clone();
            move || {
                for socket in listener.incoming() {
                    let mut socket = socket.unwrap();
                    let mut len = [0; 4];
                    socket.read_exact(&mut len).unwrap();
                    let n = u32::from_le_bytes(len) as usize;
                    assert!(n < 65536);
                    let mut bytes = vec![0; n];
                    socket.read_exact(&mut bytes).unwrap();
                    let p: Option<Pull> = serde_json::from_slice(&bytes).unwrap();
                    let bytes = p.as_ref().and_then(|p| channel.pull(p).unwrap());
                    let result = bytes.as_deref().map_or(&[][..], |b| b.as_slice());
                    socket
                        .write_all(&(result.len() as u32).to_le_bytes())
                        .unwrap();
                    socket.write_all(result).unwrap();
                    if p.is_none() {
                        break;
                    }
                }
            }
        });
        let producer = thread::spawn({
            let channel = channel.clone();
            move || {
                channel.ready(0, &Control).unwrap();
                channel
                    .data(
                        1,
                        &[Change {
                            op: RowOp::Insert,
                            row: vec![Value::Int(1)],
                        }],
                        false,
                        &Control,
                    )
                    .unwrap();
                channel
                    .data(
                        2,
                        &[
                            Change {
                                op: RowOp::UpdateBefore,
                                row: vec![Value::Int(1)],
                            },
                            Change {
                                op: RowOp::UpdateAfter,
                                row: vec![Value::Int(2)],
                            },
                        ],
                        false,
                        &Control,
                    )
                    .unwrap();
                channel.boundary(3, &Control).unwrap();
                channel
                    .barrier(
                        3,
                        1,
                        &SnapshotCommand {
                            kind: SnapshotKind::Savepoint,
                            correlation_id: Some("save".into()),
                        },
                        &Control,
                    )
                    .unwrap();
                channel.end(3, &Control).unwrap();
            }
        });
        let mut receiver =
            ChangeReceiver::new(binding(), schema(), ChangelogMode::Retract, 0, 0).unwrap();
        let ready = pull(address, 0);
        assert!(matches!(receiver.accept(&ready).unwrap(), Received::Ready));
        assert_eq!(receiver.ack(), 0);
        assert!(matches!(
            receiver.accept(&pull(address, 0)).unwrap(),
            Received::Replay
        ));
        receiver.ready_applied().unwrap();
        let data = pull(address, receiver.ack());
        let mut bad = data.clone();
        *bad.last_mut().unwrap() ^= 1;
        assert!(receiver.accept(&bad).is_err());
        assert_eq!(receiver.ack(), 1);
        let Received::Data(first) = receiver.accept(&data).unwrap() else {
            panic!()
        };
        assert_eq!(first[0].op, RowOp::Insert);
        receiver.data_applied().unwrap();
        receiver.expect_barrier(&mark()).unwrap();
        let mut split = packet(&data);
        split.sequence = 3;
        split.message = Message::Barrier {
            position: 1,
            epoch: 1,
            snapshot: Snapshot {
                kind: "savepoint".into(),
                correlation_id: Some("save".into()),
            },
        };
        split.payload_bytes = 0;
        split.sha256 = hash(&[]);
        assert!(receiver.accept(&frame(&split)).is_err());
        assert_eq!(receiver.ack(), 2);
        let Received::Data(pair) = receiver.accept(&pull(address, receiver.ack())).unwrap() else {
            panic!()
        };
        assert_eq!(
            pair.iter().map(|c| c.op).collect::<Vec<_>>(),
            [RowOp::UpdateBefore, RowOp::UpdateAfter]
        );
        assert_eq!(receiver.position(), 3);
        receiver.data_applied().unwrap();
        assert!(matches!(
            receiver.accept(&pull(address, receiver.ack())).unwrap(),
            Received::Boundary
        ));
        receiver.transition_applied().unwrap();
        let barrier = pull(address, receiver.ack());
        assert!(matches!(
            receiver.accept(&barrier).unwrap(),
            Received::Barrier(_)
        ));
        assert_eq!(receiver.ack(), 4);
        assert!(matches!(
            receiver.accept(&pull(address, 4)).unwrap(),
            Received::Replay
        ));
        assert!(receiver.data_applied().is_err());
        let mut wrong = mark();
        wrong.epoch = 2;
        assert!(receiver.barrier_committed(&wrong).is_err());
        assert_eq!(receiver.ack(), 4);
        receiver.barrier_committed(&mark()).unwrap();
        assert!(matches!(
            receiver.accept(&pull(address, 5)).unwrap(),
            Received::End
        ));
        receiver.end_applied().unwrap();
        query(
            address,
            Some(Pull {
                binding: binding(),
                ack: 6,
                credit_bytes: 2 * 1024 * 1024,
            }),
        );
        producer.join().unwrap();
        assert!(channel.stats().released);
        assert_eq!(channel.stats().pending_bytes, 0);
        query(address, None);
        server.join().unwrap();
    }
    #[test]
    fn compute_ready_is_bound_to_profile_schema_mode_attempt_and_saved_position() {
        let channel = ChangeChannel::new(binding(), schema(), ChangelogMode::Retract).unwrap();
        assert!(
            channel
                .data(
                    0,
                    &[Change {
                        op: RowOp::Insert,
                        row: vec![Value::Int(1)]
                    }],
                    true,
                    &Control
                )
                .is_err()
        );
        assert!(ChangeChannel::new(binding(), schema(), ChangelogMode::Upsert(vec![0])).is_err());
        let mut receiver =
            ChangeReceiver::new(binding(), schema(), ChangelogMode::Retract, 7, 3).unwrap();
        let original = Packet {
            version: VERSION,
            binding: binding(),
            sequence: 1,
            schema_sha256: schema_hash(&schema(), &ChangelogMode::Retract).unwrap(),
            message: Message::Ready { position: 7 },
            payload_bytes: 0,
            sha256: hash(&[]),
        };
        for variant in 0..5 {
            let mut p = original.clone();
            match variant {
                0 => p.version = 21,
                1 => p.binding.consumer_attempt = "stale".into(),
                2 => p.schema_sha256 = "bad".into(),
                3 => p.message = Message::Ready { position: 6 },
                _ => p.sequence = 2,
            };
            assert!(receiver.accept(&frame(&p)).is_err());
            assert_eq!(receiver.ack(), 0);
        }
        assert!(matches!(
            receiver.accept(&frame(&original)).unwrap(),
            Received::Ready
        ));
        receiver.ready_applied().unwrap();
        assert!(receiver.expect_barrier(&mark()).is_err());
        let mut next = mark();
        next.epoch = 4;
        receiver.expect_barrier(&next).unwrap();
    }
}

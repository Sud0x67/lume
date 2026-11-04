//! Receiver-side Barrier gating. Data validation remains shared with v2.
use crate::channel::{self, Packet3, Pull, RemoteInput};
use lume_application::*;
use lume_core::*;
use lume_engine::{
    source::{InputPoll, SourceState},
    task_input::TaskInput,
};
use std::time::{Duration, Instant};
pub struct RemoteInput3 {
    inner: RemoteInput,
    pending: Option<SnapshotCommand>,
    held: Option<(SnapshotCommand, InputBarrier)>,
    gate: InputGate,
}
impl RemoteInput3 {
    pub fn new(inner: RemoteInput) -> Self {
        Self {
            inner,
            pending: None,
            held: None,
            gate: InputGate::new(&[0]).expect("one Source channel"),
        }
    }
    fn pull(&self) -> Result<Vec<u8>> {
        self.inner.http.bytes(
            format!(
                "{}/rpc/v3/tasks/{}/pull",
                self.inner.url, self.inner.binding.producer_attempt
            ),
            Some(&Pull {
                binding: self.inner.binding.clone(),
                ack: self.inner.ack,
                credit_bytes: channel::CAPACITY,
            }),
        )
    }
    fn receive(&mut self) -> Result<(InputPoll, String)> {
        if self.inner.control.cancelled() {
            return Err(Error::new(ErrorCode::Cancelled, "Barrier input cancelled"));
        }
        let until = Instant::now() + Duration::from_secs(5);
        let bytes = loop {
            match self.pull() {
                Ok(bytes) => break bytes,
                Err(_) if self.inner.control.cancelled() => {
                    return Err(Error::new(
                        ErrorCode::Cancelled,
                        "Barrier receive cancelled",
                    ));
                }
                Err(error) if error.code == ErrorCode::Io && Instant::now() < until => {
                    std::thread::sleep(Duration::from_millis(20))
                }
                Err(error) => return Err(error),
            }
        };
        if bytes.is_empty() {
            return Ok((InputPoll::Idle, "waiting".into()));
        }
        if bytes.len() < 4 {
            return Err(Error::validation("missing v3 data header"));
        }
        let length = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
        if length > channel::HEADER_LIMIT || length + 4 > bytes.len() {
            return Err(Error::validation("invalid v3 header length"));
        }
        let mut packet: Packet3 = serde_json::from_slice(&bytes[4..4 + length])
            .map_err(|error| Error::validation(error.to_string()))?;
        if packet.version != 3 {
            return Err(Error::unsupported("unknown Barrier packet version"));
        }
        let kind = packet.packet.kind.clone();
        if matches!(kind.as_str(), "ready" | "barrier") {
            if !packet.packet.batch_last || packet.packet.payload_bytes != 0 {
                return Err(Error::validation(
                    "Barrier must follow a complete Source batch",
                ));
            }
            packet.packet.kind = "progress".into();
        }
        let command = if kind == "barrier" {
            let command = packet
                .barrier
                .as_ref()
                .ok_or_else(|| Error::validation("missing Barrier request"))?
                .decode()?;
            if command.kind == SnapshotKind::Final {
                return Err(Error::validation("Final cannot be a Source Barrier"));
            }
            Some(command)
        } else if packet.barrier.is_some() {
            return Err(Error::validation("snapshot request outside Barrier"));
        } else {
            None
        };
        // v3 has one input and no global epoch on the wire. Its ordered local
        // rounds use the same gate as future multi-input protocols; they must
        // not be interpreted as cross-Source epoch identities.
        let mark = command
            .as_ref()
            .map(|command| Self::mark(self.gate.next_epoch()?, command))
            .transpose()?;
        let mut event = InputEvent {
            sequence: packet.packet.sequence,
            record_position: packet.packet.source.offset,
            rows: 0,
            batch_last: packet.packet.batch_last,
            watermark: packet.packet.watermark,
            kind: match kind.as_str() {
                "ready" => InputEventKind::Ready,
                "barrier" => InputEventKind::Barrier(mark.clone().unwrap()),
                "data" => InputEventKind::Data,
                "progress" => InputEventKind::Progress,
                "end" => InputEventKind::End,
                _ => return Err(Error::validation("unknown Barrier input event")),
            },
        };
        let polled = self
            .inner
            .accept_packet(packet.packet, &bytes[4 + length..])?;
        if let InputPoll::Batch(batch) = &polled {
            event.rows = batch.num_rows() as u64;
        }
        if let Err(error) = self.gate.accept(0, &event) {
            self.gate.fail();
            return Err(error);
        }
        if let Some(command) = command {
            self.pending = Some(command.clone());
            self.held = Some((command, mark.unwrap()));
        }
        if matches!(polled, InputPoll::End) {
            let _ = self.pull();
        }
        Ok((polled, kind))
    }
    fn mark(epoch: u64, command: &SnapshotCommand) -> Result<InputBarrier> {
        let purpose = match command.kind {
            SnapshotKind::Checkpoint => BarrierPurpose::Checkpoint,
            SnapshotKind::Savepoint => BarrierPurpose::Savepoint,
            SnapshotKind::Stop => BarrierPurpose::Stop,
            SnapshotKind::Final => {
                return Err(Error::validation("Final cannot be an input Barrier"));
            }
        };
        Ok(InputBarrier {
            epoch,
            purpose,
            correlation_id: command.correlation_id.clone(),
        })
    }
}
impl TaskInput for RemoteInput3 {
    fn checkpoint_participants(&self) -> usize {
        2
    }
    fn snapshot_cut(&self, kind: SnapshotKind) -> Result<SourceState> {
        if kind != SnapshotKind::Final {
            let cut = self.gate.aligned_cut()?;
            let held = self
                .held
                .as_ref()
                .ok_or_else(|| Error::validation("missing aligned Source command"))?;
            if held.0.kind != kind || cut.inputs[0].record_position != self.inner.snapshot()?.offset
            {
                return Err(Error::validation(
                    "Source snapshot differs from its aligned Barrier cut",
                ));
            }
        }
        self.snapshot()
    }
    fn initialize(&mut self, expected: Option<&SourceState>) -> Result<()> {
        loop {
            let (_, kind) = self.receive()?;
            match kind.as_str() {
                "ready" => break,
                "waiting" => std::thread::sleep(Duration::from_millis(10)),
                _ => return Err(Error::validation("Source data precedes Ready")),
            }
        }
        self.gate.initial_cut()?;
        if let Some(expected) = expected {
            let actual = self
                .inner
                .state
                .as_ref()
                .expect("Ready carries Source state");
            let encode = |state: &SourceState| {
                serde_json::to_vec(state).map_err(|error| Error::validation(error.to_string()))
            };
            if encode(actual)? != encode(expected)? {
                return Err(Error::validation(
                    "restored Source differs from the decided cut",
                ));
            }
        }
        Ok(())
    }
    fn coordinates_checkpoints(&self) -> bool {
        true
    }
    fn snapshot_command(&mut self) -> Option<SnapshotCommand> {
        self.pending.take()
    }
    fn snapshot_completed(&mut self, command: &SnapshotCommand) -> Result<()> {
        let Some((expected, mark)) = &self.held else {
            return Err(Error::validation(
                "snapshot completed without an input Barrier",
            ));
        };
        if expected != command || self.gate.aligned_cut()?.barrier != *mark {
            return Err(Error::validation(
                "snapshot completion differs from the held input command",
            ));
        }
        let mark = mark.clone();
        let until = Instant::now() + Duration::from_secs(5);
        loop {
            match self.pull() {
                Ok(_) => {
                    self.gate.complete(&mark)?;
                    self.held = None;
                    return Ok(());
                }
                Err(error) if error.code == ErrorCode::Io && Instant::now() < until => {
                    std::thread::sleep(Duration::from_millis(20))
                }
                Err(error) => return Err(error),
            }
        }
    }
    fn initialized(&self) -> bool {
        self.gate.initialized()
    }
    fn watermark_ready(&self) -> bool {
        self.gate.at_batch_boundary()
    }
    fn poll(&mut self) -> Result<InputPoll> {
        if self.gate.progress().ended {
            return Ok(InputPoll::End);
        }
        if !self.gate.can_poll(0) {
            return Err(Error::validation(
                "input advanced before Barrier snapshot completed",
            ));
        }
        let (polled, kind) = self.receive()?;
        if kind == "ready" {
            return Err(Error::validation("duplicate Source Ready"));
        }
        Ok(polled)
    }
    fn snapshot(&self) -> Result<SourceState> {
        self.inner.snapshot()
    }
    fn is_partitioned(&self) -> bool {
        self.inner.is_partitioned()
    }
    fn partition_watermark(&self, delay: i64) -> Option<i64> {
        if self.inner.is_partitioned() {
            self.gate.progress().watermark
        } else {
            self.inner.partition_watermark(delay)
        }
    }
    fn delay(&self, rows: usize) -> Duration {
        self.inner.delay(rows)
    }
}

#[cfg(test)]
#[path = "barrier_tests.rs"]
mod tests;

//! Held-ACK raw Source21 receiver for a staged SQL task. Legacy MultiInput keeps
//! its existing lifecycle; this receiver never treats a Source cursor as RowOp.
use crate::{
    channel::{self, Binding},
    multi_wire,
};
use lume_application::*;
use lume_core::*;
use lume_engine::{
    columnar::batch_rows,
    stream_state::{StreamCut, StreamLeafCut},
};
use sha2::{Digest, Sha256};

#[derive(Clone)]
pub(crate) struct RawReceiver {
    binding: Binding,
    source: SourcePlan,
    path: String,
    expected: Option<StreamLeafCut>,
    cut: Option<StreamLeafCut>,
    gate: InputGate,
    sequence: u64,
    ack: u64,
    frame_hash: String,
    event: Option<InputEvent>,
    pending: bool,
    budget: usize,
    protocol: u32,
}
pub(crate) enum Received {
    Control,
    Data(Vec<Change>),
    Replay,
}
fn error(e: impl std::fmt::Display) -> Error {
    Error::validation(e.to_string())
}
fn hash(b: &[u8]) -> String {
    format!("{:x}", Sha256::digest(b))
}
impl RawReceiver {
    pub fn new(
        binding: Binding,
        source: SourcePlan,
        path: String,
        expected: Option<StreamLeafCut>,
        floor: u64,
        budget: usize,
    ) -> Result<Self> {
        Self::with_protocol(binding, source, path, expected, floor, budget, 21)
    }
    pub fn with_protocol(
        binding: Binding,
        source: SourcePlan,
        path: String,
        expected: Option<StreamLeafCut>,
        floor: u64,
        budget: usize,
        protocol: u32,
    ) -> Result<Self> {
        if !matches!(protocol, 21 | multi_wire::PARTITIONED_RAW_VERSION) {
            return Err(error("unknown raw Source protocol"));
        }
        if protocol == 21
            && matches!(&source,SourcePlan::Table(t) if t.options.get("connector").is_some_and(|s|s=="kafka"))
        {
            return Err(Error::unsupported(
                "raw21 cannot carry Kafka partition cuts",
            ));
        }
        if let Some(c) = &expected {
            validate(&source, &path, c)?;
        }
        Ok(Self {
            binding,
            source,
            path,
            expected,
            cut: None,
            gate: InputGate::resume(&[0], floor)?,
            sequence: 0,
            ack: 0,
            frame_hash: String::new(),
            event: None,
            pending: false,
            budget,
            protocol,
        })
    }
    pub fn ack(&self) -> u64 {
        self.ack
    }
    pub fn cut(&self) -> Option<&StreamLeafCut> {
        self.cut.as_ref()
    }
    pub fn event(&self) -> Option<&InputEvent> {
        self.event.as_ref()
    }
    pub fn expect(&mut self, mark: &InputBarrier) -> Result<()> {
        self.gate.expect_barrier(mark)
    }
    pub fn accept(&mut self, bytes: &[u8]) -> Result<Received> {
        if bytes.len() < 4
            || bytes.len() > channel::FRAME_LIMIT + channel::HEADER_LIMIT + 4
            || bytes.len() > self.budget / 4
        {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "raw staged frame exceeds receive budget",
            ));
        }
        let len = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
        if len > channel::HEADER_LIMIT || len + 4 > bytes.len() {
            return Err(error("invalid raw staged header length"));
        }
        let packet: multi_wire::Packet21 =
            serde_json::from_slice(&bytes[4..4 + len]).map_err(error)?;
        let p = packet.packet;
        let payload = &bytes[4 + len..];
        if packet.version != self.protocol
            || p.version != 2
            || p.binding != self.binding
            || p.partitioned
            || p.watermark.is_some()
            || self.protocol == 21 && p.source.kafka.is_some()
        {
            return Err(error("raw staged profile/binding/partition mode mismatch"));
        }
        if p.payload_bytes != payload.len()
            || payload.len() > channel::FRAME_LIMIT
            || p.sha256 != hash(payload)
        {
            return Err(error("raw staged payload integrity mismatch"));
        }
        let digest = hash(bytes);
        if p.sequence == self.sequence && self.sequence != 0 {
            return if digest == self.frame_hash {
                Ok(Received::Replay)
            } else {
                Err(error("conflicting raw staged replay"))
            };
        }
        if self.pending || self.sequence.checked_add(1) != Some(p.sequence) {
            return Err(error(
                "raw staged input advances before ACK or skips a frame",
            ));
        }
        let (kind, changes) = match p.kind.as_str() {
            "ready" => (InputEventKind::Ready, None),
            "data" => {
                let batch = channel::decode_batch(&self.source.schema(), payload)?;
                let estimated = batch
                    .get_array_memory_size()
                    .saturating_mul(2)
                    .saturating_add(
                        batch.num_rows().saturating_mul(
                            self.source
                                .schema()
                                .len()
                                .saturating_mul(32)
                                .saturating_add(32),
                        ),
                    );
                if estimated > self.budget / 2 {
                    return Err(Error::new(
                        ErrorCode::ResourceExhausted,
                        "raw staged decoded rows exceed receive budget",
                    ));
                }
                let rows = batch_rows(&batch)?
                    .into_iter()
                    .map(|row| Change {
                        op: RowOp::Insert,
                        row,
                    })
                    .collect();
                (InputEventKind::Data, Some(rows))
            }
            "progress" => (InputEventKind::Progress, None),
            "end" => (InputEventKind::End, None),
            "barrier" => {
                let mark = packet
                    .barrier
                    .as_ref()
                    .ok_or_else(|| error("raw staged Barrier lacks its mark"))?
                    .mark()?;
                if self.gate.pending_barrier() != Some(&mark) {
                    return Err(error("unsolicited raw staged Barrier"));
                }
                (InputEventKind::Barrier(mark), None)
            }
            _ => return Err(error("unknown raw staged frame kind")),
        };
        if !matches!(kind, InputEventKind::Data) && !payload.is_empty()
            || !matches!(kind, InputEventKind::Barrier(_)) && packet.barrier.is_some()
        {
            return Err(error("raw staged control/payload mismatch"));
        }
        let rows = changes.as_ref().map_or(0, |c: &Vec<Change>| c.len() as u64);
        let event = InputEvent {
            sequence: p.sequence,
            record_position: p.source.offset,
            rows,
            batch_last: p.batch_last,
            watermark: None,
            kind: kind.clone(),
        };
        let mut state = p.source;
        let delivered = if let Some(previous) = &self.cut {
            if !state.files.is_empty() {
                return Err(error("raw staged manifest repeated after Ready"));
            }
            state.files = previous.state.files.clone();
            lume_engine::stream_state::validate_source_progress(
                &self.source,
                &previous.state,
                &state,
            )?;
            previous
                .delivered
                .checked_add(rows)
                .ok_or_else(|| error("raw staged row count overflow"))?
        } else {
            if !matches!(kind, InputEventKind::Ready) {
                return Err(error("raw staged input precedes Ready"));
            }
            if let Some(expected) = &self.expected {
                if serde_json::to_vec(&state).map_err(error)?
                    != serde_json::to_vec(&expected.state).map_err(error)?
                {
                    return Err(error(
                        "raw staged Ready differs from decided Source selection",
                    ));
                }
            } else if state.offset != 0 {
                return Err(error("fresh raw staged Ready starts after zero"));
            }
            state.offset
        };
        if self.expected.as_ref().is_some_and(|c| c.ended)
            && !matches!(kind, InputEventKind::Ready | InputEventKind::End)
        {
            return Err(error("decided ended Source resumed data"));
        }
        // Cursor descriptors are validated even while a raw batch's end offset
        // is ahead of consumed fragments. Only a complete batch can prepare.
        let cut = StreamLeafCut {
            path: self.path.clone(),
            state,
            delivered,
            max_event: None,
            watermark: None,
            ended: matches!(kind, InputEventKind::End),
        };
        let mut descriptor = cut.clone();
        descriptor.delivered = descriptor.state.offset;
        validate(&self.source, &self.path, &descriptor)?;
        self.gate.accept(0, &event)?;
        self.cut = Some(cut);
        self.event = Some(event);
        self.sequence = p.sequence;
        self.frame_hash = digest;
        self.pending = true;
        Ok(changes.map_or(Received::Control, Received::Data))
    }
    pub fn applied(&mut self, kind: &InputEventKind) -> Result<()> {
        if !self.pending || self.event.as_ref().is_none_or(|e| &e.kind != kind) {
            return Err(error("raw staged ACK does not match the held frame"));
        }
        if let InputEventKind::Barrier(mark) = kind {
            self.gate.complete(mark)?;
        }
        self.ack = self.sequence;
        self.pending = false;
        Ok(())
    }
}
fn validate(source: &SourcePlan, path: &str, cut: &StreamLeafCut) -> Result<()> {
    StreamCut {
        version: 1,
        rows: cut.delivered,
        input_rows: cut.state.offset,
        cursor: 0,
        inputs: vec![cut.clone()],
    }
    .validate_sources(&[(path.into(), source)])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        channel::Packet,
        multi_wire::{Barrier, Packet21},
    };
    use lume_engine::{columnar::to_batch, source::SourceState};
    use lume_sql::FlinkSqlFrontend;
    fn source(bounded: bool) -> SourcePlan {
        let mut session = Session::default();
        let sql = format!(
            "CREATE TABLE events(k BIGINT,v BIGINT) WITH('connector'='kafka','topic'='events','properties.bootstrap.servers'='127.0.0.1:1','scan.startup.mode'='earliest-offset','format'='json'{});SELECT * FROM events",
            if bounded {
                ",'scan.bounded.mode'='latest-offset'"
            } else {
                ""
            }
        );
        for stmt in FlinkSqlFrontend.parse(&sql).unwrap() {
            if let Prepared::Plan(p) = session.prepare(stmt).unwrap() {
                return p.source;
            }
        }
        panic!("source")
    }
    fn binding() -> Binding {
        Binding {
            job_id: "job".into(),
            edge_id: "raw".into(),
            coordinator_id: "coordinator".into(),
            producer_instance: "source".into(),
            producer_attempt: "source-attempt".into(),
            consumer_instance: "host".into(),
            consumer_attempt: "host-attempt".into(),
        }
    }
    fn state(bounded: bool) -> SourceState {
        serde_json::from_value(serde_json::json!({"offset":0,"files":[],"kafka":{"cluster_id":"cluster","topic":"events","partitions":[{"partition":0,"next_offset":10,"stop_offset":bounded.then_some(12),"max_event":null},{"partition":1,"next_offset":20,"stop_offset":bounded.then_some(21),"max_event":null}]}})).unwrap()
    }
    fn frame(
        source: &SourcePlan,
        state: &SourceState,
        seq: u64,
        kind: &str,
        last: bool,
        rows: &[Vec<Value>],
        version: u32,
    ) -> Vec<u8> {
        let payload = if rows.is_empty() {
            vec![]
        } else {
            channel::encode(&to_batch(&source.schema(), rows).unwrap()).unwrap()
        };
        let packet = Packet {
            version: 2,
            binding: binding(),
            sequence: seq,
            kind: kind.into(),
            batch_last: last,
            partitioned: false,
            watermark: None,
            source: state.clone(),
            payload_bytes: payload.len(),
            sha256: hash(&payload),
        };
        let barrier = (kind == "barrier").then(|| {
            Barrier::new(
                2,
                &SnapshotCommand {
                    kind: SnapshotKind::Savepoint,
                    correlation_id: Some("save".into()),
                },
            )
            .unwrap()
        });
        let header = serde_json::to_vec(&Packet21 {
            version,
            packet,
            barrier,
        })
        .unwrap();
        [
            u32::try_from(header.len()).unwrap().to_le_bytes().to_vec(),
            header,
            payload,
        ]
        .concat()
    }
    #[test]
    fn raw33_keeps_partition_cuts_through_fragments_and_held_barrier() {
        let s = source(false);
        let mut state = state(false);
        let mut r = RawReceiver::with_protocol(
            binding(),
            s.clone(),
            "source".into(),
            None,
            1,
            8 * 1024 * 1024,
            33,
        )
        .unwrap();
        assert!(
            r.accept(&frame(&s, &state, 1, "ready", true, &[], 21))
                .is_err()
        );
        r.accept(&frame(&s, &state, 1, "ready", true, &[], 33))
            .unwrap();
        r.applied(&InputEventKind::Ready).unwrap();
        state.offset = 2;
        state.kafka.as_mut().unwrap().partitions[0].next_offset = 12;
        for (i, last) in [(2, false), (3, true)] {
            let bytes = frame(
                &s,
                &state,
                i,
                "data",
                last,
                &[vec![Value::Int(1), Value::Int(10)]],
                33,
            );
            assert!(matches!(r.accept(&bytes).unwrap(), Received::Data(_)));
            assert_eq!(r.cut().unwrap().delivered, i - 1);
            assert_eq!(r.cut().unwrap().state.offset, 2);
            r.applied(&InputEventKind::Data).unwrap();
            assert!(matches!(r.accept(&bytes).unwrap(), Received::Replay));
        }
        let mark = InputBarrier {
            epoch: 2,
            purpose: BarrierPurpose::Savepoint,
            correlation_id: Some("save".into()),
        };
        r.expect(&mark).unwrap();
        r.accept(&frame(&s, &state, 4, "barrier", true, &[], 33))
            .unwrap();
        assert_eq!(r.ack(), 3);
        assert_eq!(
            r.cut().unwrap().state.kafka.as_ref().unwrap().partitions[0].next_offset,
            12
        );
        r.applied(&InputEventKind::Barrier(mark)).unwrap();
        assert_eq!(r.ack(), 4);
    }
    #[test]
    fn raw33_accepts_offset_only_progress_and_discovery_but_rejects_regression_atomically() {
        let s = source(false);
        let mut state = state(false);
        let mut r = RawReceiver::with_protocol(
            binding(),
            s.clone(),
            "source".into(),
            None,
            1,
            8 * 1024 * 1024,
            33,
        )
        .unwrap();
        r.accept(&frame(&s, &state, 1, "ready", true, &[], 33))
            .unwrap();
        r.applied(&InputEventKind::Ready).unwrap();
        state.kafka.as_mut().unwrap().partitions[0].next_offset = 12;
        let extra = serde_json::from_value(
            serde_json::json!({"partition":2,"next_offset":0,"stop_offset":null,"max_event":null}),
        )
        .unwrap();
        state.kafka.as_mut().unwrap().partitions.push(extra);
        r.accept(&frame(&s, &state, 2, "progress", true, &[], 33))
            .unwrap();
        r.applied(&InputEventKind::Progress).unwrap();
        assert_eq!(r.cut().unwrap().delivered, 0);
        let before = serde_json::to_vec(r.cut().unwrap()).unwrap();
        for mutation in 0..4 {
            let mut bad = state.clone();
            match mutation {
                0 => {
                    bad.offset = 1;
                    bad.kafka.as_mut().unwrap().partitions[0].next_offset = 11;
                    bad.kafka.as_mut().unwrap().partitions[1].next_offset = 21;
                }
                1 => {
                    bad.kafka.as_mut().unwrap().partitions.remove(1);
                }
                2 => bad.kafka.as_mut().unwrap().topic = "other".into(),
                _ => bad.kafka.as_mut().unwrap().partitions[0].stop_offset = Some(15),
            }
            let rows = if mutation == 0 {
                vec![vec![Value::Int(1), Value::Int(9)]]
            } else {
                vec![]
            };
            assert!(
                r.accept(&frame(
                    &s,
                    &bad,
                    3,
                    if rows.is_empty() { "progress" } else { "data" },
                    true,
                    &rows,
                    33
                ))
                .is_err()
            );
            assert_eq!(r.ack(), 2);
            assert_eq!(serde_json::to_vec(r.cut().unwrap()).unwrap(), before);
        }
    }
    #[test]
    fn raw21_stays_closed_to_kafka_and_raw33_freezes_bounded_partition_selection() {
        let s = source(true);
        let mut state = state(true);
        assert!(
            RawReceiver::new(
                binding(),
                s.clone(),
                "source".into(),
                None,
                1,
                8 * 1024 * 1024
            )
            .is_err()
        );
        let mut r = RawReceiver::with_protocol(
            binding(),
            s.clone(),
            "source".into(),
            None,
            1,
            8 * 1024 * 1024,
            33,
        )
        .unwrap();
        r.accept(&frame(&s, &state, 1, "ready", true, &[], 33))
            .unwrap();
        r.applied(&InputEventKind::Ready).unwrap();
        state.kafka.as_mut().unwrap().partitions.push(
            serde_json::from_value(
                serde_json::json!({"partition":2,"next_offset":0,"stop_offset":0,"max_event":null}),
            )
            .unwrap(),
        );
        assert!(
            r.accept(&frame(&s, &state, 2, "progress", true, &[], 33))
                .is_err()
        );
        assert_eq!(r.ack(), 1);
    }
}

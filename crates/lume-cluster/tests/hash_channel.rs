use lume_application::*;
use lume_cluster::hash_channel::*;
use lume_core::*;
use lume_engine::keyed_plan::KeyedStagePlan;
use lume_sql::FlinkSqlFrontend;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

struct Control {
    cancelled: AtomicBool,
    deadline: Instant,
}
impl Control {
    fn new() -> Self {
        Self {
            cancelled: AtomicBool::new(false),
            deadline: Instant::now() + Duration::from_secs(8),
        }
    }
}
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst) || Instant::now() > self.deadline
    }
}
fn plan(p: u16) -> KeyedStagePlan {
    let mut s = Session::default();
    let mut g = None;
    for stmt in FlinkSqlFrontend.parse("CREATE TABLE a(k BIGINT,v BIGINT) WITH('connector'='datagen');SELECT k,COUNT(*) FROM a GROUP BY k").unwrap() {
        if let Prepared::Plan(p)=s.prepare(stmt).unwrap() { g=Some(ChangeGraph::compile(&p,ChangelogMode::Retract).unwrap()); }
    }
    KeyedStagePlan::new(
        &g.unwrap(),
        0,
        KeyGroupLayout::new(8, p).unwrap(),
        &SessionConfig {
            memory_limit_bytes: 96 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap()
}
fn binding(owner: u16, attempt: &str) -> Binding {
    Binding {
        job_id: "job".into(),
        edge_id: format!("edge-{owner}"),
        coordinator_id: attempt.into(),
        producer_instance: "router".into(),
        producer_attempt: format!("router-{attempt}"),
        consumer_instance: format!("owner-{owner}"),
        consumer_attempt: format!("owner-{owner}-{attempt}"),
    }
}
fn pull(c: &HashChannel, ack: u64) -> Option<Arc<Vec<u8>>> {
    c.pull(&Pull {
        binding: c.binding().clone(),
        ack,
        credit_bytes: CAPACITY,
    })
    .unwrap()
}
fn mark() -> InputBarrier {
    InputBarrier {
        epoch: 1,
        purpose: BarrierPurpose::Checkpoint,
        correlation_id: Some("round-1".into()),
    }
}
fn record(p: &KeyedStagePlan) -> KeyedInput {
    let row = vec![Value::Int(4), Value::Int(9)];
    KeyedInput {
        sequence: 1,
        group: p.group_for(0, &row).unwrap(),
        source_port: 0,
        group_sequence: 1,
        change: Change {
            op: RowOp::Insert,
            row,
        },
    }
}
fn edit(bytes: &[u8], f: impl FnOnce(&mut serde_json::Value)) -> Vec<u8> {
    let n = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
    let mut header: serde_json::Value = serde_json::from_slice(&bytes[4..n + 4]).unwrap();
    f(&mut header);
    let h = serde_json::to_vec(&header).unwrap();
    let mut b = (h.len() as u32).to_le_bytes().to_vec();
    b.extend(h);
    b.extend_from_slice(&bytes[n + 4..]);
    b
}

#[test]
fn ready_and_barrier_are_enqueued_to_all_owners_before_any_ack() {
    let p = plan(3);
    let c = Arc::new(Control::new());
    let f = Arc::new(
        HashFanout::new(
            p.clone(),
            (0..3).map(|i| binding(i, "a")).collect(),
            vec![false],
            0,
        )
        .unwrap(),
    );
    for ch in f.channels() {
        assert!(pull(ch, 0).is_none());
    }
    let ft = f.clone();
    let ct = c.clone();
    let worker = std::thread::spawn(move || ft.ready(ct.as_ref()));
    let mut receivers = vec![];
    for (i, ch) in f.channels().iter().enumerate() {
        let b = loop {
            if let Some(b) = pull(ch, 0) {
                break b;
            }
            assert!(!c.cancelled());
            std::thread::yield_now();
        };
        let mut r = HashReceiver::new(
            ch.binding().clone(),
            StreamSpec::new(p.clone(), i as u16, Side::Input, vec![false], 0).unwrap(),
        )
        .unwrap();
        assert!(matches!(r.accept(&b).unwrap(), Received::Ready));
        receivers.push(r);
    }
    assert!(!worker.is_finished());
    for (ch, r) in f.channels().iter().zip(&mut receivers) {
        r.applied().unwrap();
        pull(ch, r.ack());
    }
    worker.join().unwrap().unwrap();
    let fence = f.enqueue_barrier(&mark(), c.as_ref()).unwrap();
    for (ch, r) in f.channels().iter().zip(&mut receivers) {
        r.expect_barrier(&mark()).unwrap();
        assert!(matches!(
            r.accept(&pull(ch, r.ack()).unwrap()).unwrap(),
            Received::Barrier(_)
        ));
        assert!(r.applied().is_err());
        assert_eq!(r.ack(), 1);
        let mut wrong = mark();
        wrong.epoch = 2;
        assert!(r.barrier_committed(&wrong).is_err());
    }
    for (ch, r) in f.channels().iter().zip(&mut receivers) {
        r.barrier_committed(&mark()).unwrap();
        pull(ch, r.ack());
    }
    f.wait_fence(&fence, c.as_ref()).unwrap();
    let other =
        HashFanout::new(p, (0..3).map(|i| binding(i, "b")).collect(), vec![false], 0).unwrap();
    assert!(other.wait_fence(&fence, c.as_ref()).is_err());
}

#[test]
fn malformed_replayed_foreign_and_misrouted_frames_leave_receiver_unchanged() {
    let p = plan(3);
    let rec = record(&p);
    let owner = p.spec().layout.owner(rec.group).unwrap();
    let c = Control::new();
    let b = binding(owner, "a");
    let spec = StreamSpec::new(p.clone(), owner, Side::Input, vec![false], 0).unwrap();
    let ch = HashChannel::new(b.clone(), spec.clone()).unwrap();
    let mut r = HashReceiver::new(b, spec).unwrap();
    pull(&ch, 0);
    ch.ready(&c).unwrap();
    let ready = pull(&ch, 0).unwrap();
    r.accept(&ready).unwrap();
    assert!(matches!(r.accept(&ready).unwrap(), Received::Replay));
    r.applied().unwrap();
    pull(&ch, r.ack());
    ch.input(&rec, &c).unwrap();
    let frame = pull(&ch, r.ack()).unwrap();
    for bad in [
        edit(&frame, |h| {
            h["binding"]["consumer_attempt"] = "foreign".into()
        }),
        edit(&frame, |h| {
            h["message"]["group"] = ((rec.group + 4) % 8).into()
        }),
        edit(&frame, |h| h["sequence"] = 19.into()),
        edit(&frame, |h| h["message"]["source_port"] = 99.into()),
    ] {
        assert!(r.accept(&bad).is_err());
        assert_eq!(r.ack(), 1);
        assert_eq!(r.position(), 0);
    }
    let mut corrupt = frame.to_vec();
    *corrupt.last_mut().unwrap() ^= 1;
    assert!(r.accept(&corrupt).is_err());
    assert!(matches!(r.accept(&frame).unwrap(), Received::Input(_)));
    assert!(matches!(r.accept(&frame).unwrap(), Received::Replay));
    assert!(
        r.accept(&edit(&frame, |h| h["message"]["group_sequence"] = 2.into()))
            .is_err()
    );
    r.applied().unwrap();
    pull(&ch, r.ack());
    assert!(ch.end(&c).is_err());
    ch.source_end(0, &c).unwrap();
    assert!(matches!(
        r.accept(&pull(&ch, r.ack()).unwrap()).unwrap(),
        Received::SourceEnd(0)
    ));
    r.applied().unwrap();
    pull(&ch, r.ack());
    assert!(ch.input(&KeyedInput { sequence: 2, ..rec }, &c).is_err());
    let end = ch.end(&c).unwrap();
    assert!(matches!(
        r.accept(&pull(&ch, r.ack()).unwrap()).unwrap(),
        Received::End
    ));
    r.applied().unwrap();
    pull(&ch, r.ack());
    ch.wait(end, &c).unwrap();
    assert!(ch.stats().released);
    assert_eq!(ch.stats().pending_bytes, 0);
}

#[test]
fn stalled_owner_bounds_memory_and_abort_unblocks_producer() {
    let p = plan(1);
    let c = Arc::new(Control::new());
    let spec = StreamSpec::new(p.clone(), 0, Side::Input, vec![false], 0).unwrap();
    let ch = Arc::new(HashChannel::new(binding(0, "a"), spec).unwrap());
    pull(&ch, 0);
    ch.ready(c.as_ref()).unwrap();
    let ct = c.clone();
    let tx = ch.clone();
    let base = record(&p);
    let producer = std::thread::spawn(move || {
        for n in 1..1000 {
            tx.input(
                &KeyedInput {
                    sequence: n,
                    group_sequence: n,
                    ..base.clone()
                },
                ct.as_ref(),
            )?;
        }
        Ok::<_, Error>(())
    });
    while ch.stats().sequence < 256 {
        assert!(!c.cancelled());
        std::thread::yield_now();
    }
    assert!(!producer.is_finished());
    assert!(ch.stats().pending_bytes <= CAPACITY);
    ch.abort(Error::validation("owner failed"));
    assert!(producer.join().unwrap().is_err());
    assert!(ch.stats().released);
    assert_eq!(ch.stats().pending_bytes, 0);
}

#[test]
fn output_barrier_requires_transition_boundary_and_expected_epoch() {
    let p = plan(1);
    let c = Control::new();
    let spec = StreamSpec::new(p, 0, Side::Output, vec![false], 0).unwrap();
    let b = binding(0, "out");
    let channel = HashChannel::new(b.clone(), spec.clone()).unwrap();
    let mut receiver = HashReceiver::new(b, spec).unwrap();
    pull(&channel, 0);
    channel.ready(&c).unwrap();
    receiver.accept(&pull(&channel, 0).unwrap()).unwrap();
    receiver.applied().unwrap();
    pull(&channel, receiver.ack());
    channel
        .output(
            &KeyedOutput {
                sequence: 1,
                group: 0,
                group_sequence: 1,
                change: Change {
                    op: RowOp::Insert,
                    row: vec![Value::Int(1), Value::Int(1)],
                },
            },
            &c,
        )
        .unwrap();
    let data = pull(&channel, receiver.ack()).unwrap();
    receiver.accept(&data).unwrap();
    receiver.applied().unwrap();
    pull(&channel, receiver.ack());
    channel.boundary(&c).unwrap();
    let boundary = pull(&channel, receiver.ack()).unwrap();
    // A control frame cannot stand in for the required transition boundary.
    receiver.expect_barrier(&mark()).unwrap();
    let bad = edit(
        &boundary,
        |h| h["message"] = serde_json::json!({"kind":"barrier","position":1,"epoch":1,"purpose":"checkpoint","correlation_id":"round-1"}),
    );
    assert!(receiver.accept(&bad).is_err());
    assert_eq!(receiver.ack(), 2);
    receiver.accept(&boundary).unwrap();
    receiver.applied().unwrap();
    pull(&channel, receiver.ack());
    channel.barrier(&mark(), &c).unwrap();
    let barrier = pull(&channel, receiver.ack()).unwrap();
    let wrong = edit(&barrier, |h| h["message"]["epoch"] = 2.into());
    assert!(receiver.accept(&wrong).is_err());
    assert!(matches!(
        receiver.accept(&barrier).unwrap(),
        Received::Barrier(_)
    ));
    assert!(receiver.applied().is_err());
    receiver.barrier_committed(&mark()).unwrap();
    pull(&channel, receiver.ack());
}

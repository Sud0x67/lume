use crate::{
    change_channel::ChangeChannel,
    channel::{self, Binding, CAPACITY, Channel, Packet, Pull},
    multi_wire::{Barrier, Packet21},
    stage_compute::{PreparedCompute, StageCompute, StageEmitter},
    stage_wire::Placement,
};
use lume_application::*;
use lume_core::*;
use lume_engine::{
    change_stages_checkpoint::{Collector, Decision, Participant, Round, Spec},
    change_stages_commit::{self, Lineage},
    change_stages_output::StageOutput,
    change_task_checkpoint::Submission,
    columnar::to_batch,
    plan_wire,
    source::{Input, SourceState},
};
use lume_sql::FlinkSqlFrontend;
use std::{
    fs,
    io::{Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    thread::{self, JoinHandle},
};
struct Control;
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
}
static SERIAL: AtomicU64 = AtomicU64::new(0);
struct Dir(PathBuf);
impl Dir {
    fn new() -> Self {
        let parent = std::env::var_os("LUME_MIXED_STAGES_EVIDENCE_ROOT")
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir);
        let p = parent.join(format!(
            "lume-mixed-stage-{}-{}",
            std::process::id(),
            SERIAL.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&p).unwrap();
        Self(fs::canonicalize(p).unwrap())
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        if std::env::var_os("LUME_MIXED_STAGES_EVIDENCE_ROOT").is_none() {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
}
fn fixture(root: &Path, backend: StateBackend) -> Spec {
    for (name, rows) in [
        ("a", "{\"k\":1,\"v\":10}\n{\"k\":1,\"v\":20}\n"),
        (
            "b",
            "{\"k\":1,\"v\":3}\n{\"k\":3,\"v\":4}\n{\"k\":2,\"v\":6}\n{\"k\":1,\"v\":9}\n",
        ),
    ] {
        let p = root.join(format!("{name}.json"));
        if !p.exists() {
            fs::write(p, rows).unwrap();
        }
    }
    let text=["a","b"].iter().map(|n|format!("CREATE TABLE {n}(k BIGINT,v BIGINT) WITH('connector'='filesystem','path'='{}','format'='json');",root.join(format!("{n}.json")).display())).collect::<String>()+"WITH q AS(SELECT k,SUM(v) AS n FROM a GROUP BY k) SELECT COALESCE(q.k,b.k) AS k,COUNT(*) AS n,SUM(q.n) AS total FROM q FULL JOIN b ON q.k=b.k GROUP BY COALESCE(q.k,b.k)";
    let mut session = Session::default();
    session.config.state.backend = backend;
    let mut plan = None;
    for statement in FlinkSqlFrontend.parse(&text).unwrap() {
        if let Prepared::Plan(p) = session.prepare(statement).unwrap() {
            plan = Some(p);
        }
    }
    fs::create_dir_all(root.join("output")).unwrap();
    Spec::new(
        "mixed-job".into(),
        Submission {
            plan: plan_wire::Plan::encode(&plan.unwrap()).unwrap(),
            sql: text,
        },
        &session.config,
        root.join("output").to_string_lossy().into(),
    )
    .unwrap()
}
fn placement(spec: &Spec, attempt: &str) -> Placement {
    let graph = spec.graph().unwrap();
    let n = graph.ports.len() + ChangeStages::compile(&graph).unwrap().stages.len();
    Placement {
        coordinator_id: format!("owner-{attempt}"),
        participants: (0..n)
            .map(|id| Participant {
                task_id: id,
                worker_instance: format!("worker-{id}"),
                attempt_id: format!("task-{id}-{attempt}"),
            })
            .collect(),
    }
}
fn round(p: &Placement, epoch: u64, kind: SnapshotKind) -> Round {
    Round::new(
        epoch,
        &SnapshotCommand {
            kind,
            correlation_id: if kind == SnapshotKind::Savepoint {
                Some(format!("save-{epoch}"))
            } else {
                None
            },
        },
        p.coordinator_id.clone(),
        p.participants.clone(),
    )
}
fn add(c: &mut Collector, p: PreparedCompute) {
    for s in p.sources {
        c.source(s).unwrap();
    }
    c.stage(p.stage).unwrap();
}
#[derive(Clone)]
enum Stream {
    Raw(Arc<Channel>),
    Changes(Arc<ChangeChannel>),
}
impl Stream {
    fn pull(&self, p: &Pull) -> Result<Option<Arc<Vec<u8>>>> {
        match self {
            Self::Raw(c) => c.pull(p),
            Self::Changes(c) => c.pull(p),
        }
    }
}
struct Server {
    address: SocketAddr,
    thread: Option<JoinHandle<()>>,
}
impl Server {
    fn new(streams: Vec<Stream>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let thread = thread::spawn(move || {
            for socket in listener.incoming() {
                let mut socket = socket.unwrap();
                let mut b = [0; 4];
                socket.read_exact(&mut b).unwrap();
                let n = u32::from_le_bytes(b) as usize;
                assert!(n < 65536);
                let mut bytes = vec![0; n];
                socket.read_exact(&mut bytes).unwrap();
                let request: Option<(usize, Pull)> = serde_json::from_slice(&bytes).unwrap();
                let Some((id, p)) = request else {
                    break;
                };
                let bytes = streams[id].pull(&p).unwrap();
                let bytes = bytes.as_deref().map_or(&[][..], |b| b.as_slice());
                socket
                    .write_all(&(bytes.len() as u32).to_le_bytes())
                    .unwrap();
                socket.write_all(bytes).unwrap();
            }
        });
        Self {
            address,
            thread: Some(thread),
        }
    }
    fn query(&self, id: usize, binding: Binding, ack: u64) -> Vec<u8> {
        let mut s = TcpStream::connect(self.address).unwrap();
        s.set_read_timeout(Some(std::time::Duration::from_secs(10)))
            .unwrap();
        let b = serde_json::to_vec(&Some((
            id,
            Pull {
                binding,
                ack,
                credit_bytes: CAPACITY,
            },
        )))
        .unwrap();
        s.write_all(&(b.len() as u32).to_le_bytes()).unwrap();
        s.write_all(&b).unwrap();
        let mut n = [0; 4];
        s.read_exact(&mut n).unwrap();
        let mut b = vec![0; u32::from_le_bytes(n) as usize];
        s.read_exact(&mut b).unwrap();
        b
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        let mut s = TcpStream::connect(self.address).unwrap();
        let b = b"null";
        s.write_all(&(b.len() as u32).to_le_bytes()).unwrap();
        s.write_all(b).unwrap();
        self.thread.take().unwrap().join().unwrap();
    }
}
struct Harness {
    spec: Spec,
    placement: Placement,
    path: PathBuf,
    lineage: Lineage,
    computes: Vec<StageCompute>,
    raw: Vec<Arc<Channel>>,
    edges: Vec<Arc<ChangeChannel>>,
    server: Server,
    output: Option<StageOutput>,
    sources: Vec<SourceState>,
    raw_sequence: Vec<u64>,
}
impl Harness {
    fn new(root: &Path, spec: Spec, attempt: &str, saved: Option<&Decision>) -> Self {
        let graph = spec.graph().unwrap();
        let layout = ChangeStages::compile(&graph).unwrap();
        assert_eq!(graph.ports.len(), 2);
        assert_eq!(layout.stages.len(), 3);
        let placement = placement(&spec, attempt);
        let path = root.join("lineage");
        let lineage =
            Lineage::acquire(&path, spec.clone(), saved.map(|d| d.round.epoch), &Control).unwrap();
        let computes = (0..3)
            .map(|id| {
                StageCompute::open(
                    spec.clone(),
                    id,
                    placement.clone(),
                    &path.join(format!("working-{id}")),
                    saved,
                    &Control,
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        let raw = vec![
            Arc::new(Channel::new(computes[0].inputs().bindings()[0].clone())),
            Arc::new(Channel::new(computes[1].inputs().bindings()[1].clone())),
        ];
        let edges = (0..2)
            .map(|id| {
                let stage = &layout.stages[id];
                let schema = stage.program.nodes[stage.program.root].schema.clone();
                let mode = stage.program.changelogs().unwrap()[stage.program.root].clone();
                Arc::new(
                    ChangeChannel::new(
                        computes[id + 1].inputs().bindings()[0].clone(),
                        schema,
                        mode,
                    )
                    .unwrap(),
                )
            })
            .collect::<Vec<_>>();
        let server = Server::new(vec![
            Stream::Raw(raw[0].clone()),
            Stream::Raw(raw[1].clone()),
            Stream::Changes(edges[0].clone()),
            Stream::Changes(edges[1].clone()),
        ]);
        let sources = graph
            .ports
            .iter()
            .enumerate()
            .map(|(p, g)| {
                saved.map_or_else(
                    || Input::open(&g.source).unwrap().snapshot(),
                    |d| d.sources[p].cut.state.clone(),
                )
            })
            .collect();
        Self {
            spec,
            placement,
            path,
            lineage,
            computes,
            raw,
            edges,
            server,
            output: None,
            sources,
            raw_sequence: vec![0; 2],
        }
    }
    fn root_output(&mut self) {
        self.output = Some(
            StageOutput::open(
                &self.path,
                &self.spec.sink_root,
                self.spec
                    .graph()
                    .unwrap()
                    .nodes
                    .last()
                    .unwrap()
                    .schema
                    .clone(),
                self.lineage.latest().map(|d| d.output().unwrap()),
            )
            .unwrap(),
        );
    }
    fn raw_send(
        &mut self,
        port: usize,
        kind: &str,
        position: u64,
        rows: &[Vec<Value>],
        last: bool,
        barrier: Option<Round>,
    ) -> Option<JoinHandle<()>> {
        let channel = self.raw[port].clone();
        let mut source = self.sources[port].clone();
        source.offset = position;
        if kind != "ready" {
            source.files.clear();
        }
        let payload = if kind == "data" {
            channel::encode(
                &to_batch(
                    &self.spec.graph().unwrap().ports[port].source.schema(),
                    rows,
                )
                .unwrap(),
            )
            .unwrap()
        } else {
            vec![]
        };
        let packet = Packet {
            version: 2,
            binding: channel.binding().clone(),
            sequence: 0,
            kind: kind.into(),
            batch_last: last,
            partitioned: false,
            watermark: None,
            source,
            payload_bytes: 0,
            sha256: String::new(),
        };
        let gated = matches!(kind, "ready" | "barrier" | "end");
        let mark = barrier.map(|r| Barrier::new(r.epoch, &r.command().unwrap()).unwrap());
        let send = move || {
            channel
                .send_envelope(packet, payload, &Control, gated, |packet| {
                    serde_json::to_vec(&Packet21 {
                        version: 21,
                        packet,
                        barrier: mark,
                    })
                    .map_err(|e| Error::validation(e.to_string()))
                })
                .unwrap()
        };
        self.raw_sequence[port] += 1;
        if gated {
            Some(thread::spawn(send))
        } else {
            send();
            None
        }
    }
    fn raw_receive(&mut self, source: usize) {
        let stage = if source == 0 { 0 } else { 1 };
        let port = if source == 0 { 0 } else { 1 };
        let frame = self.await_frame(source, stage, port);
        let mut emitter = self.edges[stage].clone();
        self.computes[stage]
            .accept(port, &frame, &mut emitter, &Control)
            .unwrap();
    }
    fn await_frame(&self, stream: usize, stage: usize, port: usize) -> Vec<u8> {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let bytes = self.server.query(
                stream,
                self.computes[stage].inputs().bindings()[port].clone(),
                self.computes[stage].inputs().ack(port).unwrap(),
            );
            if !bytes.is_empty() {
                return bytes;
            }
            assert!(std::time::Instant::now() < deadline);
            thread::yield_now();
        }
    }
    fn flush_raw(&self, source: usize) {
        let stage = if source == 0 { 0 } else { 1 };
        let port = if source == 0 { 0 } else { 1 };
        self.server.query(
            source,
            self.computes[stage].inputs().bindings()[port].clone(),
            self.computes[stage].inputs().ack(port).unwrap(),
        );
    }
    fn receive_edge(&mut self, edge: usize) {
        let stage = edge + 1;
        let frame = self.await_frame(edge + 2, stage, 0);
        if stage == 2 {
            self.computes[stage]
                .accept(0, &frame, self.output.as_mut().unwrap(), &Control)
                .unwrap();
        } else {
            let mut emitter = self.edges[stage].clone();
            self.computes[stage]
                .accept(0, &frame, &mut emitter, &Control)
                .unwrap();
        }
    }
    fn flush_edge(&self, edge: usize) {
        let stage = edge + 1;
        self.server.query(
            edge + 2,
            self.computes[stage].inputs().bindings()[0].clone(),
            self.computes[stage].inputs().ack(0).unwrap(),
        );
    }
    fn drain(&mut self) {
        for edge in 0..2 {
            for _ in 0..1000 {
                let stage = edge + 1;
                let bytes = self.server.query(
                    edge + 2,
                    self.computes[stage].inputs().bindings()[0].clone(),
                    self.computes[stage].inputs().ack(0).unwrap(),
                );
                if bytes.is_empty() {
                    break;
                }
                if stage == 2 {
                    self.computes[stage]
                        .accept(0, &bytes, self.output.as_mut().unwrap(), &Control)
                        .unwrap();
                } else {
                    let mut emitter = self.edges[stage].clone();
                    self.computes[stage]
                        .accept(0, &bytes, &mut emitter, &Control)
                        .unwrap();
                }
            }
        }
    }
    fn ready(&mut self, restore: bool) {
        self.ready_queued(restore, None);
    }
    fn ready_queued(&mut self, restore: bool, queued: Option<Round>) {
        self.root_output();
        let r0 = self
            .raw_send(0, "ready", self.sources[0].offset, &[], true, None)
            .unwrap();
        self.raw_receive(0);
        let r1 = self
            .raw_send(1, "ready", self.sources[1].offset, &[], true, None)
            .unwrap();
        self.raw_receive(1);
        let mut prepared = vec![];
        if !restore {
            prepared.push(
                self.computes[0]
                    .prepare_initial(&self.path.join("zero-0"), None, &Control)
                    .unwrap(),
            );
        }
        let edge = self.edges[0].clone();
        let position = self.computes[0].emitted();
        let e0 = thread::spawn(move || edge.ready(position, &Control).unwrap());
        self.receive_edge(0);
        if !restore {
            prepared.push(
                self.computes[1]
                    .prepare_initial(&self.path.join("zero-1"), None, &Control)
                    .unwrap(),
            );
        }
        let edge = self.edges[1].clone();
        let position = self.computes[1].emitted();
        let e1 = thread::spawn(move || edge.ready(position, &Control).unwrap());
        self.receive_edge(1);
        if !restore {
            let out = self.output.take().unwrap().prepare(1).unwrap();
            prepared.push(
                self.computes[2]
                    .prepare_initial(&self.path.join("zero-2"), Some(out), &Control)
                    .unwrap(),
            );
            let r = round(&self.placement, 1, SnapshotKind::Checkpoint);
            let mut c = Collector::new(self.spec.clone(), r).unwrap();
            for p in prepared {
                add(&mut c, p);
            }
            self.lineage.publish(c, &Control).unwrap();
        }
        for c in &self.computes {
            assert!(c.inputs().initial_ready());
            for p in 0..c.inputs().bindings().len() {
                assert_eq!(c.inputs().ack(p).unwrap(), 0);
            }
        }
        if let Some(round) = queued {
            for c in &mut self.computes {
                c.expect_round(round.clone()).unwrap();
            }
        }
        let token = self.lineage.reconcile(&Control, &mut NoopObserver).unwrap();
        let remote = change_stages_commit::read_committed(
            &change_stages_commit::release_location(&self.path, token.epoch()).to_string_lossy(),
            &Control,
        )
        .unwrap();
        for c in &mut self.computes {
            c.release(&remote).unwrap();
            c.release(&remote).unwrap();
        }
        self.flush_raw(0);
        self.flush_raw(1);
        self.flush_edge(0);
        self.flush_edge(1);
        for j in [r0, r1, e0, e1] {
            j.join().unwrap();
        }
        if !restore {
            self.root_output();
        }
    }
    fn checkpoint(
        &mut self,
        epoch: u64,
        kind: SnapshotKind,
        source0_ended: bool,
    ) -> CheckpointInfo {
        let round = round(&self.placement, epoch, kind);
        for c in &mut self.computes {
            c.expect_round(round.clone()).unwrap();
        }
        let mut joins = vec![];
        if !source0_ended {
            joins.push(
                self.raw_send(
                    0,
                    "barrier",
                    self.sources[0].offset,
                    &[],
                    true,
                    Some(round.clone()),
                )
                .unwrap(),
            );
            self.raw_receive(0);
        }
        joins.push(
            self.raw_send(
                1,
                "barrier",
                self.sources[1].offset,
                &[],
                true,
                Some(round.clone()),
            )
            .unwrap(),
        );
        self.raw_receive(1);
        let p0 = self.computes[0]
            .prepare_barrier(&self.path.join(format!("cut-{epoch}-0")), None, &Control)
            .unwrap();
        if !source0_ended {
            let edge = self.edges[0].clone();
            let pos = self.computes[0].emitted();
            let round = round.clone();
            joins.push(thread::spawn(move || {
                edge.barrier(pos, round.epoch, &round.command().unwrap(), &Control)
                    .unwrap()
            }));
            self.receive_edge(0);
        }
        let p1 = self.computes[1]
            .prepare_barrier(&self.path.join(format!("cut-{epoch}-1")), None, &Control)
            .unwrap();
        let edge = self.edges[1].clone();
        let pos = self.computes[1].emitted();
        let r = round.clone();
        joins.push(thread::spawn(move || {
            edge.barrier(pos, r.epoch, &r.command().unwrap(), &Control)
                .unwrap()
        }));
        self.receive_edge(1);
        let output = self.output.take().unwrap().prepare(epoch).unwrap();
        let p2 = self.computes[2]
            .prepare_barrier(
                &self.path.join(format!("cut-{epoch}-2")),
                Some(output),
                &Control,
            )
            .unwrap();
        let mut collector = Collector::new(self.spec.clone(), round).unwrap();
        for p in [p0, p1, p2] {
            add(&mut collector, p);
        }
        let info = self.lineage.publish(collector, &Control).unwrap();
        assert!(!change_stages_commit::release_location(&self.path, epoch).exists());
        let token = self.lineage.reconcile(&Control, &mut NoopObserver).unwrap();
        for c in &mut self.computes {
            c.release(&token).unwrap();
        }
        if !source0_ended {
            self.flush_raw(0);
            self.flush_edge(0);
        }
        self.flush_raw(1);
        self.flush_edge(1);
        for j in joins {
            j.join().unwrap();
        }
        self.root_output();
        info
    }
    fn end0(&mut self) {
        let j = self
            .raw_send(0, "end", self.sources[0].offset, &[], true, None)
            .unwrap();
        self.raw_receive(0);
        self.flush_raw(0);
        j.join().unwrap();
        let edge = self.edges[0].clone();
        let pos = self.computes[0].emitted();
        let j = thread::spawn(move || edge.end(pos, &Control).unwrap());
        self.receive_edge(0);
        self.flush_edge(0);
        j.join().unwrap();
    }
}
#[test]
fn real_tcp_three_compute_chain_aligns_mixed_fragments_and_restores_ended_source() {
    for backend in [StateBackend::Memory, StateBackend::Disk] {
        let root = Dir::new();
        let spec = fixture(&root.0, backend);
        let mut h = Harness::new(&root.0, spec.clone(), "a", None);
        h.ready(false);
        h.sources[0].offset = 2;
        h.raw_send(
            0,
            "data",
            2,
            &[vec![Value::Int(1), Value::Int(10)]],
            false,
            None,
        );
        h.raw_receive(0);
        h.drain();
        assert!(!h.computes[0].inputs().boundary());
        assert!(!h.computes[1].inputs().boundary());
        assert!(!h.computes[2].inputs().boundary());
        h.raw_send(
            0,
            "data",
            2,
            &[vec![Value::Int(1), Value::Int(20)]],
            true,
            None,
        );
        h.raw_receive(0);
        h.flush_raw(0);
        h.drain();
        assert!(h.computes.iter().all(|c| c.inputs().boundary()));
        h.sources[1].offset = 2;
        h.raw_send(
            1,
            "data",
            2,
            &[
                vec![Value::Int(1), Value::Int(3)],
                vec![Value::Int(3), Value::Int(4)],
            ],
            true,
            None,
        );
        h.raw_receive(1);
        h.flush_raw(1);
        h.drain();
        let p = h.checkpoint(2, SnapshotKind::Savepoint, false);
        assert_eq!(p.source_offset, 4);
        h.end0();
        let p = h.checkpoint(3, SnapshotKind::Stop, true);
        let decision = change_stages_commit::read(&p.location, &Control).unwrap();
        assert!(decision.sources[0].cut.ended);
        assert!(!decision.sources[1].cut.ended);
        let frozen = fs::read(&p.location).unwrap();
        drop(h);
        let mut h = Harness::new(&root.0, spec, "b", Some(&decision));
        h.ready(true);
        h.end0();
        h.checkpoint(4, SnapshotKind::Savepoint, true);
        h.sources[1].offset = 4;
        h.raw_send(
            1,
            "data",
            4,
            &[
                vec![Value::Int(2), Value::Int(6)],
                vec![Value::Int(1), Value::Int(9)],
            ],
            true,
            None,
        );
        h.raw_receive(1);
        h.flush_raw(1);
        h.drain();
        let j = h.raw_send(1, "end", 4, &[], true, None).unwrap();
        h.raw_receive(1);
        h.flush_raw(1);
        j.join().unwrap();
        let edge = h.edges[1].clone();
        let pos = h.computes[1].emitted();
        let j = thread::spawn(move || edge.end(pos, &Control).unwrap());
        h.receive_edge(1);
        h.flush_edge(1);
        j.join().unwrap();
        assert!(h.computes.iter().all(StageCompute::complete));
        let r = round(&h.placement, 5, SnapshotKind::Final);
        let output = h.output.take().unwrap().prepare(5).unwrap();
        let mut c = Collector::new(h.spec.clone(), r.clone()).unwrap();
        for i in 0..3 {
            let p = h.computes[i]
                .prepare_final(
                    r.clone(),
                    &h.path.join(format!("final-{i}")),
                    if i == 2 { Some(output.clone()) } else { None },
                    &Control,
                )
                .unwrap();
            add(&mut c, p);
        }
        let info = h.lineage.publish(c, &Control).unwrap();
        let token = h.lineage.reconcile(&Control, &mut NoopObserver).unwrap();
        for c in &mut h.computes {
            c.release(&token).unwrap();
        }
        let d = change_stages_commit::read(&info.location, &Control).unwrap();
        assert_eq!(info.source_offset, 6);
        assert_eq!(d.output().unwrap().flow.count, h.computes[2].emitted());
        assert_eq!(fs::read(&p.location).unwrap(), frozen);
        let mut rows = std::collections::BTreeMap::<Vec<String>, i64>::new();
        for f in &d.output().unwrap().files {
            for line in fs::read_to_string(&f.path).unwrap().lines() {
                let c = serde_json::from_str::<lume_engine::change_record::ChangeRecord>(line)
                    .unwrap()
                    .decode()
                    .unwrap();
                *rows
                    .entry(c.row.iter().map(Value::key).collect())
                    .or_default() += if c.op.is_add() { 1 } else { -1 };
            }
        }
        let rows = rows
            .into_iter()
            .filter(|(_, n)| *n != 0)
            .collect::<Vec<_>>();
        let mut expected = vec![
            vec![Value::Int(1), Value::Int(2), Value::Int(60)],
            vec![Value::Int(2), Value::Int(1), Value::Null],
            vec![Value::Int(3), Value::Int(1), Value::Null],
        ]
        .into_iter()
        .map(|r| (r.iter().map(Value::key).collect::<Vec<_>>(), 1))
        .collect::<Vec<_>>();
        expected.sort();
        assert_eq!(rows, expected);
        let stats = h
            .raw
            .iter()
            .map(|c| c.stats())
            .chain(h.edges.iter().map(|c| c.stats()))
            .collect::<Vec<_>>();
        assert!(stats.iter().all(|c| c.released && c.pending_bytes == 0));
        fs::write(root.0.join("tcp-scenario.json"),serde_json::to_vec_pretty(&serde_json::json!({"status":"passed","backend":format!("{backend:?}"),"final_location":info.location,"source_rows":info.source_offset,"expected_materialized":expected,"channels":stats,"stages":3,"source_inputs":2,"process_id":std::process::id(),"transport":"real_tcp","independent_compute_processes":false})).unwrap()).unwrap();
    }
}

#[test]
fn queued_stop_before_initial_ready_release_keeps_zero_source_positions() {
    let root = Dir::new();
    let spec = fixture(&root.0, StateBackend::Memory);
    let mut h = Harness::new(&root.0, spec, "first", None);
    let stop = round(&h.placement, 2, SnapshotKind::Stop);
    h.ready_queued(false, Some(stop));
    let point = h.checkpoint(2, SnapshotKind::Stop, false);
    assert_eq!(point.source_offset, 0);
    assert!(h.computes.iter().all(StageCompute::terminal));
    h.raw_send(
        0,
        "data",
        1,
        &[vec![Value::Int(1), Value::Int(10)]],
        true,
        None,
    );
    let frame = h.await_frame(0, 0, 0);
    let mut emitter = h.edges[0].clone();
    assert!(
        h.computes[0]
            .accept(0, &frame, &mut emitter, &Control)
            .is_err()
    );
    let d = change_stages_commit::read(&point.location, &Control).unwrap();
    assert!(d.sources.iter().all(|s| s.cut.state.offset == 0));
    assert_eq!(d.output().unwrap().flow.count, 0);
    fs::write(root.0.join("zero-stop-scenario.json"),serde_json::to_vec_pretty(&serde_json::json!({"status":"passed","stopped":point.location,"source_rows":0,"stages":3,"stop_before_ready_release":true})).unwrap()).unwrap();
}
struct RejectEmitter {
    boundary: bool,
}
impl StageEmitter for RejectEmitter {
    fn change(&mut self, _: u64, _: &Change, _: &dyn ExecutionControl) -> Result<()> {
        if self.boundary {
            Ok(())
        } else {
            Err(Error::new(ErrorCode::Io, "injected output send failure"))
        }
    }
    fn boundary(&mut self, _: u64, _: &dyn ExecutionControl) -> Result<()> {
        Err(Error::new(ErrorCode::Io, "injected boundary send failure"))
    }
}
#[test]
fn failed_output_or_boundary_never_acknowledges_data_or_exports_a_new_cut() {
    for boundary in [false, true] {
        let root = Dir::new();
        let spec = fixture(&root.0, StateBackend::Memory);
        let mut h = Harness::new(&root.0, spec, "first", None);
        h.ready(false);
        h.raw_send(
            0,
            "data",
            1,
            &[vec![Value::Int(1), Value::Int(10)]],
            true,
            None,
        );
        let frame = h.await_frame(0, 0, 0);
        let result = h.computes[0].accept(0, &frame, &mut RejectEmitter { boundary }, &Control);
        assert_eq!(result.unwrap_err().code, ErrorCode::Io);
        assert_eq!(h.computes[0].inputs().ack(0).unwrap(), 1);
        assert!(
            h.computes[0]
                .accept(0, &frame, &mut RejectEmitter { boundary }, &Control)
                .is_err()
        );
        assert!(
            h.computes[0]
                .prepare_initial(&h.path.join("failed"), None, &Control)
                .is_err()
        );
        assert_eq!(h.lineage.latest().unwrap().round.epoch, 1);
    }
}
fn edit_raw(bytes: &[u8], change: impl FnOnce(&mut Packet21)) -> Vec<u8> {
    let n = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
    let mut packet: Packet21 = serde_json::from_slice(&bytes[4..4 + n]).unwrap();
    change(&mut packet);
    let header = serde_json::to_vec(&packet).unwrap();
    let mut result = (header.len() as u32).to_le_bytes().to_vec();
    result.extend(header);
    result.extend_from_slice(&bytes[4 + n..]);
    result
}
#[test]
fn malformed_replays_schema_binding_and_raw_fragment_positions_are_atomic() {
    let root = Dir::new();
    let spec = fixture(&root.0, StateBackend::Memory);
    let mut h = Harness::new(&root.0, spec, "first", None);
    h.ready(false);
    h.raw_send(
        0,
        "data",
        2,
        &[vec![Value::Int(1), Value::Int(10)]],
        false,
        None,
    );
    let frame = h.await_frame(0, 0, 0);
    let mut input = h.computes[0].inputs().clone();
    for bad in [
        edit_raw(&frame, |p| p.version = 28),
        edit_raw(&frame, |p| p.packet.binding.producer_attempt = "old".into()),
        edit_raw(&frame, |p| p.packet.sha256 = "bad".into()),
        edit_raw(&frame, |p| p.packet.sequence += 1),
    ] {
        assert!(input.accept(0, &bad).is_err());
        assert_eq!(input.ack(0).unwrap(), 1);
        assert!(input.boundary());
    }
    assert!(matches!(
        input.accept(0, &frame).unwrap(),
        crate::stage_input::StageEvent::Data { .. }
    ));
    assert!(!input.boundary());
    assert_eq!(input.ack(0).unwrap(), 1);
    assert!(matches!(
        input.accept(0, &frame).unwrap(),
        crate::stage_input::StageEvent::Replay
    ));
    assert!(
        input
            .accept(0, &edit_raw(&frame, |p| p.packet.kind = "progress".into()))
            .is_err()
    );
    input.applied(0).unwrap();
    assert_eq!(input.ack(0).unwrap(), 2);
    h.server
        .query(0, h.computes[0].inputs().bindings()[0].clone(), 2);
    h.raw_send(
        0,
        "data",
        3,
        &[vec![Value::Int(1), Value::Int(20)]],
        true,
        None,
    );
    let invalid = h
        .server
        .query(0, h.computes[0].inputs().bindings()[0].clone(), 2);
    assert!(!invalid.is_empty());
    assert!(input.accept(0, &invalid).is_err());
    assert_eq!(input.ack(0).unwrap(), 2);
    assert!(!input.boundary());
    let valid = edit_raw(&invalid, |p| p.packet.source.offset = 2);
    input.accept(0, &valid).unwrap();
    input.applied(0).unwrap();
    assert!(input.boundary());
    assert_eq!(input.positions().unwrap(), vec![(2, false)]);
}
#[test]
fn release_receipt_binds_the_exact_decision_and_fallible_callback_completion() {
    struct Reject;
    impl ExecutionObserver for Reject {
        fn changes(&mut self, _: &[Change]) {}
        fn metrics(&mut self, _: &Metrics) {}
        fn checkpoint_reported(&mut self, _: &CheckpointInfo) -> Result<()> {
            Err(Error::new(ErrorCode::Io, "reject global completion"))
        }
    }
    let root = Dir::new();
    let spec = fixture(&root.0, StateBackend::Memory);
    let mut h = Harness::new(&root.0, spec, "first", None);
    h.ready(false);
    let receipt = change_stages_commit::release_location(&h.path, 1);
    let bytes = fs::read(&receipt).unwrap();
    let mut e: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let mut p: serde_json::Value = serde_json::from_str(e["payload"].as_str().unwrap()).unwrap();
    p["decision_sha256"] = "0".repeat(64).into();
    e["payload"] = serde_json::to_string(&p).unwrap().into();
    use sha2::{Digest, Sha256};
    e["sha256"] = format!(
        "{:x}",
        Sha256::digest(e["payload"].as_str().unwrap().as_bytes())
    )
    .into();
    fs::write(&receipt, serde_json::to_vec(&e).unwrap()).unwrap();
    assert!(change_stages_commit::read_committed(&receipt.to_string_lossy(), &Control).is_err());
    fs::write(&receipt, &bytes).unwrap();
    change_stages_commit::read_committed(&receipt.to_string_lossy(), &Control).unwrap();
    // A new durable cut has no release receipt until the last callback succeeds.
    let r = round(&h.placement, 2, SnapshotKind::Savepoint);
    let mut c = Collector::new(h.spec.clone(), r.clone()).unwrap();
    let mut previous = h.lineage.latest().unwrap().clone();
    previous.round = r.clone();
    let fingerprint = r.fingerprint(&h.spec).unwrap();
    for s in &mut previous.sources {
        s.round_sha256 = fingerprint.clone();
    }
    for s in &mut previous.stages {
        s.round_sha256 = fingerprint.clone();
    }
    for s in previous.sources {
        c.source(s).unwrap();
    }
    for s in previous.stages {
        c.stage(s).unwrap();
    }
    h.lineage.publish(c, &Control).unwrap();
    let next = change_stages_commit::release_location(&h.path, 2);
    assert!(h.lineage.reconcile(&Control, &mut Reject).is_err());
    assert!(!next.exists());
    let token = h.lineage.reconcile(&Control, &mut NoopObserver).unwrap();
    let remote = change_stages_commit::read_committed(&next.to_string_lossy(), &Control).unwrap();
    assert_eq!(token.round_sha256(), remote.round_sha256());
}

#[test]
fn staged_explain_uses_the_canonical_schema_graph_without_opening_sources() {
    let dir = Dir::new();
    let spec = fixture(&dir.0, StateBackend::Memory);
    fs::remove_file(dir.0.join("a.json")).unwrap();
    fs::remove_file(dir.0.join("b.json")).unwrap();
    let plan = spec.submission.plan.clone().decode().unwrap();
    let explanation =
        ExecutionExplanation::changing_stages(&plan, &spec.config().unwrap()).unwrap();
    ExplainedPlan {
        plan: plan.clone(),
        execution: explanation.clone(),
    }
    .validate()
    .unwrap();
    assert_eq!(explanation.nodes.len(), 5);
    assert_eq!(explanation.edges.len(), 4);
    assert_eq!(
        explanation
            .nodes
            .iter()
            .filter(|n| n.label.starts_with("Source"))
            .count(),
        2
    );
    assert!(
        explanation
            .edges
            .iter()
            .all(|e| e.distribution == "forward")
    );
    assert!(!dir.0.join("source-genesis").exists());
}
#[test]
fn worker29_round_control_queues_read_before_stop_and_fences_conflicting_attempts() {
    let dir = Dir::new();
    let spec = fixture(&dir.0, StateBackend::Memory);
    let placement = placement(&spec, "control");
    let d = crate::stage_wire::Deployment {
        version: 29,
        spec: spec.clone(),
        placement: placement.clone(),
        task_id: 0,
        endpoints: vec!["http://127.0.0.1:1".into(); 5],
        directory: dir.0.to_string_lossy().into_owned(),
        restore_from: None,
    };
    crate::stage_task::validate(&d).unwrap();
    let control = crate::stage_task::Control::new(d.clone(), None).unwrap();
    let stop = round(&placement, 2, SnapshotKind::Stop);
    control.request_round(stop.clone()).unwrap();
    control.request_round(stop.clone()).unwrap();
    control
        .request_round(round(&placement, 3, SnapshotKind::Savepoint))
        .unwrap();
    assert!(
        control
            .request_round(round(&placement, 2, SnapshotKind::Checkpoint))
            .is_err()
    );
    assert!(
        control
            .request_round(round(&placement, 4, SnapshotKind::Savepoint))
            .is_err()
    );
    assert!(
        control
            .request_round(round(&placement, 2, SnapshotKind::Final))
            .is_err()
    );
    let mut foreign = stop.clone();
    foreign.coordinator_id = "other".into();
    assert!(control.request_round(foreign).is_err());
    assert_eq!(
        control.round().unwrap().fingerprint(&spec).unwrap(),
        stop.fingerprint(&spec).unwrap()
    );
    let mut bad = d.clone();
    bad.version = 27;
    assert!(crate::stage_task::validate(&bad).is_err());
    bad = d;
    bad.endpoints.pop();
    assert!(crate::stage_task::validate(&bad).is_err());
    assert!(!dir.0.join("source-genesis").exists());
    assert!(!dir.0.join("worker-tasks").exists());
}

#[test]
fn staged_discovery_waits_for_global_and_task_leases_and_never_falls_back() {
    let dir = Dir::new();
    let spec = fixture(&dir.0, StateBackend::Memory);
    let mut h = Harness::new(&dir.0, spec.clone(), "discovery", None);
    h.ready(false);
    let path = h.path.join("change-stages-00000000000000000001.json");
    let mut context = ExecutionContext {
        job_id: spec.job_id.clone(),
        restore_from: Some(path.to_string_lossy().into()),
        sql: spec.submission.sql.clone(),
        ..Default::default()
    };
    assert_eq!(
        change_stages_commit::latest_sql(&context, &Control)
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    let lineage = h.path.clone();
    drop(h);
    let task = lineage.join("worker-tasks/task-4");
    fs::create_dir_all(&task).unwrap();
    let lease = fs::File::options()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(task.join("writer.lock"))
        .unwrap();
    lease.try_lock().unwrap();
    assert_eq!(
        change_stages_commit::latest_sql(&context, &Control)
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    drop(lease);
    let (_, point) = change_stages_commit::latest_sql(&context, &Control)
        .unwrap()
        .unwrap();
    assert_eq!(point.id, 1);
    assert_eq!(point.source_offset, 0);
    context.sql = "foreign SQL".into();
    assert!(change_stages_commit::latest_sql(&context, &Control).is_err());
    context.sql = spec.submission.sql;
    fs::copy(
        &path,
        lineage.join("change-stages-00000000000000000002.json"),
    )
    .unwrap();
    assert!(change_stages_commit::latest_sql(&context, &Control).is_err());
}

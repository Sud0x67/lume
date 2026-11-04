use lume_application::*;
use lume_core::*;
use lume_engine::{
    change_graph::ChangeGraphRuntime,
    change_record::ChangeRecord,
    change_stages_output::StageOutput,
    change_task_checkpoint::Submission,
    columnar::batch_rows,
    keyed_merge::KeyedOutputMerge,
    keyed_owner::KeyedOwner,
    keyed_router::KeyedRouter,
    keyed_sql_checkpoint::{Collector, Decision, Prepared, Role, Spec, State, TaskParticipant},
    keyed_sql_commit::{self, Lineage},
    keyed_stages::KeyedStagesRuntime,
    plan_wire,
    source::{Input, InputPoll},
    stream_state::StreamLeafCut,
};
use lume_sql::FlinkSqlFrontend;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};
struct Control;
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
}
static NEXT: AtomicU64 = AtomicU64::new(0);
struct Dir(PathBuf);
impl Dir {
    fn new() -> Self {
        let p = std::env::temp_dir().join(format!(
            "lume-keyed-sql-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&p).unwrap();
        Self(fs::canonicalize(p).unwrap())
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn spec(root: &Path, backend: StateBackend) -> Spec {
    fs::write(
        root.join("a.json"),
        "{\"k\":1,\"v\":10}\n{\"k\":1,\"v\":20}\n{\"k\":2,\"v\":7}\n{\"k\":null,\"v\":0}\n",
    )
    .unwrap();
    fs::write(
        root.join("b.json"),
        "{\"k\":1,\"v\":3}\n{\"k\":3,\"v\":4}\n{\"k\":null,\"v\":9}\n",
    )
    .unwrap();
    let ddl=["a","b"].iter().map(|n|format!("CREATE TABLE {n}(k BIGINT,v BIGINT) WITH('connector'='filesystem','path'='{}','format'='json');",root.join(format!("{n}.json")).display())).collect::<String>();
    let query = "WITH q AS(SELECT k,SUM(v) AS n FROM a GROUP BY k) SELECT COALESCE(q.k,b.k) AS k,COUNT(*) AS n,SUM(q.n) AS total FROM q FULL JOIN b ON q.k=b.k GROUP BY COALESCE(q.k,b.k)";
    let mut session = Session::default();
    session.config.parallelism = 3;
    session.config.memory_limit_bytes = 192 * 1024 * 1024;
    session.config.state.backend = backend;
    let mut plan = None;
    for s in FlinkSqlFrontend.parse(&(ddl + query)).unwrap() {
        if let lume_application::Prepared::Plan(p) = session.prepare(s).unwrap() {
            plan = Some(p);
        }
    }
    let output = root.join("output");
    fs::create_dir_all(&output).unwrap();
    Spec::new(
        "keyed-job".into(),
        Submission {
            plan: plan_wire::Plan::encode(&plan.unwrap()).unwrap(),
            sql: query.into(),
        },
        &session.config,
        8,
        output.to_string_lossy().into(),
    )
    .unwrap()
}
fn participants(spec: &Spec, p: u16, suffix: &str) -> Vec<TaskParticipant> {
    spec.roles(p)
        .unwrap()
        .iter()
        .enumerate()
        .map(|(id, _)| TaskParticipant {
            task_id: id,
            worker_instance: format!("worker-{id}"),
            attempt_id: format!("task-{id}-{suffix}"),
        })
        .collect()
}
struct Stage {
    router: KeyedRouter,
    owners: Vec<KeyedOwner>,
    merge: KeyedOutputMerge,
}
struct Task {
    dir: PathBuf,
    spec: Spec,
    p: u16,
    graph: ChangeGraph,
    layout: ChangeStages,
    lineage: Lineage,
    stages: Vec<Stage>,
    sources: Vec<StreamLeafCut>,
    readers: Vec<Option<Input>>,
    output: Option<StageOutput>,
}
impl Task {
    fn open(dir: &Path, spec: Spec, p: u16, saved: Option<&Decision>) -> Self {
        let lineage =
            Lineage::acquire(dir, spec.clone(), saved.map(|d| d.round.epoch), &Control).unwrap();
        let graph = spec.graph().unwrap();
        let layout = ChangeStages::compile(&graph).unwrap();
        assert_eq!(layout.stages.len(), 3);
        let image = saved.map(|d| d.relation().unwrap());
        let mut stages = vec![];
        for s in &layout.stages {
            let plan = spec.stage_plan(s.id, p).unwrap();
            let old = image.as_ref().map(|s0| &s0.stages[s.id]);
            let work = dir.join(format!(
                "working-{p}-{}-{}",
                s.id,
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            stages.push(Stage {
                router: KeyedRouter::open(plan.clone(), &work.join("router"), old, &Control)
                    .unwrap(),
                owners: (0..plan.spec().layout.parallelism)
                    .map(|i| {
                        KeyedOwner::open(
                            plan.clone(),
                            i,
                            &work.join(format!("owner-{i}")),
                            old,
                            &Control,
                        )
                        .unwrap()
                    })
                    .collect(),
                merge: KeyedOutputMerge::new(plan, old).unwrap(),
            });
        }
        let cuts = saved.map(|d| d.source_cut().unwrap().inputs);
        let mut readers = vec![];
        let mut sources = vec![];
        for (i, port) in graph.ports.iter().enumerate() {
            let old = cuts.as_ref().map(|c| &c[i]);
            let reader = if old.is_some_and(|s| s.ended) {
                None
            } else {
                Some(match old {
                    Some(c) => Input::restore_with_budget(&port.source, &c.state, 1048576).unwrap(),
                    None => Input::open_with_budget(&port.source, 1048576).unwrap(),
                })
            };
            sources.push(old.cloned().unwrap_or_else(|| StreamLeafCut {
                path: port.path.clone(),
                state: reader.as_ref().unwrap().snapshot(),
                delivered: 0,
                max_event: None,
                watermark: None,
                ended: false,
            }));
            readers.push(reader);
        }
        Self {
            dir: dir.into(),
            spec,
            p,
            graph,
            layout,
            lineage,
            stages,
            sources,
            readers,
            output: None,
        }
    }
    fn output(&mut self) {
        self.output = Some(
            StageOutput::open(
                &self.dir,
                &self.spec.sink_root,
                self.graph.nodes[self.graph.root].schema.clone(),
                self.lineage.latest().map(|d| d.output().unwrap()),
            )
            .unwrap(),
        );
    }
    fn target(&self, origin: ChangeStageInput) -> Option<(usize, usize)> {
        self.layout.stages.iter().find_map(|s| {
            s.inputs
                .iter()
                .position(|p| *p == origin)
                .map(|p| (s.id, p))
        })
    }
    fn push(&mut self, stage: usize, port: usize, c: Change) {
        let s = &mut self.stages[stage];
        let seq = s.router.port_cuts()[port].sequence + 1;
        let Some(r) = s.router.route(port, seq, c, &Control).unwrap() else {
            return;
        };
        let owner = s.router.plan().spec().layout.owner(r.group).unwrap();
        s.owners[owner as usize].push(r, &Control).unwrap();
        let mut emitted = vec![];
        while !s.owners[owner as usize].idle() {
            if let Some(out) = s.owners[owner as usize].next(&Control).unwrap() {
                s.merge.accept(owner, &out).unwrap();
                emitted.push(out.change);
            }
        }
        for c in emitted {
            if let Some((next, port)) = self.target(ChangeStageInput::Stage(stage)) {
                self.push(next, port, c);
            } else {
                assert_eq!(stage, self.layout.root);
                self.output.as_mut().unwrap().write(&c).unwrap();
            }
        }
    }
    fn end(&mut self, mut stage: usize, mut port: usize) {
        loop {
            let s = &mut self.stages[stage];
            let seq = s.router.port_cuts()[port].sequence;
            s.router.end(port, seq, &Control).unwrap();
            for o in &mut s.owners {
                o.end_source(port, &Control).unwrap();
                assert!(o.idle());
            }
            if !s.router.complete() {
                break;
            }
            let Some((next, p)) = self.target(ChangeStageInput::Stage(stage)) else {
                break;
            };
            stage = next;
            port = p;
        }
    }
    fn poll(&mut self, raw: usize) -> Vec<Change> {
        let reader = self.readers[raw].as_mut().unwrap();
        let event = reader.poll().unwrap();
        self.sources[raw].state = reader.snapshot();
        let (s, p) = self.target(ChangeStageInput::Source(raw)).unwrap();
        match event {
            InputPoll::Batch(b) => batch_rows(&b)
                .unwrap()
                .into_iter()
                .map(|row| {
                    let c = Change {
                        op: RowOp::Insert,
                        row,
                    };
                    self.push(s, p, c.clone());
                    self.sources[raw].delivered += 1;
                    c
                })
                .collect(),
            InputPoll::End => {
                self.sources[raw].ended = true;
                self.readers[raw] = None;
                self.end(s, p);
                vec![]
            }
            InputPoll::Idle => panic!("file idle"),
        }
    }
    fn collect(&mut self, kind: SnapshotKind, suffix: &str) -> (Collector, Vec<Prepared>) {
        let ps = participants(&self.spec, self.p, suffix);
        let command = SnapshotCommand {
            kind,
            correlation_id: if kind == SnapshotKind::Savepoint {
                Some(suffix.into())
            } else {
                None
            },
        };
        let mut collector = self
            .lineage
            .begin(
                &command,
                format!("coordinator-{suffix}"),
                self.p,
                ps.clone(),
            )
            .unwrap();
        let epoch = collector.round().epoch;
        let fingerprint = collector.round_sha256().to_owned();
        let out = self.output.take().unwrap().prepare(epoch).unwrap();
        let mut prepares = vec![];
        for (id, role) in self.spec.roles(self.p).unwrap().into_iter().enumerate() {
            let path = self.dir.join(format!("cut-{epoch}/participant-{id}"));
            let state = match role {
                Role::Source { port } => State::Source {
                    port,
                    cut: self.sources[port].clone(),
                },
                Role::Stage { stage } => State::Stage {
                    stage,
                    source_cuts: None,
                    router: self.stages[stage]
                        .router
                        .snapshot(&path, epoch, &Control)
                        .unwrap()
                        .into(),
                    merge: self.stages[stage].merge.snapshot(),
                    output: if stage == self.layout.root {
                        Some(out.clone())
                    } else {
                        None
                    },
                },
                Role::Owner { stage, owner } => State::Owner {
                    stage,
                    state: self.stages[stage].owners[owner as usize]
                        .snapshot(&path, epoch, &Control)
                        .unwrap(),
                },
            };
            prepares.push(Prepared {
                round_sha256: fingerprint.clone(),
                participant: ps[id].clone(),
                state,
            });
        }
        for p in prepares.iter().rev() {
            collector.prepare(p.clone()).unwrap();
            collector.prepare(p.clone()).unwrap();
        }
        assert!(collector.ready());
        (collector, prepares)
    }
    fn commit(&mut self, kind: SnapshotKind, suffix: &str) {
        let (c, _) = self.collect(kind, suffix);
        let info = self.lineage.publish(c, &Control).unwrap();
        let token = self.lineage.reconcile(&Control, &mut NoopObserver).unwrap();
        assert_eq!(token.epoch(), info.id);
        let disk = keyed_sql_commit::read_committed(
            &keyed_sql_commit::release_location(&self.dir, info.id).to_string_lossy(),
            &Control,
        )
        .unwrap();
        assert_eq!(disk.round_sha256(), token.round_sha256());
        if kind != SnapshotKind::Final {
            self.output();
        }
    }
}
fn physical(d: &Decision) -> BTreeMap<Vec<String>, i64> {
    let mut rows = BTreeMap::new();
    for file in &d.output().unwrap().files {
        for line in fs::read_to_string(&file.path).unwrap().lines() {
            let c: ChangeRecord = serde_json::from_str(line).unwrap();
            let c = c.decode().unwrap();
            let key = c.row.iter().map(Value::key).collect();
            *rows.entry(key).or_default() += if matches!(c.op, RowOp::Insert | RowOp::UpdateAfter) {
                1
            } else {
                -1
            };
        }
    }
    rows.retain(|_, n| *n != 0);
    rows
}
#[test]
fn real_sources_three_stages_and_all_owner_preparations_commit_restore_and_rescale() {
    for backend in [StateBackend::Memory, StateBackend::Disk] {
        let root = Dir::new();
        let spec = spec(&root.0, backend);
        let dir = root.0.join("lineage");
        let mut t = Task::open(&dir, spec.clone(), 3, None);
        t.output();
        t.commit(SnapshotKind::Checkpoint, "zero");
        let mut expected = BTreeMap::<Vec<String>, i64>::new();
        let mut reference = ChangeGraphRuntime::open(
            spec.graph().unwrap(),
            &spec.config().unwrap(),
            None,
            None,
            &Control,
        )
        .unwrap();
        let changes = t.poll(0);
        for c in changes {
            let seq = reference.port_cuts()[0].sequence + 1;
            reference.push(0, seq, c, &Control).unwrap();
            while !reference.idle() {
                if let Some(c) = reference.next(&Control).unwrap() {
                    *expected
                        .entry(c.row.iter().map(Value::key).collect())
                        .or_default() += if matches!(c.op, RowOp::Insert | RowOp::UpdateAfter) {
                        1
                    } else {
                        -1
                    };
                }
            }
        }
        t.commit(SnapshotKind::Savepoint, "before-rescale");
        let before = t.lineage.latest().unwrap().clone();
        assert_eq!(before.round.parallelism, 3);
        drop(t);
        let mut t = Task::open(&dir, spec.clone(), 5, Some(&before));
        assert!(
            t.lineage
                .begin(
                    &SnapshotCommand {
                        kind: SnapshotKind::Checkpoint,
                        correlation_id: None
                    },
                    "early".into(),
                    5,
                    participants(&spec, 5, "early")
                )
                .is_err()
        );
        t.lineage.reconcile(&Control, &mut NoopObserver).unwrap();
        t.output();
        for raw in 0..t.sources.len() {
            while t.readers[raw].is_some() {
                for c in t.poll(raw) {
                    let seq = reference.port_cuts()[raw].sequence + 1;
                    reference.push(raw, seq, c, &Control).unwrap();
                    while !reference.idle() {
                        if let Some(c) = reference.next(&Control).unwrap() {
                            *expected
                                .entry(c.row.iter().map(Value::key).collect())
                                .or_default() +=
                                if matches!(c.op, RowOp::Insert | RowOp::UpdateAfter) {
                                    1
                                } else {
                                    -1
                                };
                        }
                    }
                }
            }
            reference
                .end(raw, reference.port_cuts()[raw].sequence)
                .unwrap();
        }
        t.commit(SnapshotKind::Final, "final");
        let d = t.lineage.latest().unwrap().clone();
        assert_eq!(d.round.parallelism, 5);
        let image = d.relation().unwrap();
        assert!(image.stages.iter().all(|s| s.parallelism == 5));
        expected.retain(|_, n| *n != 0);
        assert_eq!(physical(&d), expected);
        drop(t);
        fs::remove_file(root.0.join("a.json")).unwrap();
        fs::remove_file(root.0.join("b.json")).unwrap();
        let mut terminal = Task::open(&dir, spec.clone(), 7, Some(&d));
        terminal
            .lineage
            .reconcile(&Control, &mut NoopObserver)
            .unwrap();
        assert!(terminal.readers.iter().all(Option::is_none));
        let mut rt = KeyedStagesRuntime::open(
            &spec.graph().unwrap(),
            KeyGroupLayout::new(8, 7).unwrap(),
            &spec.config().unwrap(),
            &root.0.join("restored"),
            Some(&image),
            &Control,
        )
        .unwrap();
        assert!(rt.complete());
        let mut actual = BTreeMap::new();
        rt.materialized_rows(
            &mut |row, n| {
                actual.insert(row.iter().map(Value::key).collect(), n as i64);
                Ok(())
            },
            &Control,
        )
        .unwrap();
        assert_eq!(actual, expected);
    }
}
#[test]
fn latest_sql_requires_global_and_empty_group_writer_exit_before_discovery() {
    let root = Dir::new();
    let spec = spec(&root.0, StateBackend::Memory);
    let dir = root.0.join("lineage");
    let mut task = Task::open(&dir, spec.clone(), 3, None);
    task.output();
    task.commit(SnapshotKind::Checkpoint, "zero");
    let location = dir.join("keyed-sql-00000000000000000001.json");
    let context = ExecutionContext {
        sql: spec.submission.sql.clone(),
        restore_from: Some(location.to_string_lossy().into()),
        ..Default::default()
    };
    assert_eq!(
        keyed_sql_commit::latest_sql(&context, &Control)
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    drop(task);
    fs::create_dir_all(dir.join("keyed-worker-leases")).unwrap();
    let empty = fs::File::options()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(dir.join("keyed-worker-leases/group-0-7.lock"))
        .unwrap();
    empty.try_lock().unwrap();
    assert_eq!(
        keyed_sql_commit::latest_sql(&context, &Control)
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    drop(empty);
    let found = keyed_sql_commit::latest_sql(&context, &Control)
        .unwrap()
        .unwrap();
    assert_eq!(found.1.id, 1);
    assert_eq!(found.1.source_offset, 0);
}
#[test]
fn stale_missing_wrong_owner_and_mismatched_receipts_never_publish_or_release() {
    let root = Dir::new();
    let spec = spec(&root.0, StateBackend::Memory);
    let dir = root.0.join("lineage");
    let mut t = Task::open(&dir, spec.clone(), 3, None);
    t.output();
    let (c, preps) = t.collect(SnapshotKind::Checkpoint, "zero");
    let round = c.round().clone();
    let mut incomplete = Collector::new(spec.clone(), round.clone()).unwrap();
    for p in preps.iter().skip(1) {
        incomplete.prepare(p.clone()).unwrap();
    }
    assert!(!incomplete.ready());
    assert!(t.lineage.publish(incomplete, &Control).is_err());
    assert!(!keyed_sql_commit::release_location(&dir, 1).exists());
    let mut checks = Collector::new(spec.clone(), round.clone()).unwrap();
    checks.prepare(preps[0].clone()).unwrap();
    let mut foreign = preps[0].clone();
    foreign.round_sha256 = "wrong".into();
    assert!(checks.prepare(foreign).is_err());
    let mut conflict = preps[0].clone();
    if let State::Source { cut, .. } = &mut conflict.state {
        cut.delivered = 1;
    }
    assert!(checks.prepare(conflict).is_err());
    let mut wrong_owner = preps
        .iter()
        .find(|p| matches!(p.state, State::Owner { .. }))
        .unwrap()
        .clone();
    if let State::Owner { state, .. } = &mut wrong_owner.state {
        state.owner += 1;
    }
    assert!(checks.prepare(wrong_owner).is_err());

    let mut bad = Collector::new(spec.clone(), round).unwrap();
    let mut corrupted = preps.clone();
    if let State::Stage { merge, .. } = &mut corrupted
        .iter_mut()
        .find(|p| matches!(p.state, State::Stage { .. }))
        .unwrap()
        .state
    {
        merge.received[0].sha256[0] ^= 1;
    }
    for p in corrupted {
        bad.prepare(p).unwrap();
    }
    assert!(t.lineage.publish(bad, &Control).is_err());
    assert!(!keyed_sql_commit::release_location(&dir, 1).exists());
    t.lineage.publish(c, &Control).unwrap();
    assert!(!keyed_sql_commit::release_location(&dir, 1).exists());
    t.lineage.reconcile(&Control, &mut NoopObserver).unwrap();
    drop(t);
    let mut changed = spec.clone();
    changed.groups = 7;
    assert_ne!(changed.fingerprint().unwrap(), spec.fingerprint().unwrap());
    assert!(Lineage::acquire(&dir, changed, Some(1), &Control).is_err());
}

struct Fail(&'static str);
impl ExecutionObserver for Fail {
    fn changes(&mut self, _: &[Change]) {}
    fn metrics(&mut self, _: &Metrics) {}
    fn checkpoint_decided(&mut self, _: &CheckpointInfo) -> lume_core::Result<()> {
        if self.0 == "decided" {
            Err(Error::validation("injected decision callback failure"))
        } else {
            Ok(())
        }
    }
    fn checkpoint_committed(&mut self, _: &CheckpointInfo) -> lume_core::Result<()> {
        if self.0 == "committed" {
            Err(Error::validation("injected commit callback failure"))
        } else {
            Ok(())
        }
    }
    fn checkpoint_reported(&mut self, _: &CheckpointInfo) -> lume_core::Result<()> {
        if self.0 == "reported" {
            Err(Error::validation("injected report callback failure"))
        } else {
            Ok(())
        }
    }
}
#[test]
fn failed_global_callbacks_never_release_and_reopening_reconciles_exact_output_once() {
    for phase in ["decided", "committed", "reported"] {
        let root = Dir::new();
        let spec = spec(&root.0, StateBackend::Disk);
        let dir = root.0.join("lineage");
        let mut t = Task::open(&dir, spec.clone(), 3, None);
        t.output();
        t.commit(SnapshotKind::Checkpoint, "zero");
        t.poll(0);
        let (c, _) = t.collect(SnapshotKind::Checkpoint, "cut");
        let info = t.lineage.publish(c, &Control).unwrap();
        assert_eq!(info.id, 2);
        assert!(t.lineage.reconcile(&Control, &mut Fail(phase)).is_err());
        assert!(!keyed_sql_commit::release_location(&dir, 2).exists());
        let d = t.lineage.latest().unwrap().clone();
        let prepared = d.output().unwrap().prepared.as_ref().unwrap();
        assert_eq!(Path::new(&prepared.published).exists(), phase != "decided");
        drop(t);
        let mut lineage = Lineage::acquire(&dir, spec.clone(), Some(2), &Control).unwrap();
        let first = lineage.reconcile(&Control, &mut NoopObserver).unwrap();
        let before = physical(lineage.latest().unwrap());
        let second = lineage.reconcile(&Control, &mut NoopObserver).unwrap();
        assert_eq!(first.round_sha256(), second.round_sha256());
        assert_eq!(before, physical(lineage.latest().unwrap()));
        let location = keyed_sql_commit::release_location(&dir, 2);
        let bytes = fs::read(&location).unwrap();
        assert!(keyed_sql_commit::read_committed(&location.to_string_lossy(), &Control).is_ok());
        // A release is tied to the exact immutable decision and committed log.
        let output = lineage
            .latest()
            .unwrap()
            .output()
            .unwrap()
            .files
            .last()
            .unwrap();
        let log = fs::read(&output.path).unwrap();
        fs::write(&output.path, b"corrupt").unwrap();
        assert!(keyed_sql_commit::read_committed(&location.to_string_lossy(), &Control).is_err());
        fs::write(&output.path, log).unwrap();
        fs::write(&location, b"corrupt receipt").unwrap();
        assert!(keyed_sql_commit::read_committed(&location.to_string_lossy(), &Control).is_err());
        fs::write(&location, bytes).unwrap();
        drop(lineage);
        assert!(Lineage::acquire(&dir, spec, Some(1), &Control).is_err());
    }
}

// Explicit process-only fixture: all operators use production executors and
// commits, with local (serial) stage orchestration. It is not a Worker runtime.
fn process_hold(root: &Path, phase: &str, point: Option<&Decision>) {
    use std::io::Write;
    let value = serde_json::json!({"pid":std::process::id(),"phase":phase,"epoch":point.map(|d|d.round.epoch),"source_rows":point.map(|d|d.source_cut().unwrap().input_rows)});
    fs::write(
        root.join("gate.pending"),
        serde_json::to_vec(&value).unwrap(),
    )
    .unwrap();
    fs::rename(root.join("gate.pending"), root.join("gate.json")).unwrap();
    println!("held {phase}");
    std::io::stdout().flush().unwrap();
    loop {
        std::thread::park_timeout(std::time::Duration::from_millis(25));
    }
}
struct ProcessObserver<'a> {
    root: &'a Path,
    phase: &'a str,
    point: &'a Decision,
}
impl ExecutionObserver for ProcessObserver<'_> {
    fn changes(&mut self, _: &[Change]) {}
    fn metrics(&mut self, _: &Metrics) {}
    fn checkpoint_decided(&mut self, _: &CheckpointInfo) -> lume_core::Result<()> {
        if self.phase == "decided" {
            process_hold(self.root, "decided", Some(self.point));
        }
        Ok(())
    }
    fn checkpoint_committed(&mut self, _: &CheckpointInfo) -> lume_core::Result<()> {
        if self.phase == "committed" {
            process_hold(self.root, "committed", Some(self.point));
        }
        Ok(())
    }
}
#[test]
#[ignore = "invoked only by scripts/keyed_sql_acceptance.py with a frozen test driver"]
fn owned_keyed_sql_process_fixture() {
    let root = PathBuf::from(
        std::env::var_os("LUME_KEYED_SQL_PROCESS_ROOT").expect("explicit process root required"),
    );
    let request: serde_json::Value = serde_json::from_slice(
        &fs::read(std::env::var_os("LUME_KEYED_SQL_PROCESS_REQUEST").unwrap()).unwrap(),
    )
    .unwrap();
    let p = request["parallelism"].as_u64().unwrap() as u16;
    let phase = request["phase"].as_str().unwrap_or("");
    let saved = request["restore"]
        .as_str()
        .map(|s| keyed_sql_commit::read(s, &Control).unwrap());
    let frozen = root.join("spec.json");
    let spec = if frozen.exists() {
        serde_json::from_slice::<Spec>(&fs::read(&frozen).unwrap()).unwrap()
    } else {
        let spec = spec(
            &root,
            if request["backend"] == "disk" {
                StateBackend::Disk
            } else {
                StateBackend::Memory
            },
        );
        fs::write(&frozen, serde_json::to_vec(&spec).unwrap()).unwrap();
        spec
    };
    let dir = root.join("lineage");
    let mut task = Task::open(&dir, spec.clone(), p, saved.as_ref());
    if saved.is_some() {
        task.lineage.reconcile(&Control, &mut NoopObserver).unwrap();
    }
    if saved.as_ref().is_none_or(|d| d.round.kind != "final") {
        task.output();
        if saved.is_none() {
            task.commit(SnapshotKind::Checkpoint, "initial");
        }
        let mut interrupted = false;
        for raw in 0..task.sources.len() {
            while task.readers[raw].is_some() {
                let changes = task.poll(raw);
                if !interrupted && !changes.is_empty() {
                    interrupted = true;
                    if phase == "inflight" {
                        process_hold(&root, "inflight", task.lineage.latest());
                    }
                    let (collector, _) = task.collect(SnapshotKind::Checkpoint, "mid");
                    task.lineage
                        .publish_observed(collector, &Control, || {
                            if phase == "prepared" {
                                process_hold(&root, "prepared", None);
                            }
                        })
                        .unwrap();
                    let point = task.lineage.latest().unwrap().clone();
                    task.lineage
                        .reconcile(
                            &Control,
                            &mut ProcessObserver {
                                root: &root,
                                phase,
                                point: &point,
                            },
                        )
                        .unwrap();
                    task.output();
                }
            }
        }
        task.commit(SnapshotKind::Final, "final");
    }
    if phase == "final" {
        process_hold(&root, "final", task.lineage.latest());
    }
    let point = task.lineage.latest().unwrap();
    let selected = dir.join(format!("keyed-sql-{:020}.json", point.round.epoch));
    let result = serde_json::json!({"profile":"keyed_sql_local_process","public_parallel_sql_delivered":false,"parallelism":p,"selected_parallelism":point.round.parallelism,"selected":selected,"sources":point.source_cut().unwrap(),"output":point.output().unwrap(),"rows":physical(point).into_iter().collect::<Vec<_>>(),"schema":task.graph.nodes[task.graph.root].schema.iter().map(lume_engine::wire::v1::Field::from).collect::<Vec<_>>()});
    fs::write(
        root.join("result.pending"),
        serde_json::to_vec(&result).unwrap(),
    )
    .unwrap();
    fs::rename(root.join("result.pending"), root.join("result.json")).unwrap();
}

#[test]
fn role_metadata_and_release_checks_do_not_open_foreign_owner_state() {
    let root = Dir::new();
    let spec = spec(&root.0, StateBackend::Disk);
    let dir = root.0.join("lineage");
    let mut t = Task::open(&dir, spec, 3, None);
    t.output();
    t.commit(SnapshotKind::Checkpoint, "zero");
    t.poll(0);
    t.commit(SnapshotKind::Checkpoint, "data");
    let point = t.lineage.latest().unwrap().clone();
    drop(t);
    let location = dir.join(format!("keyed-sql-{:020}.json", point.round.epoch));
    let group = point
        .prepared
        .iter()
        .find_map(|p| match &p.state {
            State::Owner { state, .. } => state.groups.first(),
            _ => None,
        })
        .unwrap();
    fs::remove_file(&group.state.ledger.path).unwrap();
    assert!(keyed_sql_commit::read_metadata(&location.to_string_lossy(), &Control).is_ok());
    assert!(
        keyed_sql_commit::read_prepared_commit(
            &keyed_sql_commit::release_location(&dir, point.round.epoch).to_string_lossy(),
            &Control
        )
        .is_ok()
    );
    assert!(keyed_sql_commit::read(&location.to_string_lossy(), &Control).is_err());
}

#[test]
fn retention_and_manual_disposal_keep_history_recoverable() {
    let root = Dir::new();
    let spec = spec(&root.0, StateBackend::Disk);
    let dir = root.0.join("lineage");
    let mut t = Task::open(&dir, spec.clone(), 3, None);
    t.output();
    t.commit(SnapshotKind::Checkpoint, "zero");
    t.poll(0);
    t.commit(SnapshotKind::Checkpoint, "one");
    t.commit(SnapshotKind::Savepoint, "manual");
    let manual = t.lineage.latest().unwrap().round.epoch;
    t.commit(SnapshotKind::Checkpoint, "two");
    t.commit(SnapshotKind::Checkpoint, "three");
    let state_files = |epoch: u64| {
        let prefix = format!("state-{epoch:020}-");
        let mut found = vec![];
        fn walk(path: &Path, prefix: &str, found: &mut Vec<PathBuf>) {
            for entry in fs::read_dir(path).unwrap() {
                let entry = entry.unwrap();
                if entry.file_type().unwrap().is_dir() {
                    walk(&entry.path(), prefix, found);
                } else if entry.file_name().to_string_lossy().starts_with(prefix) {
                    found.push(entry.path());
                }
            }
        }
        walk(&dir, &prefix, &mut found);
        found
    };
    let retired_epoch_one = 1;
    assert!(!state_files(retired_epoch_one).is_empty());
    let policy = CheckpointRetention {
        periodic: std::num::NonZeroUsize::new(2).unwrap(),
    };
    // A live writer's maintenance handle may dispose while it still owns the
    // keyed writer lease; periodic collection runs on the same lock.
    let handle = lume_engine::keyed_disposal::handle(&dir).unwrap();
    let completed = t.lineage.latest().unwrap().round.epoch;
    let cleanup = lume_engine::keyed_disposal::collect(&dir, policy, completed);
    assert!(cleanup.error.is_none(), "{:?}", cleanup.error);
    assert_eq!(cleanup.removed_locations.len(), 2);
    assert!(!dir.join("keyed-sql-00000000000000000001.json").exists());
    assert!(!dir.join("keyed-sql-00000000000000000002.json").exists());
    assert!(dir.join("keyed-retired-00000000000000000001.json").exists());
    assert!(dir.join("keyed-retired-00000000000000000002.json").exists());
    assert!(dir.join(format!("keyed-sql-{manual:020}.json")).exists());
    assert!(
        !dir.join(format!("keyed-sql-release-{retired_epoch_one:020}.json"))
            .exists()
    );
    assert!(state_files(retired_epoch_one).is_empty());
    assert!(!state_files(manual).is_empty());
    // Idempotent: a repeated pass changes nothing and reports no error.
    let again = lume_engine::keyed_disposal::collect(&dir, policy, completed);
    assert!(again.error.is_none());
    assert!(again.removed_locations.is_empty());
    // The latest decision cannot be disposed, and periodic kinds are refused.
    let latest = dir.join(format!("keyed-sql-{completed:020}.json"));
    assert!(
        handle
            .dispose(&latest.to_string_lossy(), "deny-latest")
            .is_err()
    );
    let periodic = dir.join(format!("keyed-sql-{:020}.json", completed - 1));
    assert!(
        handle
            .dispose(&periodic.to_string_lossy(), "deny-periodic")
            .is_err()
    );
    // Manual disposal reclaims the savepoint manifest, its state artifacts and
    // its release receipt under a durable intent/receipt pair.
    let manual_location = dir.join(format!("keyed-sql-{manual:020}.json"));
    let manual_state = state_files(manual);
    let receipt = handle
        .dispose(&manual_location.to_string_lossy(), "release-manual")
        .unwrap();
    assert_eq!(receipt.checkpoint_id, manual);
    assert!(receipt.reclaimed_files > manual_state.len() as u64);
    assert!(!manual_location.exists());
    assert!(
        !dir.join(format!("keyed-sql-release-{manual:020}.json"))
            .exists()
    );
    assert!(
        dir.join(format!("keyed-retired-{manual:020}.json"))
            .exists()
    );
    assert!(state_files(manual).is_empty());
    // Replaying the same key returns the original receipt; another decision
    // with the same key is a conflict.
    let replay = handle
        .dispose(&manual_location.to_string_lossy(), "release-manual")
        .unwrap();
    assert_eq!(replay.completed_at, receipt.completed_at);
    assert!(
        handle
            .dispose(&periodic.to_string_lossy(), "release-manual")
            .is_err()
    );
    let context = ExecutionContext {
        job_id: "keyed-job".into(),
        restore_from: Some(manual_location.to_string_lossy().into()),
        ..Default::default()
    };
    assert_eq!(
        lume_engine::keyed_disposal::disposed(&context).unwrap(),
        vec![manual_location.to_string_lossy().into_owned()]
    );
    drop(handle);
    drop(t);
    // The gapped chain still restores the latest decision and continues.
    let saved = keyed_sql_commit::read(
        &dir.join(format!("keyed-sql-{completed:020}.json"))
            .to_string_lossy(),
        &Control,
    )
    .unwrap();
    let mut t = Task::open(&dir, spec.clone(), 3, Some(&saved));
    t.lineage.reconcile(&Control, &mut NoopObserver).unwrap();
    t.output();
    t.commit(SnapshotKind::Checkpoint, "after-gap");
    assert_eq!(t.lineage.latest().unwrap().round.epoch, completed + 1);
    let after = t.lineage.latest().unwrap().clone();
    drop(t);
    // A manifest missing without a tombstone stays a hard corruption error.
    fs::remove_file(dir.join(format!("keyed-sql-{completed:020}.json"))).unwrap();
    // Discovery and explicit restore both refuse the unrecoverable gap.
    assert!(Lineage::acquire(&dir, spec.clone(), None, &Control).is_err());
    assert!(Lineage::acquire(&dir, spec.clone(), Some(after.round.epoch), &Control).is_err());
}

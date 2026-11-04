use lume_application::*;
use lume_core::*;
use lume_engine::{
    change_batch,
    change_graph::{ChangeGraphRuntime, ChangeProgramRuntime},
    change_stages_checkpoint::{
        Collector, Decision, Participant, SourcePrepared, Spec, StagePrepared,
    },
    change_stages_commit::{self, Lineage},
    change_stages_output::StageOutput,
    change_task_checkpoint::Submission,
    columnar::batch_rows,
    plan_wire,
    source::{Input, InputPoll},
    stream_state::StreamLeafCut,
};
use lume_sql::FlinkSqlFrontend;
use std::{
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
static SERIAL: AtomicU64 = AtomicU64::new(0);
struct Dir(PathBuf);
impl Dir {
    fn new() -> Self {
        let parent = std::env::var_os("LUME_GLOBAL_STAGES_EVIDENCE_ROOT")
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir);
        let p = parent.join(format!(
            "lume-global-stages-{}-{}",
            std::process::id(),
            SERIAL.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&p).unwrap();
        Self(fs::canonicalize(p).unwrap())
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        if std::env::var_os("LUME_GLOBAL_STAGES_EVIDENCE_ROOT").is_none() {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
}
fn participants(graph: &ChangeGraph, suffix: &str) -> Vec<Participant> {
    (0..graph.ports.len() + ChangeStages::compile(graph).unwrap().stages.len())
        .map(|id| Participant {
            task_id: id,
            worker_instance: format!("worker-{id}"),
            attempt_id: format!("task-{id}-{suffix}"),
        })
        .collect()
}
fn spec(root: &Path, backend: StateBackend) -> Spec {
    for (name, rows) in [
        (
            "a",
            "{\"k\":1,\"v\":10}\n{\"k\":1,\"v\":20}\n{\"k\":2,\"v\":7}\n",
        ),
        ("b", "{\"k\":1,\"v\":3}\n{\"k\":3,\"v\":4}\n"),
    ] {
        let path = root.join(format!("{name}.json"));
        if !path.exists() {
            fs::write(path, rows).unwrap();
        }
    }
    let ddl=["a","b"].iter().map(|name|format!("CREATE TABLE {name}(k BIGINT,v BIGINT) WITH('connector'='filesystem','path'='{}','format'='json');",root.join(format!("{name}.json")).display())).collect::<String>();
    let query = "WITH q AS(SELECT k,SUM(v) AS n FROM a GROUP BY k) SELECT COALESCE(q.k,b.k) AS k,COUNT(*) AS n,SUM(q.n) AS total FROM q FULL JOIN b ON q.k=b.k GROUP BY COALESCE(q.k,b.k)";
    let mut session = Session::default();
    session.config.state.backend = backend;
    let mut plan = None;
    for statement in FlinkSqlFrontend.parse(&(ddl + query)).unwrap() {
        if let Prepared::Plan(p) = session.prepare(statement).unwrap() {
            plan = Some(p);
        }
    }
    let plan = plan.unwrap();
    assert!(plan.is_streaming_changes());
    let output = root.join("output");
    fs::create_dir_all(&output).unwrap();
    Spec::new(
        "global-job".into(),
        Submission {
            plan: plan_wire::Plan::encode(&plan).unwrap(),
            sql: query.into(),
        },
        &session.config,
        output.to_string_lossy().into(),
    )
    .unwrap()
}
struct Task {
    directory: PathBuf,
    spec: Spec,
    graph: ChangeGraph,
    layout: ChangeStages,
    lineage: Lineage,
    programs: Vec<ChangeProgramRuntime>,
    readers: Vec<Option<Input>>,
    sources: Vec<StreamLeafCut>,
    output: Option<StageOutput>,
    transfers: usize,
}
impl Task {
    fn open(directory: &Path, spec: Spec, restore: Option<&Decision>) -> Self {
        let graph = spec.graph().unwrap();
        let layout = ChangeStages::compile(&graph).unwrap();
        assert_eq!(layout.stages.len(), 3);
        let lineage = Lineage::acquire(
            directory,
            spec.clone(),
            restore.map(|d| d.round.epoch),
            &Control,
        )
        .unwrap();
        let mut config = spec.config().unwrap();
        config.memory_limit_bytes /= layout.stages.len();
        config.state.cache_bytes = config.state.cache_bytes.min(config.memory_limit_bytes / 4);
        let programs = layout
            .stages
            .iter()
            .map(|s| {
                ChangeProgramRuntime::open(
                    s.program.clone(),
                    &config,
                    Some(&directory.join(format!("working-{}", s.id))),
                    restore.map(|d| &d.stages[s.id].state),
                    &Control,
                )
                .unwrap()
            })
            .collect();
        let sources = restore.map(|d| d.sources.iter().map(|s| s.cut.clone()).collect::<Vec<_>>());
        let mut readers = vec![];
        let mut cuts = vec![];
        for (i, p) in graph.ports.iter().enumerate() {
            let old = sources.as_ref().map(|s| &s[i]);
            let input = if old.is_some_and(|s| s.ended) {
                None
            } else {
                Some(match old {
                    Some(s) => Input::restore_with_budget(&p.source, &s.state, 1048576).unwrap(),
                    None => Input::open_with_budget(&p.source, 1048576).unwrap(),
                })
            };
            cuts.push(old.cloned().unwrap_or_else(|| StreamLeafCut {
                path: p.path.clone(),
                state: input.as_ref().unwrap().snapshot(),
                delivered: 0,
                max_event: None,
                watermark: None,
                ended: false,
            }));
            readers.push(input);
        }
        Self {
            directory: directory.to_owned(),
            spec,
            graph,
            layout,
            lineage,
            programs,
            readers,
            sources: cuts,
            output: None,
            transfers: 0,
        }
    }
    fn output(&mut self) {
        self.output = Some(
            StageOutput::open(
                &self.directory,
                &self.spec.sink_root,
                self.graph.nodes[self.graph.root].schema.clone(),
                self.lineage.latest().map(|d| d.output().unwrap()),
            )
            .unwrap(),
        );
    }
    fn push(&mut self, stage: usize, port: usize, change: Change) {
        let seq = self.programs[stage].port_cuts()[port].sequence + 1;
        self.programs[stage]
            .push(port, seq, change, &Control)
            .unwrap();
        while !self.programs[stage].idle() {
            if let Some(change) = self.programs[stage].next(&Control).unwrap() {
                let consumer = self.layout.stages.iter().find_map(|s| {
                    s.inputs
                        .iter()
                        .position(|p| *p == ChangeStageInput::Stage(stage))
                        .map(|p| (s.id, p))
                });
                if let Some((next, port)) = consumer {
                    let schema = &self.layout.stages[stage].program.nodes
                        [self.layout.stages[stage].program.root]
                        .schema;
                    let encoded = change_batch::encode(schema, &[change], 262144).unwrap();
                    let change = change_batch::decode(schema, &encoded, 262144)
                        .unwrap()
                        .remove(0);
                    self.transfers += 1;
                    self.push(next, port, change);
                } else {
                    assert_eq!(stage, self.layout.root);
                    self.output.as_mut().unwrap().write(&change).unwrap();
                }
            }
        }
    }
    fn poll(&mut self, raw: usize) -> Vec<Change> {
        let input = self.readers[raw].as_mut().unwrap();
        let event = input.poll().unwrap();
        self.sources[raw].state = input.snapshot();
        let (stage, port) = self
            .layout
            .stages
            .iter()
            .find_map(|s| {
                s.inputs
                    .iter()
                    .position(|p| *p == ChangeStageInput::Source(raw))
                    .map(|p| (s.id, p))
            })
            .unwrap();
        match event {
            InputPoll::Batch(batch) => {
                let mut changes = vec![];
                for row in batch_rows(&batch).unwrap() {
                    let c = Change {
                        op: RowOp::Insert,
                        row,
                    };
                    self.push(stage, port, c.clone());
                    self.sources[raw].delivered += 1;
                    changes.push(c);
                }
                changes
            }
            InputPoll::End => {
                self.sources[raw].ended = true;
                self.readers[raw] = None;
                let mut stage = stage;
                let mut port = port;
                loop {
                    let seq = self.programs[stage].port_cuts()[port].sequence;
                    self.programs[stage].end(port, seq).unwrap();
                    if !self.programs[stage].complete() {
                        break;
                    }
                    let next = self.layout.stages.iter().find_map(|s| {
                        s.inputs
                            .iter()
                            .position(|p| *p == ChangeStageInput::Stage(stage))
                            .map(|p| (s.id, p))
                    });
                    if let Some((s, p)) = next {
                        stage = s;
                        port = p;
                    } else {
                        break;
                    }
                }
                vec![]
            }
            InputPoll::Idle => panic!("file Source unexpectedly idle"),
        }
    }
    fn collect(&mut self, kind: SnapshotKind, attempt: &str) -> Collector {
        let command = SnapshotCommand {
            kind,
            correlation_id: if kind == SnapshotKind::Savepoint {
                Some("save".into())
            } else {
                None
            },
        };
        let bindings = participants(&self.graph, attempt);
        let mut c = self
            .lineage
            .begin(&command, format!("owner-{attempt}"), bindings.clone())
            .unwrap();
        let round = c.round_sha256().to_owned();
        for (i, cut) in self.sources.iter().enumerate().rev() {
            c.source(SourcePrepared {
                round_sha256: round.clone(),
                participant: bindings[i].clone(),
                cut: cut.clone(),
            })
            .unwrap();
        }
        let epoch = self.lineage.latest().map_or(1, |d| d.round.epoch + 1);
        let output = self.output.take().unwrap().prepare(epoch).unwrap();
        for s in self.layout.stages.iter().rev() {
            let state = self.programs[s.id]
                .snapshot(
                    &self.directory.join(format!("cut-{epoch}/compute-{}", s.id)),
                    epoch,
                    &Control,
                )
                .unwrap();
            c.stage(StagePrepared {
                round_sha256: round.clone(),
                participant: bindings[self.graph.ports.len() + s.id].clone(),
                state,
                output: if s.id == self.layout.root {
                    Some(output.clone())
                } else {
                    None
                },
            })
            .unwrap();
        }
        assert!(c.ready());
        c
    }
    fn commit(&mut self, kind: SnapshotKind, attempt: &str) -> CheckpointInfo {
        let c = self.collect(kind, attempt);
        let info = self.lineage.publish(c, &Control).unwrap();
        let token = self.lineage.reconcile(&Control, &mut NoopObserver).unwrap();
        assert_eq!(token.epoch(), info.id);
        if kind != SnapshotKind::Final {
            self.output();
        }
        info
    }
}
#[test]
fn independently_prepared_stages_restore_real_sources_and_commit_exact_root_log() {
    for backend in [StateBackend::Memory, StateBackend::Disk] {
        let dir = Dir::new();
        let spec = spec(&dir.0, backend);
        let path = dir.0.join("lineage");
        let mut task = Task::open(&path, spec.clone(), None);
        task.output();
        task.commit(SnapshotKind::Checkpoint, "first");
        let mut whole = ChangeGraphRuntime::open(
            task.graph.clone(),
            &spec.config().unwrap(),
            Some(&dir.0.join("whole")),
            None,
            &Control,
        )
        .unwrap();
        for change in task.poll(0) {
            whole
                .push(0, whole.port_cuts()[0].sequence + 1, change, &Control)
                .unwrap();
            while !whole.idle() {
                whole.next(&Control).unwrap();
            }
        }
        let save = task.commit(SnapshotKind::Savepoint, "first");
        let old = change_stages_commit::read(&save.location, &Control).unwrap();
        assert_eq!(save.source_offset, 3);
        assert!(task.transfers > 0);
        assert_eq!(old.output().unwrap().flow.count, whole.emitted());
        let frozen = fs::read(&save.location).unwrap();
        drop(task);
        let mut task = Task::open(&path, spec.clone(), Some(&old));
        assert!(
            task.lineage
                .begin(
                    &SnapshotCommand {
                        kind: SnapshotKind::Checkpoint,
                        correlation_id: None
                    },
                    "second".into(),
                    participants(&task.graph, "second")
                )
                .is_err()
        );
        task.lineage.reconcile(&Control, &mut NoopObserver).unwrap();
        task.output();
        for change in task.poll(1) {
            whole
                .push(1, whole.port_cuts()[1].sequence + 1, change, &Control)
                .unwrap();
            while !whole.idle() {
                whole.next(&Control).unwrap();
            }
        }
        assert_eq!(task.sources[0].state.offset, 3);
        assert_eq!(task.sources[1].state.offset, 2);
        task.poll(0);
        task.poll(1);
        assert!(task.programs.iter().all(|p| p.complete()));
        let final_point = task.commit(SnapshotKind::Final, "second");
        let final_d = change_stages_commit::read(&final_point.location, &Control).unwrap();
        assert_eq!(final_d.output().unwrap().flow.count, whole.emitted());
        assert_eq!(fs::read(&save.location).unwrap(), frozen);
        assert!(
            task.lineage
                .begin(
                    &SnapshotCommand {
                        kind: SnapshotKind::Checkpoint,
                        correlation_id: None
                    },
                    "third".into(),
                    participants(&task.graph, "third")
                )
                .is_err()
        );
        drop(task);
        let mut replay = Lineage::acquire(&path, spec, Some(final_point.id), &Control).unwrap();
        replay.reconcile(&Control, &mut NoopObserver).unwrap();
        assert_eq!(
            replay.latest().unwrap().output().unwrap().flow,
            final_d.output().unwrap().flow
        );
        assert!(lume_engine::change_task_checkpoint::read(&final_point.location).is_err());
    }
}
#[test]
fn prepare_fences_attempt_role_epoch_and_duplicate_content_before_decision() {
    let dir = Dir::new();
    let spec = spec(&dir.0, StateBackend::Memory);
    let graph = spec.graph().unwrap();
    let layout = ChangeStages::compile(&graph).unwrap();
    let bindings = participants(&graph, "a");
    let round = lume_engine::change_stages_checkpoint::Round::new(
        1,
        &SnapshotCommand {
            kind: SnapshotKind::Checkpoint,
            correlation_id: None,
        },
        "owner".into(),
        bindings.clone(),
    );
    let mut c = Collector::new(spec, round).unwrap();
    let input = Input::open(&graph.ports[0].source).unwrap();
    let prepare = SourcePrepared {
        round_sha256: c.round_sha256().to_owned(),
        participant: bindings[0].clone(),
        cut: StreamLeafCut {
            path: graph.ports[0].path.clone(),
            state: input.snapshot(),
            delivered: 0,
            max_event: None,
            watermark: None,
            ended: false,
        },
    };
    c.source(prepare.clone()).unwrap();
    c.source(prepare.clone()).unwrap();
    assert!(!c.ready());
    let mut bad = prepare.clone();
    bad.cut.ended = true;
    assert!(c.source(bad).is_err());
    let mut bad = prepare.clone();
    bad.participant.attempt_id = "old".into();
    assert!(c.source(bad).is_err());
    let mut bad = prepare.clone();
    bad.round_sha256 = "wrong".into();
    assert!(c.source(bad).is_err());
    let mut bad = prepare;
    bad.participant = bindings[graph.ports.len() + layout.root].clone();
    assert!(c.source(bad).is_err());
}
struct Reject {
    at: &'static str,
    events: Vec<&'static str>,
}
impl ExecutionObserver for Reject {
    fn changes(&mut self, _: &[Change]) {}
    fn metrics(&mut self, _: &Metrics) {}
    fn checkpoint_decided(&mut self, _: &CheckpointInfo) -> Result<()> {
        self.events.push("decided");
        if self.at == "decided" {
            Err(Error::new(ErrorCode::Io, "reject decided"))
        } else {
            Ok(())
        }
    }
    fn checkpoint_committed(&mut self, _: &CheckpointInfo) -> Result<()> {
        self.events.push("committed");
        if self.at == "committed" {
            Err(Error::new(ErrorCode::Io, "reject committed"))
        } else {
            Ok(())
        }
    }
    fn checkpoint_reported(&mut self, _: &CheckpointInfo) -> Result<()> {
        self.events.push("reported");
        if self.at == "reported" {
            Err(Error::new(ErrorCode::Io, "reject reported"))
        } else {
            Ok(())
        }
    }
}
#[test]
fn global_decision_survives_each_rejected_callback_and_replays_one_external_commit() {
    for at in ["decided", "committed", "reported"] {
        let dir = Dir::new();
        let spec = spec(&dir.0, StateBackend::Memory);
        let path = dir.0.join("lineage");
        let mut task = Task::open(&path, spec.clone(), None);
        task.output();
        task.commit(SnapshotKind::Checkpoint, "first");
        task.poll(0);
        let c = task.collect(SnapshotKind::Stop, "first");
        let info = task.lineage.publish(c, &Control).unwrap();
        let d = task.lineage.latest().unwrap().clone();
        let prepared = d.output().unwrap().prepared.as_ref().unwrap().clone();
        assert!(!Path::new(&prepared.published).exists());
        let mut observer = Reject { at, events: vec![] };
        assert!(task.lineage.reconcile(&Control, &mut observer).is_err());
        assert!(!change_stages_commit::release_location(&path, info.id).exists());
        assert_eq!(Path::new(&prepared.published).exists(), at != "decided");
        assert!(
            task.lineage
                .begin(
                    &SnapshotCommand {
                        kind: SnapshotKind::Checkpoint,
                        correlation_id: None
                    },
                    "next".into(),
                    participants(&task.graph, "next")
                )
                .is_err()
        );
        drop(task);
        let mut reopened = Lineage::acquire(&path, spec, Some(info.id), &Control).unwrap();
        let token = reopened.reconcile(&Control, &mut NoopObserver).unwrap();
        assert_eq!(token.epoch(), 2);
        let bytes = fs::read(&prepared.published).unwrap();
        reopened.reconcile(&Control, &mut NoopObserver).unwrap();
        assert_eq!(fs::read(&prepared.published).unwrap(), bytes);
        assert!(!Path::new(&prepared.pending).exists());
    }
}
#[test]
fn global_cut_rejects_source_drift_mixed_programs_missing_output_and_state_tampering() {
    let dir = Dir::new();
    let spec = spec(&dir.0, StateBackend::Memory);
    let path = dir.0.join("lineage");
    let mut task = Task::open(&path, spec, None);
    task.output();
    task.commit(SnapshotKind::Checkpoint, "first");
    let zero = task.lineage.latest().unwrap().clone();
    task.poll(0);
    let c = task.collect(SnapshotKind::Savepoint, "first");
    task.lineage.publish(c, &Control).unwrap();
    let d = task.lineage.latest().unwrap().clone();
    let mut bad = d.clone();
    bad.sources[0].cut.state.offset += 1;
    assert!(bad.validate(&path, &Control).is_err());
    let mut bad = d.clone();
    bad.stages[0].state = zero.stages[0].state.clone();
    assert!(bad.validate(&path, &Control).is_err());
    let mut bad = d.clone();
    bad.stages[task.layout.root].output = None;
    assert!(bad.validate(&path, &Control).is_err());
    let mut bad = d.clone();
    bad.stages[0].state.version = 1;
    assert!(bad.validate(&path, &Control).is_err());
    let mut bad = d.clone();
    bad.round.kind = "final".into();
    assert!(bad.validate(&path, &Control).is_err());
    let state = PathBuf::from(&d.stages[0].state.ledger.path);
    let bytes = fs::read(&state).unwrap();
    fs::write(&state, b"corrupt\n").unwrap();
    assert!(d.validate(&path, &Control).is_err());
    fs::write(&state, bytes).unwrap();
    d.validate(&path, &Control).unwrap();
}
#[test]
fn exclusive_latest_restore_and_ambiguous_publication_never_release_new_input() {
    let dir = Dir::new();
    let spec = spec(&dir.0, StateBackend::Memory);
    let path = dir.0.join("lineage");
    let mut task = Task::open(&path, spec.clone(), None);
    task.output();
    task.commit(SnapshotKind::Checkpoint, "first");
    assert!(Lineage::acquire(&path, spec.clone(), Some(1), &Control).is_err());
    task.poll(0);
    let c = task.collect(SnapshotKind::Stop, "first");
    let collision = path.join("change-stages-00000000000000000002.json");
    fs::write(&collision, b"occupied").unwrap();
    assert!(task.lineage.publish(c, &Control).is_err());
    assert!(task.lineage.reconcile(&Control, &mut NoopObserver).is_err());
    drop(task);
    assert!(Lineage::acquire(&path, spec.clone(), Some(1), &Control).is_err());
    fs::remove_file(collision).unwrap();
    let mut old = Lineage::acquire(&path, spec.clone(), Some(1), &Control).unwrap();
    old.reconcile(&Control, &mut NoopObserver).unwrap();
    drop(old);
    assert!(Lineage::acquire(&path, spec.clone(), None, &Control).is_err());
    let mut changed = spec;
    changed.submission.sql.push(' ');
    assert!(Lineage::acquire(&path, changed, Some(1), &Control).is_err());
}

fn crash_marker(root: &Path, phase: &str) -> ! {
    use std::io::Write;
    let mut file = fs::File::create(root.join("crash-ready.json")).unwrap();
    serde_json::to_writer(
        &mut file,
        &serde_json::json!({"pid":std::process::id(),"phase":phase}),
    )
    .unwrap();
    file.flush().unwrap();
    file.sync_all().unwrap();
    loop {
        std::thread::park_timeout(std::time::Duration::from_secs(1));
    }
}
struct CrashObserver {
    root: PathBuf,
    phase: String,
}
impl ExecutionObserver for CrashObserver {
    fn changes(&mut self, _: &[Change]) {}
    fn metrics(&mut self, _: &Metrics) {}
    fn checkpoint_committed(&mut self, _: &CheckpointInfo) -> Result<()> {
        if self.phase == "external_commit" {
            crash_marker(&self.root, &self.phase);
        }
        Ok(())
    }
    fn checkpoint_reported(&mut self, _: &CheckpointInfo) -> Result<()> {
        if self.phase == "reported" {
            crash_marker(&self.root, &self.phase);
        }
        Ok(())
    }
}
/// Invoked by the owning test process with an explicit isolated root. Normal
/// workspace runs do nothing; only the parent may kill this exact child handle.
#[test]
fn global_stage_crash_child() {
    if let Some(receipt) = std::env::var_os("LUME_GLOBAL_STAGES_IMPORT_RECEIPT") {
        let token =
            change_stages_commit::read_committed(&receipt.to_string_lossy(), &Control).unwrap();
        let path = std::env::var_os("LUME_GLOBAL_STAGES_IMPORT_RESULT").unwrap();
        fs::write(path,serde_json::to_vec(&serde_json::json!({"epoch":token.epoch(),"round_sha256":token.round_sha256(),"pid":std::process::id()})).unwrap()).unwrap();
        return;
    }
    let Some(root) = std::env::var_os("LUME_GLOBAL_STAGES_CHILD_ROOT").map(PathBuf::from) else {
        return;
    };
    let phase = std::env::var("LUME_GLOBAL_STAGES_CRASH_PHASE").unwrap();
    let backend = if std::env::var("LUME_GLOBAL_STAGES_BACKEND").unwrap() == "disk" {
        StateBackend::Disk
    } else {
        StateBackend::Memory
    };
    let spec = spec(&root, backend);
    let path = root.join("lineage");
    let mut task = Task::open(&path, spec, None);
    task.output();
    task.commit(SnapshotKind::Checkpoint, "before-crash");
    task.poll(0);
    if phase == "input" {
        crash_marker(&root, &phase);
    }
    let c = task.collect(SnapshotKind::Savepoint, "before-crash");
    task.lineage
        .publish_observed(c, &Control, || {
            if phase == "before_publish" {
                crash_marker(&root, &phase);
            }
        })
        .unwrap();
    if phase == "decided" {
        crash_marker(&root, &phase);
    }
    task.lineage
        .reconcile(
            &Control,
            &mut CrashObserver {
                root: root.clone(),
                phase,
            },
        )
        .unwrap();
    panic!("crash hook was not reached");
}
fn materialized_log(d: &Decision) -> Vec<Vec<String>> {
    use lume_engine::change_record::ChangeRecord;
    let mut counts = std::collections::BTreeMap::<Vec<String>, i64>::new();
    for file in &d.output().unwrap().files {
        for line in fs::read_to_string(&file.path).unwrap().lines() {
            let c = serde_json::from_str::<ChangeRecord>(line)
                .unwrap()
                .decode()
                .unwrap();
            let row = c.row.iter().map(Value::key).collect();
            *counts.entry(row).or_default() += if c.op.is_add() { 1 } else { -1 };
        }
    }
    counts
        .into_iter()
        .flat_map(|(r, n)| {
            assert!(n >= 0);
            std::iter::repeat_n(r, n as usize)
        })
        .collect()
}
#[test]
fn coordinator_sigkill_at_five_boundaries_recovers_exactly_one_global_output_history() {
    use std::{
        process::{Command, Stdio},
        time::{Duration, Instant},
    };
    for backend in ["memory", "disk"] {
        for phase in [
            "input",
            "before_publish",
            "decided",
            "external_commit",
            "reported",
        ] {
            let root = Dir::new();
            let mut child = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "global_stage_crash_child", "--nocapture"])
                .env("LUME_GLOBAL_STAGES_CHILD_ROOT", &root.0)
                .env("LUME_GLOBAL_STAGES_CRASH_PHASE", phase)
                .env("LUME_GLOBAL_STAGES_BACKEND", backend)
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .spawn()
                .unwrap();
            let deadline = Instant::now() + Duration::from_secs(30);
            while !root.0.join("crash-ready.json").exists() {
                assert!(
                    child.try_wait().unwrap().is_none(),
                    "child exited before {backend}/{phase}"
                );
                if Instant::now() >= deadline {
                    child.kill().unwrap();
                    let _ = child.wait();
                    panic!("child did not reach {backend}/{phase}");
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            // A partially written marker is possible; readiness is established by
            // a complete matching JSON document while this exact child remains live.
            let marker = loop {
                if let Ok(bytes) = fs::read(root.0.join("crash-ready.json"))
                    && let Ok(v) = serde_json::from_slice::<serde_json::Value>(&bytes)
                {
                    break v;
                }
                assert!(Instant::now() < deadline);
                assert!(child.try_wait().unwrap().is_none());
                std::thread::yield_now();
            };
            assert_eq!(marker["pid"].as_u64(), Some(child.id() as u64));
            assert_eq!(marker["phase"], phase);
            assert!(child.try_wait().unwrap().is_none());
            child.kill().unwrap();
            assert!(!child.wait().unwrap().success());
            let spec = spec(
                &root.0,
                if backend == "disk" {
                    StateBackend::Disk
                } else {
                    StateBackend::Memory
                },
            );
            let path = root.0.join("lineage");
            let decided = path.join("change-stages-00000000000000000002.json");
            let latest = if decided.exists() {
                decided
            } else {
                path.join("change-stages-00000000000000000001.json")
            };
            let d = change_stages_commit::read(&latest.to_string_lossy(), &Control).unwrap();
            assert_eq!(
                d.round.epoch,
                if matches!(phase, "input" | "before_publish") {
                    1
                } else {
                    2
                }
            );
            let before = fs::read(&latest).unwrap();
            let mut task = Task::open(&path, spec, Some(&d));
            task.lineage.reconcile(&Control, &mut NoopObserver).unwrap();
            task.output();
            for raw in 0..task.graph.ports.len() {
                while !task.sources[raw].ended {
                    task.poll(raw);
                }
            }
            let final_point = task.commit(SnapshotKind::Final, "after-crash");
            let final_d = change_stages_commit::read(&final_point.location, &Control).unwrap();
            assert_eq!(final_point.source_offset, 5);
            let mut expected = vec![
                vec![Value::Int(1), Value::Int(1), Value::Int(30)],
                vec![Value::Int(2), Value::Int(1), Value::Int(7)],
                vec![Value::Int(3), Value::Int(1), Value::Null],
            ]
            .into_iter()
            .map(|r| r.iter().map(Value::key).collect::<Vec<_>>())
            .collect::<Vec<_>>();
            expected.sort();
            assert_eq!(materialized_log(&final_d), expected, "{backend}/{phase}");
            assert_eq!(fs::read(&latest).unwrap(), before);
            fs::write(root.0.join("scenario.json"),serde_json::to_vec_pretty(&serde_json::json!({"status":"passed","backend":backend,"phase":phase,"killed_pid":marker["pid"],"recovered_epoch":d.round.epoch,"final_location":final_point.location,"source_rows":final_point.source_offset,"output_flow":final_d.output().unwrap().flow,"expected_materialized":expected})).unwrap()).unwrap();
        }
    }
}

#[test]
fn checksummed_output_reordering_and_escaped_state_are_rejected_by_independent_audits() {
    use sha2::{Digest, Sha256};
    let root = Dir::new();
    let spec = spec(&root.0, StateBackend::Memory);
    let path = root.0.join("lineage");
    let mut task = Task::open(&path, spec, None);
    task.output();
    task.commit(SnapshotKind::Checkpoint, "first");
    task.poll(0);
    let c = task.collect(SnapshotKind::Savepoint, "first");
    task.lineage.publish(c, &Control).unwrap();
    let d = task.lineage.latest().unwrap().clone();
    let mut bad = d.clone();
    let output = bad.stages[task.layout.root].output.as_mut().unwrap();
    let prepared = output.prepared.as_mut().unwrap();
    let original = fs::read(&prepared.pending).unwrap();
    let mut lines = std::str::from_utf8(&original)
        .unwrap()
        .lines()
        .collect::<Vec<_>>();
    assert!(lines.len() > 1);
    lines.reverse();
    let reordered = lines.join("\n") + "\n";
    assert_ne!(reordered.as_bytes(), original);
    fs::write(&prepared.pending, &reordered).unwrap();
    prepared.sha256 = format!("{:x}", Sha256::digest(reordered.as_bytes()));
    output.files.last_mut().unwrap().sha256 = prepared.sha256.clone();
    assert!(
        bad.validate(&path, &Control)
            .unwrap_err()
            .message
            .contains("log differs from root")
    );
    fs::write(
        &d.output().unwrap().prepared.as_ref().unwrap().pending,
        original,
    )
    .unwrap();
    d.validate(&path, &Control).unwrap();
    let mut escaped = d.clone();
    let external = root.0.join("foreign-state.jsonl");
    fs::copy(&escaped.stages[0].state.ledger.path, &external).unwrap();
    escaped.stages[0].state.ledger.path = external.to_string_lossy().into();
    assert!(
        escaped
            .validate(&path, &Control)
            .unwrap_err()
            .message
            .contains("state path/length/checksum")
    );
    let mut partial = d.clone();
    partial.stages[1].state = task.lineage.latest().unwrap().stages[1].state.clone();
    partial.stages[1].state.ports[0].sequence = 0;
    assert!(partial.validate(&path, &Control).is_err());
}

#[test]
fn incomplete_final_and_missing_participants_cannot_create_a_global_decision() {
    let root = Dir::new();
    let spec = spec(&root.0, StateBackend::Memory);
    let path = root.0.join("lineage");
    let mut task = Task::open(&path, spec, None);
    task.output();
    task.commit(SnapshotKind::Checkpoint, "first");
    let bindings = participants(&task.graph, "first");
    let c = task
        .lineage
        .begin(
            &SnapshotCommand {
                kind: SnapshotKind::Savepoint,
                correlation_id: Some("empty".into()),
            },
            "owner".into(),
            bindings,
        )
        .unwrap();
    assert!(task.lineage.publish(c, &Control).is_err());
    assert!(
        !path
            .join("change-stages-00000000000000000002.json")
            .exists()
    );
    task.poll(0);
    let c = task.collect(SnapshotKind::Final, "first");
    assert!(
        task.lineage
            .publish(c, &Control)
            .unwrap_err()
            .message
            .contains("Final has unfinished")
    );
    assert!(
        !path
            .join("change-stages-00000000000000000002.json")
            .exists()
    );
}

#[test]
fn committed_release_is_imported_by_another_process_and_requires_published_output() {
    let root = Dir::new();
    let spec = spec(&root.0, StateBackend::Memory);
    let directory = root.0.join("lineage");
    let mut task = Task::open(&directory, spec, None);
    task.output();
    task.commit(SnapshotKind::Checkpoint, "first");
    task.poll(0);
    let info = task.commit(SnapshotKind::Stop, "first");
    let receipt = change_stages_commit::release_location(&directory, info.id);
    let result = root.0.join("import.json");
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "global_stage_crash_child", "--nocapture"])
        .env("LUME_GLOBAL_STAGES_IMPORT_RECEIPT", &receipt)
        .env("LUME_GLOBAL_STAGES_IMPORT_RESULT", &result)
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let pid = child.id();
    assert!(child.wait().unwrap().success());
    let imported: serde_json::Value = serde_json::from_slice(&fs::read(result).unwrap()).unwrap();
    assert_eq!(imported["pid"].as_u64(), Some(pid as u64));
    assert_eq!(imported["epoch"], info.id);
    assert_eq!(
        imported["round_sha256"],
        task.lineage
            .latest()
            .unwrap()
            .round
            .fingerprint(&task.spec)
            .unwrap()
    );
    let prepared = task
        .lineage
        .latest()
        .unwrap()
        .output()
        .unwrap()
        .prepared
        .as_ref()
        .unwrap();
    let published = PathBuf::from(&prepared.published);
    let pending = PathBuf::from(&prepared.pending);
    fs::rename(&published, &pending).unwrap();
    assert!(change_stages_commit::read_committed(&receipt.to_string_lossy(), &Control).is_err());
    fs::rename(pending, published).unwrap();
    change_stages_commit::read_committed(&receipt.to_string_lossy(), &Control).unwrap();
}

#[test]
fn failed_release_publication_keeps_the_decision_unreleased_and_retry_is_idempotent() {
    let root = Dir::new();
    let spec = spec(&root.0, StateBackend::Memory);
    let directory = root.0.join("lineage");
    let mut task = Task::open(&directory, spec, None);
    task.output();
    task.commit(SnapshotKind::Checkpoint, "first");
    task.poll(0);
    let c = task.collect(SnapshotKind::Stop, "first");
    let info = task.lineage.publish(c, &Control).unwrap();
    let receipt = change_stages_commit::release_location(&directory, info.id);
    fs::write(&receipt, b"occupied").unwrap();
    assert!(task.lineage.reconcile(&Control, &mut NoopObserver).is_err());
    assert!(
        task.lineage
            .begin(
                &SnapshotCommand {
                    kind: SnapshotKind::Checkpoint,
                    correlation_id: None
                },
                "next".into(),
                participants(&task.graph, "next")
            )
            .is_err()
    );
    fs::remove_file(&receipt).unwrap();
    let token = task.lineage.reconcile(&Control, &mut NoopObserver).unwrap();
    assert_eq!(token.epoch(), info.id);
    let bytes = fs::read(&receipt).unwrap();
    task.lineage.reconcile(&Control, &mut NoopObserver).unwrap();
    assert_eq!(fs::read(receipt).unwrap(), bytes);
}

use lume_application::*;
use lume_core::*;
use lume_engine::{
    change_task::{ChangeRecord, LocalChangeTask},
    change_task_checkpoint as cp,
};
use lume_sql::FlinkSqlFrontend;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
};
struct Control;
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
}
static SERIAL: AtomicU64 = AtomicU64::new(0);
struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        let p = std::env::temp_dir().join(format!(
            "lume-change-task-{}-{}",
            std::process::id(),
            SERIAL.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn graph(dir: &Directory, query: &str, datagen: bool) -> ChangeGraph {
    let mut session = Session::default();
    session.config.mode = ExecutionMode::Batch;
    let sql=["a","b"].iter().map(|name|if datagen{format!("CREATE TABLE {name}(k BIGINT,v BIGINT) WITH ('connector'='datagen','number-of-rows'='80');")}else{format!("CREATE TABLE {name}(k BIGINT,v BIGINT) WITH ('connector'='filesystem','path'='{}','format'='json');",dir.0.join(format!("{name}.json")).display())}).collect::<String>()+query;
    let mut p = None;
    for stmt in FlinkSqlFrontend.parse(&sql).unwrap() {
        if let Prepared::Plan(plan) = session.prepare(stmt).unwrap() {
            p = Some(plan);
        }
    }
    ChangeGraph::compile(&p.unwrap(), ChangelogMode::Append).unwrap()
}
fn context(dir: &Directory, name: &str) -> ExecutionContext {
    ExecutionContext {
        job_id: name.into(),
        checkpoint_root: Some(dir.0.join("state").to_string_lossy().into()),
        ..Default::default()
    }
}
fn write(dir: &Directory) {
    std::fs::write(
        dir.0.join("a.json"),
        "{\"k\":1,\"v\":2}\n{\"k\":1,\"v\":2}\n{\"k\":2,\"v\":4}\n",
    )
    .unwrap();
    std::fs::write(
        dir.0.join("b.json"),
        "{\"k\":1,\"v\":3}\n{\"k\":3,\"v\":5}\n",
    )
    .unwrap();
}
fn key(row: &[Value]) -> Vec<String> {
    row.iter().map(Value::key).collect()
}
fn physical(files: &[String]) -> (BTreeMap<Vec<String>, i64>, usize) {
    let mut result = BTreeMap::new();
    let mut count = 0;
    for path in files {
        for line in std::fs::read_to_string(path).unwrap().lines() {
            let c: ChangeRecord = serde_json::from_str(line).unwrap();
            let c = c.decode().unwrap();
            let k = key(&c.row);
            let n = result.get(&k).copied().unwrap_or(0) + if c.op.is_add() { 1 } else { -1 };
            assert!(n >= 0);
            if n == 0 {
                result.remove(&k);
            } else {
                result.insert(k, n);
            }
            count += 1;
        }
    }
    (result, count)
}
#[derive(Default)]
struct Seen {
    latest: Option<String>,
}
impl ExecutionObserver for Seen {
    fn changes(&mut self, _: &[Change]) {}
    fn metrics(&mut self, _: &Metrics) {}
    fn checkpoint(&mut self, c: &CheckpointInfo) {
        self.latest = Some(c.location.clone());
    }
}
#[test]
fn real_file_sources_and_outer_aggregate_publish_exact_typed_changes() {
    let dir = Directory::new();
    write(&dir);
    let g = graph(
        &dir,
        "SELECT a.k,COUNT(*) AS n,COUNT(b.v) AS matches,SUM(b.v) AS total FROM a FULL JOIN b ON a.k=b.k GROUP BY a.k",
        false,
    );
    for backend in [StateBackend::Memory, StateBackend::Disk] {
        let mut config = SessionConfig::default();
        config.state.backend = backend;
        let name = format!("file-{backend:?}");
        let mut seen = Seen::default();
        let result = LocalChangeTask
            .execute(
                &g,
                &config,
                &context(&dir, &name),
                &dir.0.join(&name).to_string_lossy(),
                &Control,
                &mut seen,
            )
            .unwrap();
        assert_eq!(result.metrics.input_rows, 5);
        let expected = BTreeMap::from([
            (
                key(&[Value::Int(1), Value::Int(2), Value::Int(2), Value::Int(6)]),
                1,
            ),
            (
                key(&[Value::Int(2), Value::Int(1), Value::Int(0), Value::Null]),
                1,
            ),
            (
                key(&[Value::Null, Value::Int(1), Value::Int(1), Value::Int(5)]),
                1,
            ),
        ]);
        let (materialized, n) = physical(&result.output_files);
        assert_eq!(materialized, expected);
        assert_eq!(n as u64, result.metrics.output_rows);
        let cut = cp::read(seen.latest.as_ref().unwrap()).unwrap();
        assert_eq!(cut.kind, "final");
        assert!(cut.sources.inputs.iter().all(|s| s.ended));
        assert_eq!(cut.sources.input_rows, 5);
        assert_eq!(cut.relation.emitted, n as u64);
    }
}
struct Stop {
    ready: AtomicBool,
}
impl ExecutionControl for Stop {
    fn cancelled(&self) -> bool {
        false
    }
    fn snapshot_command(&self) -> Option<SnapshotCommand> {
        self.ready
            .load(Ordering::SeqCst)
            .then_some(SnapshotCommand {
                kind: SnapshotKind::Stop,
                correlation_id: Some("stop".into()),
            })
    }
}
struct StopSeen<'a> {
    stop: &'a Stop,
    latest: Option<String>,
}
impl ExecutionObserver for StopSeen<'_> {
    fn snapshot_started(&mut self, command: &SnapshotCommand) {
        if command.kind == SnapshotKind::Stop {
            assert_eq!(command.correlation_id.as_deref(), Some("stop"));
        }
    }
    fn changes(&mut self, _: &[Change]) {
        self.stop.ready.store(true, Ordering::SeqCst);
    }
    fn metrics(&mut self, _: &Metrics) {}
    fn checkpoint(&mut self, c: &CheckpointInfo) {
        self.latest = Some(c.location.clone());
    }
}
#[test]
fn zero_checkpoint_interval_is_rejected_before_creating_task_storage() {
    let dir = Directory::new();
    let g = graph(&dir, "SELECT a.k FROM a", true);
    let config = SessionConfig {
        checkpoint_interval_ms: Some(0),
        ..Default::default()
    };
    let error = LocalChangeTask
        .execute(
            &g,
            &config,
            &context(&dir, "zero-interval"),
            &dir.0.join("out").to_string_lossy(),
            &Control,
            &mut NoopObserver,
        )
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Validation);
    assert!(!dir.0.join("state").exists());
    assert!(!dir.0.join("out").exists());
}
#[test]
fn a_stop_request_drains_the_actual_source_batch_then_restores_both_positions() {
    let dir = Directory::new();
    let g = graph(
        &dir,
        "SELECT a.k,a.v,b.k,b.v FROM a FULL JOIN b ON a.k=b.k",
        true,
    );
    let stop = Stop {
        ready: AtomicBool::new(false),
    };
    let mut seen = StopSeen {
        stop: &stop,
        latest: None,
    };
    let result = LocalChangeTask
        .execute(
            &g,
            &SessionConfig::default(),
            &context(&dir, "stop"),
            &dir.0.join("out").to_string_lossy(),
            &stop,
            &mut seen,
        )
        .unwrap();
    assert!(result.stopped);
    let location = seen.latest.unwrap();
    let cut = cp::read(&location).unwrap();
    assert_eq!(cut.kind, "stop");
    for (raw, logical) in cut.sources.inputs.iter().zip(&cut.relation.ports) {
        assert_eq!(raw.state.offset, logical.sequence);
        assert_eq!(raw.delivered, raw.state.offset);
    }
    assert!(cut.sources.input_rows < 160);
    let mut final_seen = Seen::default();
    let done = LocalChangeTask
        .restore(&location, &Control, &mut final_seen)
        .unwrap();
    assert_eq!(done.metrics.input_rows, 160);
    assert_eq!(physical(&done.output_files).0.len(), 80);
    let final_point = final_seen.latest.unwrap();
    let again = LocalChangeTask
        .restore(&final_point, &Control, &mut NoopObserver)
        .unwrap();
    assert_eq!(again.rows, done.rows);
    assert_eq!(again.output_files, done.output_files);
    assert_eq!(again.metrics.output_rows, done.metrics.output_rows);
    assert!(
        LocalChangeTask
            .restore(&location, &Control, &mut NoopObserver)
            .is_err()
    );
}
struct Fault {
    decided: bool,
    location: Option<String>,
    committed: bool,
}
impl ExecutionObserver for Fault {
    fn changes(&mut self, _: &[Change]) {}
    fn metrics(&mut self, _: &Metrics) {}
    fn checkpoint_decided(&mut self, p: &CheckpointInfo) -> Result<()> {
        if p.source_offset > 0 && !self.committed {
            self.location = Some(p.location.clone());
            if self.decided {
                return Err(Error::new(ErrorCode::Io, "lost decision acknowledgement"));
            }
        }
        Ok(())
    }
    fn checkpoint_committed(&mut self, p: &CheckpointInfo) -> Result<()> {
        if p.source_offset > 0 && self.committed {
            self.location = Some(p.location.clone());
            return Err(Error::new(ErrorCode::Io, "lost commit acknowledgement"));
        }
        Ok(())
    }
}
#[test]
fn decided_and_committed_failures_reconcile_once_without_reopening_terminal_inputs() {
    for decided in [true, false] {
        let dir = Directory::new();
        write(&dir);
        let g = graph(&dir, "SELECT a.k,b.k FROM a FULL JOIN b ON a.k=b.k", false);
        let mut observer = Fault {
            decided,
            committed: !decided,
            location: None,
        };
        assert!(
            LocalChangeTask
                .execute(
                    &g,
                    &SessionConfig::default(),
                    &context(&dir, "fault"),
                    &dir.0.join("out").to_string_lossy(),
                    &Control,
                    &mut observer
                )
                .is_err()
        );
        let location = observer.location.unwrap();
        std::fs::remove_file(dir.0.join("a.json")).unwrap();
        std::fs::remove_file(dir.0.join("b.json")).unwrap();
        let done = LocalChangeTask
            .restore(&location, &Control, &mut NoopObserver)
            .unwrap();
        assert_eq!(done.metrics.input_rows, 5);
        assert_eq!(physical(&done.output_files).0.values().sum::<i64>(), 4);
        let repeated = LocalChangeTask
            .restore(&location, &Control, &mut NoopObserver)
            .unwrap();
        assert_eq!(done.output_files, repeated.output_files);
        assert_eq!(
            physical(&done.output_files),
            physical(&repeated.output_files)
        );
    }
}
#[test]
fn changed_file_after_a_nonterminal_cut_is_rejected_before_more_output() {
    let dir = Directory::new();
    write(&dir);
    let g = graph(&dir, "SELECT a.k,b.k FROM a FULL JOIN b ON a.k=b.k", false);
    let stop = Stop {
        ready: AtomicBool::new(false),
    };
    let mut seen = StopSeen {
        stop: &stop,
        latest: None,
    };
    let result = LocalChangeTask
        .execute(
            &g,
            &SessionConfig::default(),
            &context(&dir, "mutated"),
            &dir.0.join("out").to_string_lossy(),
            &stop,
            &mut seen,
        )
        .unwrap();
    let location = seen.latest.unwrap();
    let old = physical(&result.output_files);
    std::fs::write(dir.0.join("b.json"), "{\"k\":99,\"v\":99}\n").unwrap();
    assert!(
        LocalChangeTask
            .restore(&location, &Control, &mut NoopObserver)
            .is_err()
    );
    assert_eq!(old, physical(&result.output_files));
}

#[test]
fn an_ended_source_can_be_deleted_before_restoring_the_other_reader() {
    let dir = Directory::new();
    write(&dir);
    std::fs::write(dir.0.join("a.json"), "").unwrap();
    let g = graph(&dir, "SELECT a.k,b.k FROM a FULL JOIN b ON a.k=b.k", false);
    let stop = Stop {
        ready: AtomicBool::new(false),
    };
    let mut seen = StopSeen {
        stop: &stop,
        latest: None,
    };
    LocalChangeTask
        .execute(
            &g,
            &SessionConfig::default(),
            &context(&dir, "ended"),
            &dir.0.join("out").to_string_lossy(),
            &stop,
            &mut seen,
        )
        .unwrap();
    let location = seen.latest.unwrap();
    let cut = cp::read(&location).unwrap();
    assert!(cut.sources.inputs[0].ended);
    assert!(!cut.sources.inputs[1].ended);
    std::fs::remove_file(dir.0.join("a.json")).unwrap();
    let done = LocalChangeTask
        .restore(&location, &Control, &mut NoopObserver)
        .unwrap();
    assert_eq!(done.metrics.input_rows, 2);
    assert_eq!(physical(&done.output_files).0.values().sum::<i64>(), 2);
}
#[test]
fn active_writer_lease_rejects_concurrent_recovery_and_identity_changes() {
    struct Locked {
        checked: bool,
    }
    impl ExecutionObserver for Locked {
        fn changes(&mut self, _: &[Change]) {}
        fn metrics(&mut self, _: &Metrics) {}
        fn checkpoint_decided(&mut self, p: &CheckpointInfo) -> Result<()> {
            if p.source_offset > 0 {
                let error = LocalChangeTask
                    .restore(&p.location, &Control, &mut NoopObserver)
                    .unwrap_err();
                assert_eq!(error.code, ErrorCode::Conflict);
                self.checked = true;
            }
            Ok(())
        }
    }
    let dir = Directory::new();
    write(&dir);
    let g = graph(&dir, "SELECT a.k,b.k FROM a FULL JOIN b ON a.k=b.k", false);
    let mut observer = Locked { checked: false };
    LocalChangeTask
        .execute(
            &g,
            &SessionConfig::default(),
            &context(&dir, "locked"),
            &dir.0.join("out").to_string_lossy(),
            &Control,
            &mut observer,
        )
        .unwrap();
    assert!(observer.checked);
    assert!(
        LocalChangeTask
            .execute(
                &g,
                &SessionConfig::default(),
                &context(&dir, "locked"),
                &dir.0.join("changed-root").to_string_lossy(),
                &Control,
                &mut NoopObserver
            )
            .is_err()
    );
}
#[test]
fn checksum_correct_raw_cut_and_graph_corruption_publish_no_additional_records() {
    use sha2::{Digest, Sha256};
    let dir = Directory::new();
    write(&dir);
    let g = graph(&dir, "SELECT a.k,b.k FROM a FULL JOIN b ON a.k=b.k", false);
    let stop = Stop {
        ready: AtomicBool::new(false),
    };
    let mut seen = StopSeen {
        stop: &stop,
        latest: None,
    };
    let result = LocalChangeTask
        .execute(
            &g,
            &SessionConfig::default(),
            &context(&dir, "corrupt"),
            &dir.0.join("out").to_string_lossy(),
            &stop,
            &mut seen,
        )
        .unwrap();
    let path = seen.latest.unwrap();
    let original = std::fs::read(&path).unwrap();
    let physical_before = physical(&result.output_files);
    for kind in ["raw", "graph", "scope", "prepared"] {
        let mut envelope: serde_json::Value = serde_json::from_slice(&original).unwrap();
        let mut payload: serde_json::Value =
            serde_json::from_str(envelope["payload"].as_str().unwrap()).unwrap();
        match kind {
            "raw" => payload["sources"]["inputs"][0]["delivered"] = 999.into(),
            "graph" => payload["relation"]["outputs"][0]["fingerprint"][0] = 0.into(),
            "scope" => payload["profile"] = "other".into(),
            "prepared" => payload["prepared"]["published"] = "/not/the/output/root/file".into(),
            _ => unreachable!(),
        };
        let text = serde_json::to_string(&payload).unwrap();
        envelope["sha256"] = format!("{:x}", Sha256::digest(text.as_bytes())).into();
        envelope["payload"] = text.into();
        std::fs::write(&path, serde_json::to_vec(&envelope).unwrap()).unwrap();
        assert!(
            LocalChangeTask
                .restore(&path, &Control, &mut NoopObserver)
                .is_err(),
            "{kind}"
        );
        assert_eq!(physical_before, physical(&result.output_files));
    }
    std::fs::write(&path, original).unwrap();
}

#[cfg(unix)]
#[test]
fn redirected_staging_is_rejected_before_removing_any_pending_alias() {
    let dir = Directory::new();
    write(&dir);
    let g = graph(&dir, "SELECT a.k,b.k FROM a FULL JOIN b ON a.k=b.k", false);
    let stop = Stop {
        ready: AtomicBool::new(false),
    };
    let mut seen = StopSeen {
        stop: &stop,
        latest: None,
    };
    let result = LocalChangeTask
        .execute(
            &g,
            &SessionConfig::default(),
            &context(&dir, "redirect"),
            &dir.0.join("out").to_string_lossy(),
            &stop,
            &mut seen,
        )
        .unwrap();
    let point = seen.latest.unwrap();
    let cut = cp::read(&point).unwrap();
    let pending = PathBuf::from(cut.prepared.unwrap().pending);
    let stage = pending.parent().unwrap();
    let outside = dir.0.join("outside");
    std::fs::create_dir(&outside).unwrap();
    let victim = outside.join(pending.file_name().unwrap());
    std::fs::write(&victim, b"unrelated file must survive recovery").unwrap();
    std::fs::rename(stage, dir.0.join("original-stage")).unwrap();
    std::os::unix::fs::symlink(&outside, stage).unwrap();
    let before = physical(&result.output_files);
    assert!(
        LocalChangeTask
            .restore(&point, &Control, &mut NoopObserver)
            .is_err()
    );
    assert_eq!(
        std::fs::read(victim).unwrap(),
        b"unrelated file must survive recovery"
    );
    assert_eq!(physical(&result.output_files), before);
}

#[test]
fn unbounded_datagen_sources_resume_from_their_actual_positions_without_eof() {
    let dir = Directory::new();
    let mut g = graph(&dir, "SELECT a.k,b.k FROM a FULL JOIN b ON a.k=b.k", true);
    for port in &mut g.ports {
        let SourcePlan::Table(table) = &mut port.source else {
            unreachable!()
        };
        table.options.remove("number-of-rows");
        port.boundedness = Boundedness::Unbounded;
    }
    let mut config = SessionConfig {
        memory_limit_bytes: 4 * 1024 * 1024,
        ..Default::default()
    };
    config.state.backend = StateBackend::Disk;
    let mut location: Option<String> = None;
    let mut previous = 0;
    for _ in 0..3 {
        let stop = Stop {
            ready: AtomicBool::new(false),
        };
        let mut observer = StopSeen {
            stop: &stop,
            latest: None,
        };
        let result = if let Some(point) = &location {
            LocalChangeTask.restore(point, &stop, &mut observer)
        } else {
            LocalChangeTask.execute(
                &g,
                &config,
                &context(&dir, "unbounded"),
                &dir.0.join("out").to_string_lossy(),
                &stop,
                &mut observer,
            )
        }
        .unwrap();
        assert!(result.stopped && result.metrics.input_rows > previous);
        previous = result.metrics.input_rows;
        location = observer.latest;
        let cut = cp::read(location.as_ref().unwrap()).unwrap();
        assert!(cut.sources.inputs.iter().all(|c| !c.ended));
        assert!(cut.graph.ports.iter().all(|p| !p.bounded));
        let a = cut.sources.inputs[0].state.offset;
        let b = cut.sources.inputs[1].state.offset;
        let expected = (1..=a.max(b))
            .map(|i| {
                let row = [
                    if i <= a {
                        Value::Int(i as i64)
                    } else {
                        Value::Null
                    },
                    if i <= b {
                        Value::Int(i as i64)
                    } else {
                        Value::Null
                    },
                ];
                (key(&row), 1)
            })
            .collect::<BTreeMap<_, _>>();
        assert_eq!(physical(&result.output_files).0, expected);
    }
}

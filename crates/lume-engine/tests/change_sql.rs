use lume_application::*;
use lume_core::*;
use lume_engine::{LocalRuntime, change_task_checkpoint as cp, plan_wire::Plan};
use lume_sql::FlinkSqlFrontend;
use std::{
    path::PathBuf,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
};
static SERIAL: AtomicU64 = AtomicU64::new(0);
struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        let p = std::env::temp_dir().join(format!(
            "lume-change-sql-{}-{}",
            std::process::id(),
            SERIAL.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }
    fn context(&self, sql: &str) -> ExecutionContext {
        ExecutionContext {
            job_id: "sql-task".into(),
            checkpoint_root: Some(self.0.join("state").to_string_lossy().into()),
            sql: sql.into(),
            ..Default::default()
        }
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
struct Control;
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
}
#[derive(Default)]
struct Seen {
    latest: Option<String>,
    changes: Vec<Change>,
    points: Vec<CheckpointInfo>,
    attempts: Vec<SnapshotAttempt>,
}
impl ExecutionObserver for Seen {
    fn changes(&mut self, c: &[Change]) {
        self.changes.extend_from_slice(c);
    }
    fn metrics(&mut self, _: &Metrics) {}
    fn checkpoint(&mut self, c: &CheckpointInfo) {
        self.latest = Some(c.location.clone());
        self.points.push(c.clone());
    }
    fn snapshot_attempt(&mut self, a: &SnapshotAttempt) {
        self.attempts.push(a.clone());
    }
}
fn prepare(sql: &str, mode: ExecutionMode) -> (PhysicalPlan, SessionConfig) {
    let mut s = Session::default();
    s.config.mode = mode;
    let mut plan = None;
    for stmt in FlinkSqlFrontend.parse(sql).unwrap() {
        if let Prepared::Plan(p) = s.prepare(stmt).unwrap() {
            plan = Some(p);
        }
    }
    (plan.unwrap(), s.config)
}
fn keys(rows: &[Vec<Value>]) -> Vec<Vec<String>> {
    let mut rows = rows
        .iter()
        .map(|r| r.iter().map(Value::key).collect())
        .collect::<Vec<_>>();
    rows.sort();
    rows
}
#[test]
fn outer_and_private_aggregate_sql_runs_with_its_own_plan_and_recovery_profile() {
    for sql in [
        "SELECT a.k,b.k FROM (VALUES(1),(1),(2),(CAST(NULL AS INT))) a(k) LEFT JOIN (VALUES(1),(1),(3),(CAST(NULL AS INT))) b(k) ON a.k=b.k",
        "SELECT a.k,b.k FROM (VALUES(1),(1),(2)) a(k) RIGHT JOIN (VALUES(1),(1),(3)) b(k) ON a.k=b.k",
        "SELECT a.k,b.k FROM (VALUES(1),(1),(2)) a(k) FULL JOIN (VALUES(1),(1),(3)) b(k) ON a.k=b.k",
        "SELECT a.k,COUNT(*) AS n,SUM(b.k) AS total FROM (VALUES(1),(1),(2)) a(k) FULL JOIN (VALUES(1),(1),(3)) b(k) ON a.k=b.k GROUP BY a.k HAVING COUNT(*)>0",
        "SELECT a.k,b.k FROM (VALUES(1),(2)) a(k) FULL JOIN (VALUES(2),(3)) b(k) ON a.k<b.k WHERE b.k IS NULL OR a.k>1",
        "WITH q AS (SELECT k,COUNT(*) AS n FROM (VALUES(1),(1),(2)) t(k) GROUP BY k) SELECT q.k,q.n,b.k FROM q FULL JOIN (VALUES(1),(3)) b(k) ON q.k=b.k",
        "SELECT k,SUM(n) AS total FROM (SELECT k,COUNT(*) AS n FROM (VALUES(1),(1),(2)) t(k) GROUP BY k) q GROUP BY k",
        "SELECT 42 FROM (SELECT COUNT(*) AS n FROM (VALUES(1),(2)) t(k)) q",
        "SELECT a.k FROM (VALUES(1),(2)) a(k) FULL JOIN (VALUES(2),(3)) b(k) ON a.k=b.k UNION ALL SELECT 9",
        "SELECT a.k,b.k,c.k FROM (VALUES(1),(2)) a(k) FULL JOIN (VALUES(2),(3)) b(k) ON a.k=b.k LEFT JOIN (VALUES(3),(4)) c(k) ON b.k=c.k",
    ] {
        let dir = Directory::new();
        let (batch, bconfig) = prepare(sql, ExecutionMode::Batch);
        let expected = LocalRuntime
            .execute(&batch, &bconfig, &Control, &mut NoopObserver)
            .unwrap();
        let (stream, config) = prepare(sql, ExecutionMode::Streaming);
        assert!(stream.is_streaming_changes());
        let wire = Plan::encode(&stream).unwrap();
        assert!(matches!(wire, Plan::V9(_)));
        assert_eq!(wire.clone().decode().unwrap(), stream);
        LocalRuntime.validate_execution(&stream, &config).unwrap();
        let mut seen = Seen::default();
        let result = LocalRuntime
            .execute_with_context(&stream, &config, &dir.context(sql), &Control, &mut seen)
            .unwrap();
        assert_eq!(keys(&result.rows), keys(&expected.rows), "{sql}");
        assert_eq!(stream.output_schema, batch.output_schema, "{sql}");
        let location = seen.latest.unwrap();
        let d = cp::read(&location).unwrap();
        assert_eq!((d.version, d.profile.as_str()), (2, "sql_change_task"));
        let descriptor = LocalRuntime.recovery_descriptor(&location).unwrap();
        assert_eq!(descriptor.plan, stream);
        assert_eq!(descriptor.sql, sql);
        let context = ExecutionContext {
            restore_from: Some(location),
            ..dir.context(sql)
        };
        let replay = LocalRuntime
            .execute_with_context(
                &descriptor.plan,
                &descriptor.config,
                &context,
                &Control,
                &mut NoopObserver,
            )
            .unwrap();
        assert_eq!(keys(&result.rows), keys(&replay.rows));
        assert_eq!(result.output_files, replay.output_files);
    }
}
#[test]
fn plan9_cannot_be_downgraded_to_old_relational_profiles_or_append_output() {
    let (p, _) = prepare(
        "SELECT COUNT(*) FROM (VALUES(1),(2)) a(k) FULL JOIN (VALUES(2),(3)) b(k) ON a.k=b.k",
        ExecutionMode::Streaming,
    );
    let original = serde_json::to_value(Plan::encode(&p).unwrap()).unwrap();
    for version in [2, 3, 6, 7, 8] {
        let mut bad = original.clone();
        bad["wire_version"] = version.into();
        assert!(
            serde_json::from_value::<Plan>(bad)
                .and_then(|p| p.decode().map_err(serde::de::Error::custom))
                .is_err()
        );
    }
    let mut nested = original;
    assert_eq!(
        nested["input"]["kind"]["join"]["left"]["kind"]["kernel"]["plan"]["changelog"],
        "Append"
    );
    nested["input"]["kind"]["join"]["left"]["kind"]["kernel"]["plan"]["changelog"] =
        "Retract".into();
    assert!(
        serde_json::from_value::<Plan>(nested)
            .and_then(|p| p.decode().map_err(serde::de::Error::custom))
            .is_err()
    );
    let mut bad = p;
    bad.changelog = ChangelogMode::Append;
    assert!(Plan::encode(&bad).is_err());
}
#[test]
fn sql_source_and_sink_capabilities_are_rejected_before_runtime_io() {
    let sql = "CREATE TABLE o(k INT) WITH('connector'='filesystem','path'='/no/such/output','format'='json');INSERT INTO o SELECT a.k FROM (VALUES(1)) a(k) LEFT JOIN (VALUES(1)) b(k) ON a.k=b.k";
    let mut session = Session::default();
    let mut rejected = false;
    for stmt in FlinkSqlFrontend.parse(sql).unwrap() {
        if let Err(error) = session.prepare(stmt) {
            assert_eq!(error.code, ErrorCode::Validation);
            assert!(error.message.contains("append-only"));
            rejected = true;
        }
    }
    assert!(rejected);
    let sql = "CREATE TABLE a(k BIGINT) WITH('connector'='kafka','topic'='a','properties.bootstrap.servers'='127.0.0.1:1','scan.startup.mode'='earliest-offset','format'='json');SELECT a.k FROM a LEFT JOIN (VALUES(CAST(1 AS BIGINT))) b(k) ON a.k=b.k";
    let (plan, config) = prepare(sql, ExecutionMode::Streaming);
    let error = LocalRuntime.validate_execution(&plan, &config).unwrap_err();
    assert_eq!(error.code, ErrorCode::UnsupportedFeature);
    assert!(error.message.contains("Kafka"));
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
            .swap(false, Ordering::SeqCst)
            .then_some(SnapshotCommand {
                kind: SnapshotKind::Stop,
                correlation_id: Some("stop-sql".into()),
            })
    }
}
struct StopSeen<'a> {
    stop: &'a Stop,
    latest: Option<String>,
}
impl ExecutionObserver for StopSeen<'_> {
    fn changes(&mut self, _: &[Change]) {
        self.stop.ready.store(true, Ordering::SeqCst);
    }
    fn metrics(&mut self, _: &Metrics) {}
    fn snapshot_started(&mut self, c: &SnapshotCommand) {
        if c.kind == SnapshotKind::Stop {
            assert_eq!(c.correlation_id.as_deref(), Some("stop-sql"));
        }
    }
    fn checkpoint(&mut self, c: &CheckpointInfo) {
        self.latest = Some(c.location.clone());
    }
}
#[test]
fn sql_stop_and_automatic_restart_descriptor_preserve_the_submission_and_real_offsets() {
    let dir = Directory::new();
    let sql = "CREATE TABLE a(k BIGINT) WITH('connector'='datagen','number-of-rows'='90');CREATE TABLE b(k BIGINT) WITH('connector'='datagen','number-of-rows'='90');SELECT a.k,COUNT(*) AS n FROM a FULL JOIN b ON a.k=b.k GROUP BY a.k";
    let (p, c) = prepare(sql, ExecutionMode::Streaming);
    let context = dir.context(sql);
    let stop = Stop {
        ready: AtomicBool::new(false),
    };
    let mut seen = StopSeen {
        stop: &stop,
        latest: None,
    };
    let partial = LocalRuntime
        .execute_with_context(&p, &c, &context, &stop, &mut seen)
        .unwrap();
    assert!(partial.stopped);
    let location = seen.latest.unwrap();
    assert_eq!(
        LocalRuntime.restart_checkpoint(&context, &Control).unwrap(),
        location
    );
    let descriptor = LocalRuntime.recovery_descriptor(&location).unwrap();
    assert_eq!(descriptor.sql, sql);
    let cut = cp::read(&location).unwrap();
    assert!(cut.sources.input_rows > 0 && cut.sources.input_rows < 180);
    let restore = ExecutionContext {
        job_id: "new-sql-job".into(),
        restore_from: Some(location.clone()),
        ..context
    };
    let mut final_seen = Seen::default();
    let done = LocalRuntime
        .execute_with_context(
            &descriptor.plan,
            &descriptor.config,
            &restore,
            &Control,
            &mut final_seen,
        )
        .unwrap();
    assert_eq!(done.metrics.input_rows, 180);
    assert_eq!(done.rows.len(), 90);
    assert!(
        LocalRuntime
            .execute_with_context(
                &descriptor.plan,
                &descriptor.config,
                &restore,
                &Control,
                &mut NoopObserver
            )
            .is_err()
    );
    let mut corrupt = serde_json::from_slice::<serde_json::Value>(
        &std::fs::read(final_seen.latest.as_ref().unwrap()).unwrap(),
    )
    .unwrap();
    let mut payload: serde_json::Value =
        serde_json::from_str(corrupt["payload"].as_str().unwrap()).unwrap();
    payload["submission"]["sql"] = "changed".into();
    let text = serde_json::to_string(&payload).unwrap();
    corrupt["payload"] = text.clone().into();
    corrupt["sha256"] = lume_engine::checkpoint::hash_bytes(text.as_bytes()).into();
    let bad = dir.0.join("corrupt-sql.json");
    std::fs::write(&bad, serde_json::to_vec(&corrupt).unwrap()).unwrap();
    assert!(
        LocalRuntime
            .recovery_descriptor(&bad.to_string_lossy())
            .is_err()
    );
}

#[test]
fn manual_savepoint_reports_one_attempt_id_through_decision_and_completion() {
    struct Request(AtomicBool);
    impl ExecutionControl for Request {
        fn cancelled(&self) -> bool {
            false
        }
        fn snapshot_command(&self) -> Option<SnapshotCommand> {
            self.0
                .swap(false, Ordering::SeqCst)
                .then_some(SnapshotCommand {
                    kind: SnapshotKind::Savepoint,
                    correlation_id: Some("savepoint-operation".into()),
                })
        }
    }
    let dir = Directory::new();
    let sql = "SELECT a.k,b.k FROM (VALUES(1)) a(k) FULL JOIN (VALUES(1)) b(k) ON a.k=b.k";
    let (plan, config) = prepare(sql, ExecutionMode::Streaming);
    let mut observer = Seen::default();
    LocalRuntime
        .execute_with_context(
            &plan,
            &config,
            &dir.context(sql),
            &Request(AtomicBool::new(true)),
            &mut observer,
        )
        .unwrap();
    let point = observer
        .points
        .iter()
        .find(|p| p.kind == SnapshotKind::Savepoint)
        .unwrap();
    let attempts = observer
        .attempts
        .iter()
        .filter(|a| a.kind == SnapshotKind::Savepoint)
        .collect::<Vec<_>>();
    assert!(attempts.iter().all(|a| a.id == point.id));
    assert_eq!(
        attempts.iter().map(|a| a.phase).collect::<Vec<_>>(),
        vec![
            SnapshotAttemptPhase::Preparing,
            SnapshotAttemptPhase::CommitDecided,
            SnapshotAttemptPhase::Completed
        ]
    );
    assert_eq!(attempts[2].location.as_ref(), Some(&point.location));
    assert!(attempts[2].finished_at.is_some());
}

#[test]
fn changed_active_input_rejects_restore_before_reporting_recovery_ready() {
    struct Readiness(bool);
    impl ExecutionObserver for Readiness {
        fn changes(&mut self, _: &[Change]) {}
        fn metrics(&mut self, _: &Metrics) {}
        fn recovery_ready(&mut self, _: &[Vec<Value>], _: &Metrics) -> Result<()> {
            self.0 = true;
            Ok(())
        }
    }
    let dir = Directory::new();
    for name in ["a", "b"] {
        std::fs::write(dir.0.join(format!("{name}.json")), "{\"k\":1}\n{\"k\":2}\n").unwrap();
    }
    let sql = ["a", "b"].iter().map(|name| format!("CREATE TABLE {name}(k BIGINT) WITH('connector'='filesystem','path'='{}','format'='json');", dir.0.join(format!("{name}.json")).display())).collect::<String>() + "SELECT a.k,b.k FROM a FULL JOIN b ON a.k=b.k";
    let (plan, config) = prepare(&sql, ExecutionMode::Streaming);
    let stop = Stop {
        ready: AtomicBool::new(false),
    };
    let mut seen = StopSeen {
        stop: &stop,
        latest: None,
    };
    let stopped = LocalRuntime
        .execute_with_context(&plan, &config, &dir.context(&sql), &stop, &mut seen)
        .unwrap();
    let location = seen.latest.unwrap();
    let cut = cp::read(&location).unwrap();
    assert!(!cut.sources.inputs[1].ended);
    std::fs::write(dir.0.join("b.json"), "{\"k\":99}\n").unwrap();
    let descriptor = LocalRuntime.recovery_descriptor(&location).unwrap();
    let context = ExecutionContext {
        restore_from: Some(location),
        ..dir.context(&sql)
    };
    let mut observer = Readiness(false);
    assert!(
        LocalRuntime
            .execute_with_context(
                &descriptor.plan,
                &descriptor.config,
                &context,
                &Control,
                &mut observer
            )
            .is_err()
    );
    assert!(
        !observer.0,
        "Restore must not report ready before validating active file fingerprints"
    );
    // A durable terminal/cancellation coordinator may reconcile the decided
    // prefix without reading any active Source. It must not create a new cut.
    let before = std::fs::read_dir(cp::directory(&context).unwrap())
        .unwrap()
        .count();
    let reconciled = LocalRuntime
        .execute_options(
            &descriptor.plan,
            &descriptor.config,
            &context,
            &Control,
            &mut observer,
            lume_engine::ExecutionOptions {
                reconcile_only: true,
                ..Default::default()
            },
        )
        .unwrap();
    assert!(reconciled.stopped && observer.0);
    assert_eq!(keys(&reconciled.rows), keys(&stopped.rows));
    assert_eq!(reconciled.output_files, stopped.output_files);
    assert_eq!(
        std::fs::read_dir(cp::directory(&context).unwrap())
            .unwrap()
            .count(),
        before
    );
}

#[test]
fn durable_stop_keeps_the_zero_cut_and_stops_before_polling_either_input() {
    let dir = Directory::new();
    let sql = "CREATE TABLE a(k BIGINT) WITH('connector'='datagen');CREATE TABLE b(k BIGINT) WITH('connector'='datagen');SELECT a.k,b.k FROM a FULL JOIN b ON a.k=b.k";
    let (plan, config) = prepare(sql, ExecutionMode::Streaming);
    let mut seen = Seen::default();
    let result = LocalRuntime
        .execute_options(
            &plan,
            &config,
            &dir.context(sql),
            &Control,
            &mut seen,
            lume_engine::ExecutionOptions {
                pin_source: true,
                initial_checkpoint: true,
                stop_before_input: Some(SnapshotCommand {
                    kind: SnapshotKind::Stop,
                    correlation_id: Some("persisted-stop".into()),
                }),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(result.stopped);
    assert_eq!(result.metrics.input_rows, 0);
    assert_eq!(
        seen.points
            .iter()
            .map(|p| (p.id, p.kind))
            .collect::<Vec<_>>(),
        vec![(1, SnapshotKind::Checkpoint), (2, SnapshotKind::Stop)]
    );
    assert!(seen.changes.is_empty());
    let cut = cp::read(&seen.latest.unwrap()).unwrap();
    assert_eq!(cut.sources.input_rows, 0);
    assert!(
        cut.sources
            .inputs
            .iter()
            .all(|p| p.state.offset == 0 && !p.ended)
    );
}

#[test]
fn fallible_snapshot_progress_never_polls_input_and_preserves_uncertain_decisions() {
    struct Reject {
        phase: SnapshotAttemptPhase,
        attempts: Vec<SnapshotAttemptPhase>,
    }
    impl ExecutionObserver for Reject {
        fn changes(&mut self, _: &[Change]) {
            panic!("input must remain unpolled");
        }
        fn metrics(&mut self, _: &Metrics) {}
        fn snapshot_attempt(&mut self, a: &SnapshotAttempt) {
            self.attempts.push(a.phase);
        }
        fn snapshot_progress(&mut self, a: &SnapshotAttempt) -> Result<()> {
            if a.phase == self.phase {
                return Err(Error::new(ErrorCode::Io, "rejected snapshot progress"));
            }
            self.snapshot_attempt(a);
            Ok(())
        }
    }
    for phase in [
        SnapshotAttemptPhase::Preparing,
        SnapshotAttemptPhase::CommitDecided,
        SnapshotAttemptPhase::Completed,
    ] {
        let dir = Directory::new();
        let sql = "SELECT a.k,b.k FROM (VALUES(1)) a(k) FULL JOIN (VALUES(2)) b(k) ON a.k=b.k";
        let (plan, config) = prepare(sql, ExecutionMode::Streaming);
        let context = dir.context(sql);
        let mut observer = Reject {
            phase,
            attempts: vec![],
        };
        let error = LocalRuntime
            .execute_with_context(&plan, &config, &context, &Control, &mut observer)
            .unwrap_err();
        assert_eq!(error.message, "rejected snapshot progress");
        let uncertain = phase != SnapshotAttemptPhase::Preparing;
        assert_eq!(
            observer.attempts.last(),
            Some(&if uncertain {
                SnapshotAttemptPhase::RecoveryRequired
            } else {
                SnapshotAttemptPhase::Failed
            })
        );
        assert_eq!(
            cp::directory(&context)
                .unwrap()
                .join("change-task-00000000000000000001.json")
                .exists(),
            uncertain
        );
    }
}

#[test]
fn change_topology_keeps_private_state_on_compute_and_raw_schemas_on_sources() {
    let sql = "WITH q AS (SELECT k,COUNT(*) AS n FROM (VALUES(1),(1),(2)) t(k) GROUP BY k) SELECT q.k,q.n,b.k FROM q FULL JOIN (VALUES(1),(3)) b(k) ON q.k=b.k";
    let (p, _) = prepare(sql, ExecutionMode::Streaming);
    assert!(p.is_streaming_changes());
    assert!(ExecutionGraph::streaming_inputs(&p).is_err());
    let g = ExecutionGraph::changing_inputs(&p).unwrap();
    assert_eq!(g.tasks.len(), 3);
    assert_eq!(g.exchanges.len(), 2);
    assert_eq!(g.exchanges[0].schema.len(), 1);
    assert_eq!(g.tasks[2].role, TaskRole::Compute);
    for n in p
        .nodes
        .iter()
        .filter(|n| n.label.contains("Aggregate") || n.label.contains("Join"))
    {
        assert!(g.tasks[2].operator_ids.contains(&n.id));
    }
    let mut cycle = p.clone();
    let n = cycle.nodes.last_mut().unwrap();
    n.inputs.push(n.id);
    assert!(ExecutionGraph::changing_inputs(&cycle).is_err());
    let mut invalid = p.clone();
    invalid.nodes.pop();
    if let Some(n) = invalid.nodes.last_mut() {
        n.inputs.push(usize::MAX);
    }
    assert!(ExecutionGraph::changing_inputs(&invalid).is_err());
}

use lume_application::*;
use lume_core::*;
use lume_engine::{LocalRuntime, plan_wire::Plan};
use lume_sql::FlinkSqlFrontend;
use std::sync::atomic::{AtomicBool, Ordering};
fn prepare(sql: &str, mode: ExecutionMode) -> (PhysicalPlan, SessionConfig) {
    let mut session = Session::default();
    session.config.mode = mode;
    let mut plan = None;
    for statement in FlinkSqlFrontend.parse(sql).unwrap() {
        if let Prepared::Plan(p) = session.prepare(statement).unwrap() {
            plan = Some(p);
        }
    }
    (plan.unwrap(), session.config)
}
struct Control;
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
}
fn keys(rows: &[Vec<Value>]) -> Vec<Vec<String>> {
    let mut v = rows
        .iter()
        .map(|r| r.iter().map(Value::key).collect())
        .collect::<Vec<_>>();
    v.sort();
    v
}
#[test]
fn incremental_inner_cross_and_nested_joins_match_bounded_batch_relations() {
    for sql in [
        "SELECT a.k,b.k FROM (VALUES (1),(1),(2),(CAST(NULL AS INT))) a(k) JOIN (VALUES (1),(1),(3),(CAST(NULL AS INT))) b(k) ON a.k=b.k",
        "SELECT a.k,b.k FROM (VALUES (1),(2),(3)) a(k) JOIN (VALUES (1),(2),(3)) b(k) ON a.k<b.k",
        "SELECT a.k,b.k FROM (VALUES (1),(2)) a(k) CROSS JOIN (VALUES (3),(4)) b(k)",
        "SELECT a.k,b.k FROM (VALUES (1),(1),(2)) a(k) JOIN (VALUES (1),(2)) b(k) ON a.k=b.k AND a.k>1",
        "SELECT COUNT(*) FROM (VALUES (1),(1),(2)) a(k) JOIN (VALUES (1),(1),(2)) b(k) ON a.k=b.k",
        "WITH q AS (SELECT a.k FROM (VALUES (1),(1),(2)) a(k) JOIN (VALUES (1),(2)) b(k) ON a.k=b.k) SELECT q.k,c.k FROM q JOIN (VALUES (1),(2)) c(k) ON q.k=c.k",
        "SELECT a.k,b.k FROM (SELECT k FROM (VALUES (1),(2)) t(k) UNION ALL SELECT 2) a JOIN (VALUES (1),(2),(2)) b(k) ON a.k=b.k",
        "SELECT a.k FROM (VALUES (1),(2)) a(k) JOIN (VALUES (1),(2)) b(k) ON a.k=b.k UNION ALL SELECT 3",
        "SELECT k FROM (VALUES (1),(1),(2)) a(k) JOIN (VALUES (1),(2)) b(k) USING(k)",
        "SELECT COUNT(*) FROM (VALUES (CAST('-0.0' AS DOUBLE))) a(k) JOIN (VALUES (CAST('0.0' AS DOUBLE))) b(k) ON a.k=b.k",
    ] {
        let (batch, c) = prepare(sql, ExecutionMode::Batch);
        let expected = LocalRuntime
            .execute(&batch, &c, &Control, &mut NoopObserver)
            .unwrap();
        let (stream, c) = prepare(sql, ExecutionMode::Streaming);
        assert!(stream.is_streaming_join());
        let encoded = Plan::encode(&stream).unwrap();
        assert!(matches!(encoded, Plan::V8(_)));
        assert_eq!(encoded.clone().decode().unwrap(), stream);
        let result = LocalRuntime
            .execute(&stream, &c, &Control, &mut NoopObserver)
            .unwrap();
        assert_eq!(keys(&result.rows), keys(&expected.rows), "{sql}");
    }
}
#[test]
fn incremental_join_has_a_separate_wire_profile() {
    let (p, _) = prepare(
        "SELECT a.k,b.k FROM (VALUES (1)) a(k) JOIN (VALUES (1)) b(k) ON a.k=b.k",
        ExecutionMode::Streaming,
    );
    let original = serde_json::to_value(Plan::encode(&p).unwrap()).unwrap();
    for version in [2, 3, 6, 7] {
        let mut bad = original.clone();
        bad["wire_version"] = version.into();
        assert!(
            serde_json::from_value::<Plan>(bad)
                .and_then(|p| p.decode().map_err(serde::de::Error::custom))
                .is_err()
        );
    }
    let mut private_group = original;
    let kernel = &mut private_group["input"]["kind"]["join"]["left"]["kind"]["kernel"]["plan"];
    assert_eq!(kernel["group_by"], serde_json::json!([]));
    kernel["group_by"] = serde_json::json!([{"InputRef":0}]);
    assert!(
        serde_json::from_value::<Plan>(private_group)
            .and_then(|p| p.decode().map_err(serde::de::Error::custom))
            .is_err()
    );
}
#[test]
fn stop_restore_keeps_both_sides_and_original_offsets_in_each_state_backend() {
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
                    correlation_id: None,
                })
        }
    }
    struct Seen<'a> {
        stop: &'a Stop,
        path: Option<String>,
    }
    impl ExecutionObserver for Seen<'_> {
        fn changes(&mut self, _: &[Change]) {}
        fn metrics(&mut self, m: &Metrics) {
            if m.input_rows >= 1 {
                self.stop.ready.store(true, Ordering::SeqCst);
            }
        }
        fn checkpoint(&mut self, p: &CheckpointInfo) {
            self.path = Some(p.location.clone());
        }
    }
    for backend in ["memory", "disk"] {
        let directory = std::env::temp_dir().join(format!(
            "lume-stream-join-unit-{}-{backend}",
            std::process::id()
        ));
        std::fs::create_dir_all(&directory).unwrap();
        let text = format!(
            "SET 'lume.state.backend'='{backend}'; WITH a(k) AS (VALUES (1),(1),(2)),b(k) AS (VALUES (1),(1),(2)) SELECT a.k,b.k FROM a JOIN b ON a.k=b.k"
        );
        let (p, c) = prepare(&text, ExecutionMode::Streaming);
        let x = ExecutionContext {
            job_id: "join".into(),
            checkpoint_root: Some(directory.to_string_lossy().into()),
            ..Default::default()
        };
        let stop = Stop {
            ready: AtomicBool::new(false),
        };
        let mut seen = Seen {
            stop: &stop,
            path: None,
        };
        let result = LocalRuntime
            .execute_with_context(&p, &c, &x, &stop, &mut seen)
            .unwrap();
        assert!(result.stopped);
        let snapshot = lume_engine::checkpoint::read(seen.path.as_ref().unwrap()).unwrap();
        assert_eq!(snapshot.version, 12);
        assert!(snapshot.join_state.is_some());
        let restored = ExecutionContext {
            restore_from: seen.path,
            ..x
        };
        let result = LocalRuntime
            .execute_with_context(&p, &c, &restored, &Control, &mut NoopObserver)
            .unwrap();
        assert_eq!(result.rows.len(), 5);
        let _ = std::fs::remove_dir_all(directory);
    }
}

#[test]
fn join_result_labels_empty_count_and_signed_zero_match_sql_semantics() {
    let (p, c) = prepare(
        "SELECT a.k,b.k FROM (VALUES (1)) a(k) JOIN (VALUES (1)) b(k) ON a.k=b.k",
        ExecutionMode::Streaming,
    );
    assert_eq!(
        p.output_schema
            .iter()
            .map(|f| f.name.as_str())
            .collect::<Vec<_>>(),
        vec!["k", "k0"]
    );
    assert_eq!(
        LocalRuntime
            .execute(&p, &c, &Control, &mut NoopObserver)
            .unwrap()
            .rows
            .len(),
        1
    );
    let (p, c) = prepare(
        "SELECT COUNT(*) AS n FROM (VALUES (1)) a(k) JOIN (VALUES (2)) b(k) ON a.k=b.k",
        ExecutionMode::Streaming,
    );
    assert!(
        LocalRuntime
            .execute(&p, &c, &Control, &mut NoopObserver)
            .unwrap()
            .rows
            .is_empty()
    );
    for mode in [ExecutionMode::Streaming, ExecutionMode::Batch] {
        let (p, c) = prepare(
            "SELECT COUNT(*) AS n FROM (VALUES (CAST('-0.0' AS DOUBLE))) a(k) JOIN (VALUES (CAST('0.0' AS DOUBLE))) b(k) USING(k)",
            mode,
        );
        assert_eq!(
            LocalRuntime
                .execute(&p, &c, &Control, &mut NoopObserver)
                .unwrap()
                .rows,
            vec![vec![Value::Int(1)]]
        );
    }
    for mode in [ExecutionMode::Streaming, ExecutionMode::Batch] {
        let (p, c) = prepare(
            "SELECT COUNT(*) AS c FROM (SELECT k+2147483647 AS k FROM (VALUES (1)) t(k)) a JOIN (VALUES (-2147483648)) b(k) ON a.k=b.k",
            mode,
        );
        assert_eq!(
            LocalRuntime
                .execute(&p, &c, &Control, &mut NoopObserver)
                .unwrap()
                .rows,
            vec![vec![Value::Int(1)]]
        );
    }
    let mut session = Session::default();
    let statement=FlinkSqlFrontend.parse("SELECT q.k FROM (SELECT a.k,b.k FROM (VALUES (1)) a(k) JOIN (VALUES (1)) b(k) ON a.k=b.k) q").unwrap().remove(0);
    assert!(session.prepare(statement).is_err());
}

#[test]
fn a_requested_stop_drains_all_derived_matches_before_advancing_the_cut() {
    struct Stop {
        requested: AtomicBool,
    }
    impl ExecutionControl for Stop {
        fn cancelled(&self) -> bool {
            false
        }
        fn snapshot_command(&self) -> Option<SnapshotCommand> {
            self.requested
                .load(Ordering::SeqCst)
                .then_some(SnapshotCommand {
                    kind: SnapshotKind::Stop,
                    correlation_id: None,
                })
        }
    }
    struct Seen<'a> {
        stop: &'a Stop,
        path: Option<String>,
        first: u64,
    }
    impl ExecutionObserver for Seen<'_> {
        fn changes(&mut self, _: &[Change]) {}
        fn metrics(&mut self, m: &Metrics) {
            if m.output_rows > 0 && !self.stop.requested.swap(true, Ordering::SeqCst) {
                self.first = m.output_rows;
            }
        }
        fn checkpoint(&mut self, p: &CheckpointInfo) {
            self.path = Some(p.location.clone());
        }
    }
    let values = std::iter::repeat_n("(1)", 50).collect::<Vec<_>>().join(",");
    let (p, c) = prepare(
        &format!("SELECT a.k,b.k FROM (VALUES {values}) a(k) CROSS JOIN (VALUES {values}) b(k)"),
        ExecutionMode::Streaming,
    );
    let directory =
        std::env::temp_dir().join(format!("lume-join-pending-unit-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let x = ExecutionContext {
        job_id: "join".into(),
        checkpoint_root: Some(directory.to_string_lossy().into()),
        ..Default::default()
    };
    let control = Stop {
        requested: AtomicBool::new(false),
    };
    let mut seen = Seen {
        stop: &control,
        path: None,
        first: 0,
    };
    let done = LocalRuntime
        .execute_with_context(&p, &c, &x, &control, &mut seen)
        .unwrap();
    assert!(done.stopped && seen.first > 0 && seen.first < 2500);
    assert_eq!(done.metrics.output_rows, 2500);
    let saved = lume_engine::checkpoint::read(seen.path.as_ref().unwrap()).unwrap();
    assert_eq!(saved.join_state.unwrap().produced, 2500);
    assert_eq!(saved.stream_cut.unwrap().input_rows, 100);
    let restored = ExecutionContext {
        restore_from: seen.path,
        ..x
    };
    let replay = LocalRuntime
        .execute_with_context(&p, &c, &restored, &Control, &mut NoopObserver)
        .unwrap();
    assert_eq!(replay.metrics.output_rows, 2500);
    let _ = std::fs::remove_dir_all(directory);
}

#[test]
fn rehashed_join_state_cannot_replace_a_typed_payload_with_a_silent_null() {
    struct Stop {
        requested: AtomicBool,
    }
    impl ExecutionControl for Stop {
        fn cancelled(&self) -> bool {
            false
        }
        fn snapshot_command(&self) -> Option<SnapshotCommand> {
            self.requested
                .load(Ordering::SeqCst)
                .then_some(SnapshotCommand {
                    kind: SnapshotKind::Stop,
                    correlation_id: None,
                })
        }
    }
    struct Seen<'a> {
        control: &'a Stop,
        path: Option<String>,
    }
    impl ExecutionObserver for Seen<'_> {
        fn changes(&mut self, _: &[Change]) {}
        fn metrics(&mut self, m: &Metrics) {
            if m.input_rows > 0 {
                self.control.requested.store(true, Ordering::SeqCst);
            }
        }
        fn checkpoint(&mut self, p: &CheckpointInfo) {
            self.path = Some(p.location.clone());
        }
    }
    let (p, c) = prepare(
        "SELECT a.v FROM (VALUES (1,10)) a(k,v) JOIN (VALUES (1)) b(k) ON a.k=b.k",
        ExecutionMode::Streaming,
    );
    let directory =
        std::env::temp_dir().join(format!("lume-join-typed-state-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let x = ExecutionContext {
        job_id: "join".into(),
        checkpoint_root: Some(directory.to_string_lossy().into()),
        ..Default::default()
    };
    let control = Stop {
        requested: AtomicBool::new(false),
    };
    let mut seen = Seen {
        control: &control,
        path: None,
    };
    LocalRuntime
        .execute_with_context(&p, &c, &x, &control, &mut seen)
        .unwrap();
    let saved = lume_engine::checkpoint::read(seen.path.as_ref().unwrap()).unwrap();
    let mut state = saved.join_state.unwrap();
    let mut entries = std::fs::read_to_string(&state.state.path)
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str::<serde_json::Value>(s).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(entries.len(), 1);
    let bytes = entries[0]["value"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b.as_u64().unwrap() as u8)
        .collect::<Vec<_>>();
    let mut row: Vec<lume_engine::wire::v1::Value> = serde_json::from_slice(&bytes).unwrap();
    let last = row.len() - 1;
    row[last] = (&Value::String("bad".into())).into();
    let bytes = serde_json::to_vec(&row).unwrap();
    entries[0]["value"] = serde_json::to_value(bytes).unwrap();
    let text = entries
        .iter()
        .map(|e| serde_json::to_string(e).unwrap() + "\n")
        .collect::<String>();
    let path = directory.join("bad-state.jsonl");
    std::fs::write(&path, &text).unwrap();
    state.state.path = path.to_string_lossy().into();
    state.state.bytes = text.len() as u64;
    state.state.sha256 = lume_engine::checkpoint::hash_bytes(text.as_bytes());
    state.state.logical_bytes = entries
        .iter()
        .map(|e| (e["key"].as_array().unwrap().len() + e["value"].as_array().unwrap().len()) as u64)
        .sum();
    let SourcePlan::Relational(input) = &p.source else {
        panic!("Join source")
    };
    let (graph, _) = JoinFlow::compile(input).unwrap();
    let error = lume_engine::stream_join::JoinState::open(graph, &c, None, Some(&state), &Control)
        .err()
        .expect("typed state rejected");
    assert_eq!(error.code, ErrorCode::Validation);
    assert!(error.message.contains("typed port"));
    let _ = std::fs::remove_dir_all(directory);
}

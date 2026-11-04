use lume_application::*;
use lume_core::*;
use lume_engine::{
    LocalRuntime,
    rel_stage::{self, Action, ArtifactRef},
};
use lume_sql::FlinkSqlFrontend;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "lume-rel-stage-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}
impl Drop for Temp {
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
    changes: usize,
    checkpoint: Option<String>,
}
impl ExecutionObserver for Seen {
    fn changes(&mut self, c: &[Change]) {
        self.changes += c.len()
    }
    fn metrics(&mut self, _: &Metrics) {}
    fn checkpoint(&mut self, c: &CheckpointInfo) {
        self.checkpoint = Some(c.location.clone())
    }
}
fn prepare(sql: &str) -> (PhysicalPlan, SessionConfig) {
    let mut s = Session::default();
    s.config.mode = ExecutionMode::Batch;
    let mut plan = None;
    for st in FlinkSqlFrontend.parse(sql).unwrap() {
        if let Prepared::Plan(p) = s.prepare(st).unwrap() {
            plan = Some(p)
        }
    }
    (plan.unwrap(), s.config)
}
fn run(
    p: &PhysicalPlan,
    c: &SessionConfig,
    x: &ExecutionContext,
    attempt: &str,
    action: &Action,
    o: &mut Seen,
) -> Result<ExecutionResult> {
    run_layout(p, c, x, attempt, action, o, RelBatchLayout::Hash)
}
fn run_layout(
    p: &PhysicalPlan,
    c: &SessionConfig,
    x: &ExecutionContext,
    attempt: &str,
    action: &Action,
    o: &mut Seen,
    layout: RelBatchLayout,
) -> Result<ExecutionResult> {
    rel_stage::Task {
        plan: p,
        config: c,
        context: x,
        attempt,
        control: &Control,
        observer: o,
        kernel: &LocalRuntime,
    }
    .execute_layout(action, layout)
}

fn execute_graph(
    p: &PhysicalPlan,
    c: &SessionConfig,
    x: &ExecutionContext,
) -> (ExecutionResult, BTreeMap<StageId, ArtifactRef>, Seen) {
    execute_graph_layout(p, c, x, RelBatchLayout::Hash)
}
fn execute_graph_layout(
    p: &PhysicalPlan,
    c: &SessionConfig,
    x: &ExecutionContext,
    layout: RelBatchLayout,
) -> (ExecutionResult, BTreeMap<StageId, ArtifactRef>, Seen) {
    let mut seen = Seen::default();
    run_layout(p, c, x, "pin", &Action::Prepare, &mut seen, layout).unwrap();
    let graph = RelBatchPlan::build_layout(p, c.parallelism, layout).unwrap();
    let mut refs: BTreeMap<StageId, ArtifactRef> = BTreeMap::new();
    for id in graph.dag.validate().unwrap() {
        let inputs = graph
            .parents(id)
            .unwrap()
            .iter()
            .map(|p| refs[p].clone())
            .collect();
        let attempt = format!("a-{id}");
        let result = run_layout(
            p,
            c,
            x,
            &attempt,
            &Action::Execute {
                generation: "pin".into(),
                stage: id,
                inputs,
            },
            &mut seen,
            layout,
        )
        .unwrap();
        if id == graph.final_id {
            return (result, refs, seen);
        }
        assert_eq!(seen.changes, 0);
        let reference = ArtifactRef { stage: id, attempt };
        rel_stage::inspect_layout(p, c, x, "pin", &reference, &Control, layout).unwrap();
        refs.insert(id, reference);
    }
    panic!("missing Final");
}
#[test]
fn broadcast_matches_local_queries_and_keeps_global_right_rows_and_terminal_cuts() {
    let cases: serde_json::Value =
        serde_json::from_str(include_str!("../../../compatibility/join-cases.json")).unwrap();
    let multiset = |rows: &[Vec<Value>]| {
        let mut keys = rows
            .iter()
            .map(|r| serde_json::to_string(&r.iter().map(Value::key).collect::<Vec<_>>()).unwrap())
            .collect::<Vec<_>>();
        keys.sort();
        keys
    };
    for case in cases.as_array().unwrap() {
        let (p, mut c) = prepare(case["sql"].as_str().unwrap());
        let expected = LocalRuntime
            .execute(&p, &c, &Control, &mut NoopObserver)
            .unwrap();
        for parallelism in [1, 4, 32] {
            c.parallelism = parallelism;
            let tmp = Temp::new();
            let x = ExecutionContext {
                job_id: "job".into(),
                checkpoint_root: Some(tmp.0.to_string_lossy().into()),
                ..Default::default()
            };
            let (actual, _, seen) = execute_graph_layout(&p, &c, &x, RelBatchLayout::Broadcast);
            assert_eq!(
                multiset(&actual.rows),
                multiset(&expected.rows),
                "{} p{parallelism}",
                case["id"]
            );
            assert_eq!(actual.schema, expected.schema);
            assert_eq!(actual.metrics.input_rows, expected.metrics.input_rows);
            let snapshot =
                lume_engine::checkpoint::read(seen.checkpoint.as_ref().unwrap()).unwrap();
            assert_eq!(snapshot.version, 6);
            assert_eq!(snapshot.config.parallelism, parallelism);
            assert_eq!(
                snapshot.relation_cut.unwrap().input_rows,
                expected.metrics.input_rows
            );
            std::fs::remove_dir_all(tmp.0.join("job/relations")).unwrap();
            let restore = ExecutionContext {
                restore_from: seen.checkpoint,
                ..x
            };
            let replay = run_layout(
                &p,
                &c,
                &restore,
                "restore",
                &Action::RestoreFinal,
                &mut Seen::default(),
                RelBatchLayout::Broadcast,
            )
            .unwrap();
            assert_eq!(multiset(&replay.rows), multiset(&expected.rows));
        }
    }
}
#[test]
fn broadcast_right_identity_distinguishes_null_duplicates_and_empty_inputs() {
    let cases = [
        (
            "SELECT l.k,r.k FROM (VALUES (1),(CAST(NULL AS INT))) AS l(k) FULL JOIN (VALUES (2),(2),(CAST(NULL AS INT))) AS r(k) ON FALSE",
            vec![
                vec![Value::Int(1), Value::Null],
                vec![Value::Null, Value::Null],
                vec![Value::Null, Value::Int(2)],
                vec![Value::Null, Value::Int(2)],
                vec![Value::Null, Value::Null],
            ],
        ),
        (
            "SELECT l.k,r.k FROM (VALUES (3),(5)) AS l(k) RIGHT JOIN (VALUES (2),(2),(4),(7),(CAST(NULL AS INT))) AS r(k) ON l.k>r.k",
            vec![
                vec![Value::Int(3), Value::Int(2)],
                vec![Value::Int(3), Value::Int(2)],
                vec![Value::Int(5), Value::Int(2)],
                vec![Value::Int(5), Value::Int(2)],
                vec![Value::Int(5), Value::Int(4)],
                vec![Value::Null, Value::Int(7)],
                vec![Value::Null, Value::Null],
            ],
        ),
        (
            "SELECT l.k,r.k FROM (SELECT k FROM (VALUES (1)) AS a(k) WHERE k<0) AS l FULL JOIN (VALUES (CAST(NULL AS INT)),(CAST(NULL AS INT)),(2)) AS r(k) ON TRUE",
            vec![
                vec![Value::Null, Value::Null],
                vec![Value::Null, Value::Null],
                vec![Value::Null, Value::Int(2)],
            ],
        ),
        (
            "SELECT l.k,r.k FROM (VALUES (1),(CAST(NULL AS INT))) AS l(k) FULL JOIN (SELECT k FROM (VALUES (2)) AS b(k) WHERE k<0) AS r ON TRUE",
            vec![
                vec![Value::Int(1), Value::Null],
                vec![Value::Null, Value::Null],
            ],
        ),
        (
            "SELECT l.k,r.k FROM (VALUES (CAST(NULL AS INT)),(CAST(NULL AS INT))) AS l(k) FULL JOIN (VALUES (CAST(NULL AS INT)),(CAST(NULL AS INT))) AS r(k) ON TRUE",
            vec![vec![Value::Null, Value::Null]; 4],
        ),
        (
            "SELECT COUNT(*) FROM (VALUES (1),(2)) AS l(k) FULL JOIN (VALUES (3),(4),(5)) AS r(k) ON TRUE",
            vec![vec![Value::Int(6)]],
        ),
        (
            "SELECT COUNT(*) FROM (SELECT k FROM (VALUES (1)) AS a(k) WHERE k<0) AS l RIGHT JOIN (VALUES (3),(4),(5)) AS r(k) ON TRUE",
            vec![vec![Value::Int(3)]],
        ),
        (
            "SELECT COUNT(*) FROM (VALUES (1),(2)) AS l(k) FULL JOIN (SELECT k FROM (VALUES (3)) AS b(k) WHERE k<0) AS r ON TRUE",
            vec![vec![Value::Int(2)]],
        ),
        (
            "SELECT COUNT(*) FROM (VALUES (1),(2)) AS l(k) FULL JOIN (VALUES (3),(4),(5)) AS r(k) ON FALSE",
            vec![vec![Value::Int(5)]],
        ),
    ];
    let keys = |rows: &[Vec<Value>]| {
        let mut rows = rows
            .iter()
            .map(|r| r.iter().map(Value::key).collect::<Vec<_>>())
            .collect::<Vec<_>>();
        rows.sort();
        rows
    };
    for (sql, expected) in cases {
        let (p, mut c) = prepare(sql);
        c.parallelism = 4;
        let tmp = Temp::new();
        let x = ExecutionContext {
            job_id: "job".into(),
            checkpoint_root: Some(tmp.0.to_string_lossy().into()),
            ..Default::default()
        };
        let (actual, _, _) = execute_graph_layout(&p, &c, &x, RelBatchLayout::Broadcast);
        assert_eq!(keys(&actual.rows), keys(&expected), "{sql}");
    }
}
#[test]
fn broadcast_match_sidecar_corruption_and_old_profile_use_are_rejected() {
    let (p, mut c) = prepare(
        "SELECT a.k,b.k FROM (VALUES (1),(2)) AS a(k) FULL JOIN (VALUES (1),(3)) AS b(k) ON a.k=b.k",
    );
    c.parallelism = 4;
    let tmp = Temp::new();
    let x = ExecutionContext {
        job_id: "job".into(),
        checkpoint_root: Some(tmp.0.to_string_lossy().into()),
        ..Default::default()
    };
    let (_, refs, _) = execute_graph_layout(&p, &c, &x, RelBatchLayout::Broadcast);
    let g = RelBatchPlan::build_layout(&p, 4, RelBatchLayout::Broadcast).unwrap();
    let id = g
        .stages
        .values()
        .find(|s| matches!(s.op, RelStageOp::BroadcastProbe { .. }))
        .unwrap()
        .id;
    let r = &refs[&id];
    assert!(rel_stage::inspect(&p, &c, &x, "pin", r, &Control).is_err());
    let folder = tmp
        .0
        .join(format!("job/relations/stage-{id}-{}", r.attempt));
    std::fs::write(folder.join("right-matched.bits"), [255u8]).unwrap();
    let error =
        rel_stage::inspect_layout(&p, &c, &x, "pin", r, &Control, RelBatchLayout::Broadcast)
            .unwrap_err();
    assert_eq!(error.code, ErrorCode::Io);
}
#[test]
fn broadcast_resolve_rejects_mixed_left_or_right_parent_attempts_with_identical_cuts() {
    let (p, mut c) = prepare(
        "SELECT a.k,b.k FROM (VALUES (1),(2)) AS a(k) FULL JOIN (VALUES (1),(3)) AS b(k) ON a.k=b.k",
    );
    c.parallelism = 4;
    let tmp = Temp::new();
    let x = ExecutionContext {
        job_id: "job".into(),
        checkpoint_root: Some(tmp.0.to_string_lossy().into()),
        ..Default::default()
    };
    let (_, refs, _) = execute_graph_layout(&p, &c, &x, RelBatchLayout::Broadcast);
    let g = RelBatchPlan::build_layout(&p, 4, RelBatchLayout::Broadcast).unwrap();
    let probe = g
        .stages
        .values()
        .find(|s| matches!(s.op, RelStageOp::BroadcastProbe { .. }))
        .unwrap()
        .id;
    let resolve = g
        .stages
        .values()
        .find(|s| matches!(s.op, RelStageOp::BroadcastResolve { .. }))
        .unwrap()
        .id;
    for changed in g.parents(probe).unwrap() {
        let attempt = format!("rebuilt-{changed}");
        run_layout(
            &p,
            &c,
            &x,
            &attempt,
            &Action::Execute {
                generation: "pin".into(),
                stage: changed,
                inputs: g
                    .parents(changed)
                    .unwrap()
                    .iter()
                    .map(|i| refs[i].clone())
                    .collect(),
            },
            &mut Seen::default(),
            RelBatchLayout::Broadcast,
        )
        .unwrap();
        let parents = g
            .parents(probe)
            .unwrap()
            .iter()
            .map(|id| {
                if *id == changed {
                    ArtifactRef {
                        stage: *id,
                        attempt: attempt.clone(),
                    }
                } else {
                    refs[id].clone()
                }
            })
            .collect();
        let next_probe = format!("probe-{changed}");
        run_layout(
            &p,
            &c,
            &x,
            &next_probe,
            &Action::Execute {
                generation: "pin".into(),
                stage: probe,
                inputs: parents,
            },
            &mut Seen::default(),
            RelBatchLayout::Broadcast,
        )
        .unwrap();
        let inputs = g
            .parents(resolve)
            .unwrap()
            .iter()
            .map(|id| {
                if *id == probe {
                    ArtifactRef {
                        stage: *id,
                        attempt: next_probe.clone(),
                    }
                } else {
                    refs[id].clone()
                }
            })
            .collect();
        let error = run_layout(
            &p,
            &c,
            &x,
            &format!("resolve-{changed}"),
            &Action::Execute {
                generation: "pin".into(),
                stage: resolve,
                inputs,
            },
            &mut Seen::default(),
            RelBatchLayout::Broadcast,
        )
        .unwrap_err();
        assert!(
            error.message.contains("same accepted generation"),
            "{error:?}"
        );
    }
}
#[test]
fn partition_join_graph_routes_matching_types_and_keeps_residual_fallbacks() {
    let (p, _) = prepare(
        "SELECT a.k FROM (VALUES (1,1)) AS a(k,v) JOIN (VALUES (1,1)) AS b(k,v) ON a.k=b.k AND a.k=b.v AND a.v>b.k",
    );
    let g = RelBatchPlan::build_parallel(&p, 4).unwrap();
    assert_eq!(
        g.stages
            .values()
            .filter(|s| matches!(s.op, RelStageOp::PartitionJoin { .. }))
            .count(),
        4
    );
    assert_eq!(g.stages[&g.final_id].sources.len(), 2);
    for stage in g.stages.values() {
        if let RelStageOp::HashExchange { hash } = &stage.op {
            assert_eq!(hash.keys.len(), 1);
        }
        if let RelStageOp::PartitionJoin { partition, .. } = &stage.op {
            let edges = g
                .dag
                .edges
                .iter()
                .filter(|e| e.consumer == stage.id)
                .collect::<Vec<_>>();
            assert_eq!(edges.len(), 2);
            assert!(edges.iter().all(|e| e.kind
                == BatchEdgeKind::HashMember {
                    partition: *partition
                }));
        }
    }
    assert_eq!(
        RelBatchPlan::build(&p).unwrap(),
        RelBatchPlan::build_parallel(&p, 1).unwrap()
    );
    assert!(RelBatchPlan::build_parallel(&p, 0).is_err());
    assert!(RelBatchPlan::build_parallel(&p, 33).is_err());
    for predicate in ["a.k=b.k OR a.v=b.v", "a.k>b.k", "a.k=CAST(b.k AS BIGINT)"] {
        let (p, _) = prepare(&format!(
            "SELECT a.k FROM (VALUES (1,1)) AS a(k,v) JOIN (VALUES (1,1)) AS b(k,v) ON {predicate}"
        ));
        let g = RelBatchPlan::build_parallel(&p, 4).unwrap();
        assert_eq!(g.stages.len(), 4);
        assert!(
            g.stages
                .values()
                .any(|s| matches!(s.op, RelStageOp::Join { .. }))
        );
    }
}
#[test]
fn partitioned_joins_match_local_results_and_preserve_one_source_cut_per_leaf() {
    let cases: serde_json::Value =
        serde_json::from_str(include_str!("../../../compatibility/join-cases.json")).unwrap();
    let multiset = |rows: &[Vec<Value>]| {
        let mut keys = rows
            .iter()
            .map(|r| serde_json::to_string(&r.iter().map(Value::key).collect::<Vec<_>>()).unwrap())
            .collect::<Vec<_>>();
        keys.sort();
        keys
    };
    for case in cases.as_array().unwrap() {
        let (p, mut c) = prepare(case["sql"].as_str().unwrap());
        let expected = LocalRuntime
            .execute(&p, &c, &Control, &mut NoopObserver)
            .unwrap();
        for parallelism in [2, 4, 32] {
            c.parallelism = parallelism;
            let tmp = Temp::new();
            let x = ExecutionContext {
                job_id: "job".into(),
                checkpoint_root: Some(tmp.0.to_string_lossy().into()),
                ..Default::default()
            };
            let (actual, _, seen) = execute_graph(&p, &c, &x);
            assert_eq!(
                multiset(&actual.rows),
                multiset(&expected.rows),
                "{} p{parallelism}",
                case["id"]
            );
            assert_eq!(actual.schema, expected.schema);
            assert_eq!(actual.metrics.input_rows, expected.metrics.input_rows);
            let snapshot =
                lume_engine::checkpoint::read(seen.checkpoint.as_ref().unwrap()).unwrap();
            assert_eq!(snapshot.version, 6);
            assert_eq!(snapshot.config.parallelism, parallelism);
            let cut = snapshot.relation_cut.unwrap();
            assert_eq!(cut.input_rows, expected.metrics.input_rows);
            assert_eq!(
                cut.inputs.len(),
                RelBatchPlan::build_parallel(&p, parallelism)
                    .unwrap()
                    .stages[&RelBatchPlan::build_parallel(&p, parallelism)
                    .unwrap()
                    .final_id]
                    .sources
                    .len()
            );
            std::fs::remove_dir_all(tmp.0.join("job/relations")).unwrap();
            let restore = ExecutionContext {
                restore_from: seen.checkpoint,
                ..x
            };
            let replay = run(
                &p,
                &c,
                &restore,
                "restore",
                &Action::RestoreFinal,
                &mut Seen::default(),
            )
            .unwrap();
            assert_eq!(multiset(&replay.rows), multiset(&expected.rows));
        }
    }
}
#[test]
fn gather_rejects_partition_results_with_disagreeing_source_provenance() {
    let (p, mut c) = prepare(
        "SELECT a.k FROM (VALUES (1),(2)) AS a(k) FULL JOIN (VALUES (1),(3)) AS b(k) ON a.k=b.k",
    );
    c.parallelism = 4;
    let tmp = Temp::new();
    let x = ExecutionContext {
        job_id: "job".into(),
        checkpoint_root: Some(tmp.0.to_string_lossy().into()),
        ..Default::default()
    };
    let (_, refs, _) = execute_graph(&p, &c, &x);
    let g = RelBatchPlan::build_parallel(&p, 4).unwrap();
    let shard = g
        .stages
        .values()
        .find(|s| matches!(s.op, RelStageOp::PartitionJoin { .. }))
        .unwrap()
        .id;
    let path = tmp
        .0
        .join(format!("job/relations/stage-{shard}-a-{shard}/sealed.json"));
    let mut envelope: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let mut payload: serde_json::Value =
        serde_json::from_str(envelope["payload"].as_str().unwrap()).unwrap();
    assert_eq!(payload["version"], 2);
    payload["cut"]["inputs"][0]["state"]["offset"] = 1.into();
    payload["cut"]["input_rows"] = 3.into();
    let bytes = serde_json::to_string(&payload).unwrap();
    envelope["sha256"] = lume_engine::checkpoint::hash_bytes(bytes.as_bytes()).into();
    envelope["payload"] = bytes.into();
    std::fs::write(&path, serde_json::to_vec(&envelope).unwrap()).unwrap();
    rel_stage::inspect(&p, &c, &x, "pin", &refs[&shard], &Control).unwrap();
    let gather = g
        .stages
        .values()
        .find(|s| matches!(s.op, RelStageOp::Gather))
        .unwrap()
        .id;
    let error = run(
        &p,
        &c,
        &x,
        "bad-gather",
        &Action::Execute {
            generation: "pin".into(),
            stage: gather,
            inputs: g
                .parents(gather)
                .unwrap()
                .iter()
                .map(|p| refs[p].clone())
                .collect(),
        },
        &mut Seen::default(),
    )
    .unwrap_err();
    assert!(error.message.contains("disagree"), "{error:?}");
}
#[test]
fn relational_dag_has_real_binary_ports_and_nested_kernel_boundaries() {
    let (p, _) = prepare(
        "SELECT a.k,b.k FROM (SELECT k FROM (VALUES (1),(2)) AS t(k) ORDER BY k LIMIT 1) AS a FULL JOIN (VALUES (1),(3)) AS b(k) ON a.k=b.k",
    );
    let g = RelBatchPlan::build(&p).unwrap();
    let joins = g
        .stages
        .values()
        .filter(|s| matches!(s.op, RelStageOp::Join { .. }))
        .collect::<Vec<_>>();
    assert_eq!(joins.len(), 1);
    let join = joins[0].id;
    assert_eq!(g.parents(join).unwrap().len(), 2);
    assert_eq!(g.dag.stages[usize::from(join)].inputs.len(), 2);
    assert_eq!(g.dag.ready(&Default::default()).unwrap().len(), 2);
    assert_eq!(g.stages[&g.final_id].sources.len(), 2);
    assert!(g.stages.values().any(|s| g.label(s.id) == "Kernel"));
}
#[test]
fn stage_handoffs_preserve_wide_values_cuts_and_terminal_replay_without_spools() {
    let tmp = Temp::new();
    let (p, c) = prepare(
        "SELECT a.k,b.k AS bk,CAST('12345678901234567890.12' AS DECIMAL(38,2)) AS d FROM (VALUES (1),(2)) AS a(k) FULL JOIN (VALUES (1),(3)) AS b(k) ON a.k=b.k ORDER BY a.k,b.k",
    );
    let x = ExecutionContext {
        job_id: "job".into(),
        checkpoint_root: Some(tmp.0.to_string_lossy().into()),
        ..Default::default()
    };
    let mut seen = Seen::default();
    run(&p, &c, &x, "pin", &Action::Prepare, &mut seen).unwrap();
    let g = RelBatchPlan::build(&p).unwrap();
    let mut refs: BTreeMap<StageId, ArtifactRef> = BTreeMap::new();
    let mut result = None;
    for id in g.dag.validate().unwrap() {
        let inputs = g
            .parents(id)
            .unwrap()
            .iter()
            .map(|p| refs[p].clone())
            .collect();
        let attempt = format!("a-{id}");
        let r = run(
            &p,
            &c,
            &x,
            &attempt,
            &Action::Execute {
                generation: "pin".into(),
                stage: id,
                inputs,
            },
            &mut seen,
        )
        .unwrap();
        if id == g.final_id {
            result = Some(r);
        } else {
            assert_eq!(seen.changes, 0);
            let reference = ArtifactRef { stage: id, attempt };
            let a = rel_stage::inspect(&p, &c, &x, "pin", &reference, &Control).unwrap();
            assert!(a.rows() > 0);
            refs.insert(id, reference);
        }
    }
    let expected = LocalRuntime
        .execute(&p, &c, &Control, &mut NoopObserver)
        .unwrap();
    assert_eq!(result.unwrap().rows, expected.rows);
    assert_eq!(seen.changes, 3);
    let saved = lume_engine::checkpoint::read(seen.checkpoint.as_ref().unwrap()).unwrap();
    assert_eq!(saved.version, 6);
    assert_eq!(saved.relation_cut.as_ref().unwrap().input_rows, 4);
    std::fs::remove_dir_all(tmp.0.join("job/relations")).unwrap();
    let restore = ExecutionContext {
        restore_from: seen.checkpoint,
        ..x
    };
    let mut replay = Seen::default();
    assert_eq!(
        run(
            &p,
            &c,
            &restore,
            "restore",
            &Action::RestoreFinal,
            &mut replay
        )
        .unwrap()
        .rows,
        expected.rows
    );
    assert_eq!(replay.changes, 0);
}
#[test]
fn pinned_file_list_ignores_new_files_and_sealed_corruption_is_detected() {
    let tmp = Temp::new();
    let data = tmp.0.join("input");
    std::fs::create_dir(&data).unwrap();
    std::fs::write(data.join("a.jsonl"), "{\"k\":1}\n{\"k\":2}\n").unwrap();
    let (p, c) = prepare(&format!(
        "CREATE TABLE t(k INT) WITH ('connector'='filesystem','path'='{}','format'='json');SELECT COUNT(*) FROM t CROSS JOIN (VALUES (1)) AS b(k)",
        data.display()
    ));
    let x = ExecutionContext {
        job_id: "job".into(),
        checkpoint_root: Some(tmp.0.to_string_lossy().into()),
        ..Default::default()
    };
    let mut seen = Seen::default();
    run(&p, &c, &x, "pin", &Action::Prepare, &mut seen).unwrap();
    std::fs::write(data.join("late.jsonl"), "{\"k\":99}\n").unwrap();
    let g = RelBatchPlan::build(&p).unwrap();
    let first = g.dag.ready(&Default::default()).unwrap()[0].id;
    run(
        &p,
        &c,
        &x,
        "source",
        &Action::Execute {
            generation: "pin".into(),
            stage: first,
            inputs: vec![],
        },
        &mut seen,
    )
    .unwrap();
    let reference = ArtifactRef {
        stage: first,
        attempt: "source".into(),
    };
    assert_eq!(
        rel_stage::inspect(&p, &c, &x, "pin", &reference, &Control)
            .unwrap()
            .rows(),
        2
    );
    let path = tmp.0.join(format!(
        "job/relations/stage-{first}-source/data-output.lshuf"
    ));
    std::fs::write(path, b"corrupt").unwrap();
    assert!(rel_stage::inspect(&p, &c, &x, "pin", &reference, &Control).is_err());
    assert_eq!(seen.changes, 0);
}

#[test]
fn union_stages_match_all_local_cases_with_hash_and_broadcast_branch_layouts() {
    let cases: serde_json::Value =
        serde_json::from_str(include_str!("../../../compatibility/union-cases.json")).unwrap();
    for case in cases.as_array().unwrap() {
        let (p, mut c) = prepare(case["sql"].as_str().unwrap());
        let expected = LocalRuntime
            .execute(&p, &c, &Control, &mut NoopObserver)
            .unwrap();
        for (parallelism, layout) in [
            (1, RelBatchLayout::Hash),
            (4, RelBatchLayout::Hash),
            (4, RelBatchLayout::Broadcast),
        ] {
            c.parallelism = parallelism;
            let tmp = Temp::new();
            let x = ExecutionContext {
                job_id: "union".into(),
                checkpoint_root: Some(tmp.0.to_string_lossy().into()),
                ..Default::default()
            };
            let (actual, _, seen) = execute_graph_layout(&p, &c, &x, layout);
            let keys = |rows: &[Vec<Value>]| {
                let mut v = rows
                    .iter()
                    .map(|r| r.iter().map(Value::key).collect::<Vec<_>>())
                    .collect::<Vec<_>>();
                v.sort();
                v
            };
            assert_eq!(
                keys(&actual.rows),
                keys(&expected.rows),
                "{} p={parallelism} {layout:?}",
                case["id"]
            );
            assert_eq!(actual.metrics.input_rows, expected.metrics.input_rows);
            let snapshot = lume_engine::checkpoint::read(&seen.checkpoint.unwrap()).unwrap();
            assert_eq!(snapshot.version, 7);
            assert_eq!(snapshot.relation_cut.unwrap().version, 2);
        }
    }
}

#[test]
fn union_profile4_fingerprint_separates_hash_and_broadcast_layouts() {
    let (p, c) = prepare("SELECT 1 UNION ALL SELECT 2");
    let tmp = Temp::new();
    let x = ExecutionContext {
        job_id: "union".into(),
        checkpoint_root: Some(tmp.0.to_string_lossy().into()),
        ..Default::default()
    };
    run_layout(
        &p,
        &c,
        &x,
        "pin",
        &Action::Prepare,
        &mut Seen::default(),
        RelBatchLayout::Hash,
    )
    .unwrap();
    assert!(rel_stage::initial_layout(&p, &c, &x, "pin", RelBatchLayout::Hash).is_ok());
    assert!(rel_stage::initial_layout(&p, &c, &x, "pin", RelBatchLayout::Broadcast).is_err());
}

#[test]
fn relational_window_stages_keep_raw_ports_and_replay_final_without_inputs() {
    let cases: serde_json::Value = serde_json::from_str(include_str!(
        "../../../compatibility/relational-time-cases.json"
    ))
    .unwrap();
    for case in cases.as_array().unwrap() {
        for (parallelism, layout) in [
            (1, RelBatchLayout::Hash),
            (4, RelBatchLayout::Hash),
            (4, RelBatchLayout::Broadcast),
        ] {
            let tmp = Temp::new();
            let data = tmp.0.join("events.json");
            std::fs::write(&data, "{\"n\":1,\"raw_ts\":\"2025-01-01 00:00:01.000\"}\n{\"n\":2,\"raw_ts\":\"2025-01-01 00:00:05.000\"}\n{\"n\":3,\"raw_ts\":\"2025-01-01 00:00:11.000\"}\n").unwrap();
            let setup = case["setup"]
                .as_array()
                .unwrap()
                .iter()
                .map(|s| {
                    s.as_str()
                        .unwrap()
                        .replace("__EVENTS__", data.to_str().unwrap())
                })
                .collect::<Vec<_>>()
                .join(";");
            let (p, mut c) = prepare(&format!("{setup};{}", case["sql"].as_str().unwrap()));
            let expected = LocalRuntime
                .execute(&p, &c, &Control, &mut NoopObserver)
                .unwrap();
            c.parallelism = parallelism;
            let graph = RelBatchPlan::build_layout(&p, parallelism, layout).unwrap();
            let parent = graph.parents(graph.final_id).unwrap()[0];
            assert_eq!(
                graph.dag.stages[usize::from(parent)].output,
                p.source.schema()
            );
            let x = ExecutionContext {
                job_id: "windows".into(),
                checkpoint_root: Some(tmp.0.to_string_lossy().into()),
                ..Default::default()
            };
            let (actual, _, seen) = execute_graph_layout(&p, &c, &x, layout);
            let multiset = |rows: &[Vec<Value>]| {
                let mut v = rows
                    .iter()
                    .map(|r| r.iter().map(Value::key).collect::<Vec<_>>())
                    .collect::<Vec<_>>();
                v.sort();
                v
            };
            assert_eq!(
                multiset(&actual.rows),
                multiset(&expected.rows),
                "{} {layout:?} p{parallelism}",
                case["id"]
            );
            assert_eq!(actual.schema, expected.schema);
            assert_eq!(actual.metrics.input_rows, expected.metrics.input_rows);
            let cp = lume_engine::checkpoint::read(seen.checkpoint.as_ref().unwrap()).unwrap();
            assert_eq!(cp.version, 11);
            assert_eq!(cp.config.parallelism, parallelism);
            std::fs::remove_file(data).unwrap();
            std::fs::remove_dir_all(tmp.0.join("windows/relations")).unwrap();
            let restored = ExecutionContext {
                restore_from: seen.checkpoint,
                ..x
            };
            let replay = run_layout(
                &p,
                &c,
                &restored,
                "replay",
                &Action::RestoreFinal,
                &mut Seen::default(),
                layout,
            )
            .unwrap();
            assert_eq!(multiset(&replay.rows), multiset(&expected.rows));
        }
    }
}

#[test]
fn relational_window_graph_rejects_invalid_virtual_fields_and_time_indexes() {
    let (p, c) = prepare(
        "WITH c AS (SELECT TIMESTAMP '2025-01-01 00:00:01' AS ts) SELECT window_end,COUNT(*) FROM TABLE(TUMBLE(TABLE c,DESCRIPTOR(ts),INTERVAL '10' SECOND)) GROUP BY window_start,window_end",
    );
    assert!(RelBatchPlan::build(&p).is_ok());
    for change in 0..5 {
        let mut bad = p.clone();
        match change {
            0 => {
                bad.input_schema.pop();
            }
            1 => bad.input_schema.last_mut().unwrap().nullable = true,
            2 => bad.input_schema.last_mut().unwrap().name = "fake".into(),
            3 => bad.window.as_mut().unwrap().time_index = bad.source.schema().len(),
            _ => bad.mode = ExecutionMode::Streaming,
        }
        assert!(rel_stage::validate(&bad, &c).is_err(), "mutation {change}");
    }
}

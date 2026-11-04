use lume_application::*;
use lume_core::*;
use lume_engine::{
    LocalRuntime, plan_wire,
    rel_stage::{self, Action, ArtifactRef},
};
use lume_sql::FlinkSqlFrontend;
use std::{collections::BTreeMap, path::PathBuf};
struct Control;
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
}
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "lume-shared-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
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
fn prepare(sql: &str) -> (PhysicalPlan, SessionConfig) {
    let mut s = Session::default();
    s.config.mode = ExecutionMode::Batch;
    for st in FlinkSqlFrontend.parse(sql).unwrap() {
        if let Prepared::Plan(p) = s.prepare(st).unwrap() {
            return (p, s.config);
        }
    }
    panic!("query")
}
#[derive(Default)]
struct Seen {
    point: Option<String>,
    changes: usize,
}
impl ExecutionObserver for Seen {
    fn metrics(&mut self, _: &Metrics) {}
    fn checkpoint(&mut self, c: &CheckpointInfo) {
        self.point = Some(c.location.clone());
    }
    fn changes(&mut self, c: &[Change]) {
        self.changes += c.len();
    }
}
fn execute(p: &PhysicalPlan, c: &SessionConfig) -> ExecutionResult {
    LocalRuntime
        .execute(p, c, &Control, &mut NoopObserver)
        .unwrap()
}
#[test]
fn shared_producer_runs_once_with_disjoint_demands_and_zero_column_cardinality() {
    let (p, c) = prepare(
        "WITH c(n,m,bad) AS (SELECT k,k+10,CAST('invalid' AS INT) FROM (VALUES (1),(2)) s(k)) SELECT a.n,b.m FROM c a CROSS JOIN c b ORDER BY 1,2",
    );
    assert!(p.contains_shared());
    let r = execute(&p, &c);
    assert_eq!(
        r.rows,
        vec![
            vec![Value::Int(1), Value::Int(11)],
            vec![Value::Int(1), Value::Int(12)],
            vec![Value::Int(2), Value::Int(11)],
            vec![Value::Int(2), Value::Int(12)]
        ]
    );
    assert_eq!(r.metrics.input_rows, 2);
    let g = RelBatchPlan::build(&p).unwrap();
    assert_eq!(g.shared.len(), 1);
    assert_eq!(g.dag.stages[g.shared[&0] as usize].output.len(), 2);
    for (sql, result, raw) in [
        (
            "WITH c(n) AS (VALUES (1),(1),(2)) SELECT COUNT(*) FROM c a CROSS JOIN c b",
            9,
            3,
        ),
        (
            "WITH c(n) AS (VALUES (1),(1),(CAST(NULL AS INT))) SELECT COUNT(*) FROM c a FULL JOIN c b ON FALSE",
            6,
            3,
        ),
        (
            "WITH c(n) AS (SELECT DISTINCT k FROM (VALUES (1),(1),(2)) s(k)) SELECT COUNT(*) FROM c a CROSS JOIN c b",
            4,
            3,
        ),
        (
            "WITH c(n) AS (SELECT SUM(k) FROM (VALUES (1),(2)) s(k)) SELECT COUNT(*) FROM c a CROSS JOIN c b",
            1,
            2,
        ),
    ] {
        let (p, c) = prepare(sql);
        let r = execute(&p, &c);
        assert_eq!(r.rows, vec![vec![Value::Int(result)]], "{sql}");
        assert_eq!(r.metrics.input_rows, raw, "{sql}");
    }
}
#[test]
fn single_use_shadowing_and_nested_shared_dependencies_keep_binding_identity() {
    let (p, c) = prepare("WITH c(n) AS (VALUES (1),(2)) SELECT n FROM c");
    assert!(!p.contains_shared());
    assert_eq!(execute(&p, &c).metrics.input_rows, 2);
    let (p, c) = prepare(
        "WITH c(n) AS (VALUES (1),(2)),d(n) AS (SELECT n+1 FROM c) SELECT n FROM d UNION ALL SELECT n FROM d UNION ALL SELECT n FROM c ORDER BY 1",
    );
    let g = RelBatchPlan::build(&p).unwrap();
    assert_eq!(g.shared.len(), 2);
    assert_eq!(
        g.dag
            .stages
            .iter()
            .filter(|s| s.kind == BatchStageKind::Source)
            .count(),
        1
    );
    let r = execute(&p, &c);
    assert_eq!(r.metrics.input_rows, 2);
    assert_eq!(
        r.rows,
        vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(2)],
            vec![Value::Int(2)],
            vec![Value::Int(3)],
            vec![Value::Int(3)]
        ]
    );
}
#[test]
fn shared_wire_registry_preserves_wide_literals_and_rejects_cycles_missing_or_unused_defs() {
    let (p, _) = prepare(
        "WITH c(d) AS (SELECT CAST(12345678901234567890.12 AS DECIMAL(38,2))) SELECT d FROM c UNION ALL SELECT d FROM c",
    );
    let wire = plan_wire::Plan::encode(&p).unwrap();
    let plan_wire::Plan::V4(v) = &wire else {
        panic!("v4")
    };
    assert_eq!(v.bindings.len(), 1);
    let bytes = serde_json::to_vec(&wire).unwrap();
    let decoded: plan_wire::Plan = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(decoded.decode().unwrap(), p);
    let text = String::from_utf8(bytes.clone()).unwrap();
    let prefix = &text[..text.find("\"bindings\":").unwrap()];
    let id = v.bindings.keys().next().unwrap();
    let body = serde_json::to_string(v.bindings.values().next().unwrap()).unwrap();
    let mut duplicate = prefix.to_owned();
    duplicate.push_str("\"bindings\":{");
    duplicate.push_str(&format!("\"{id}\":{body},\"{id}\":{body}"));
    duplicate.push_str("}}");
    assert!(serde_json::from_str::<plan_wire::Plan>(&duplicate).is_err());
    let mut unused = v.as_ref().clone();
    unused
        .bindings
        .insert(99, unused.bindings.values().next().unwrap().clone());
    assert!(plan_wire::Plan::V4(Box::new(unused)).decode().is_err());
    let mut missing = v.as_ref().clone();
    missing.bindings.clear();
    assert!(plan_wire::Plan::V4(Box::new(missing)).decode().is_err());
    let mut cyclic = v.as_ref().clone();
    let id = *cyclic.bindings.keys().next().unwrap();
    let body = cyclic.bindings.get_mut(&id).unwrap();
    body.kind = plan_wire::v4::Kind::Shared { binding: id };
    assert!(plan_wire::Plan::V4(Box::new(cyclic)).decode().is_err());
    let text =
        String::from_utf8(bytes)
            .unwrap()
            .replacen("\"wire_version\":4", "\"wire_version\":3", 1);
    assert!(serde_json::from_str::<plan_wire::Plan>(&text).is_err());
    let SourcePlan::Relational(input) = &p.source else {
        panic!("input")
    };
    assert!(plan_wire::v3::Input::encode(input).is_err());
}
#[test]
fn shared_stage_fanout_keeps_one_frozen_source_in_both_layouts_and_cpf8_replays() {
    let cases: serde_json::Value =
        serde_json::from_str(include_str!("../../../compatibility/shared-cte-cases.json")).unwrap();
    for case in cases.as_array().unwrap() {
        let (p, mut c) = prepare(case["sql"].as_str().unwrap());
        let expected = execute(&p, &c);
        if !p.contains_shared() {
            continue;
        }
        for layout in [RelBatchLayout::Hash, RelBatchLayout::Broadcast] {
            c.parallelism = 4;
            let tmp = Temp::new();
            let x = ExecutionContext {
                job_id: "shared".into(),
                checkpoint_root: Some(tmp.0.to_string_lossy().into()),
                ..Default::default()
            };
            let g = RelBatchPlan::build_layout(&p, 4, layout).unwrap();
            let mut seen = Seen::default();
            let mut refs: BTreeMap<StageId, ArtifactRef> = BTreeMap::new();
            let run = |a: &str, action: &Action, o: &mut Seen| {
                rel_stage::Task {
                    plan: &p,
                    config: &c,
                    context: &x,
                    attempt: a,
                    control: &Control,
                    observer: o,
                    kernel: &LocalRuntime,
                }
                .execute_layout(action, layout)
            };
            run("pin", &Action::Prepare, &mut seen).unwrap();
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
                    let ar = ArtifactRef { stage: id, attempt };
                    rel_stage::inspect_layout(&p, &c, &x, "pin", &ar, &Control, layout).unwrap();

                    refs.insert(id, ar);
                }
            }
            let r = result.unwrap();
            let key = |rows: &[Vec<Value>]| {
                let mut k = rows
                    .iter()
                    .map(|r| r.iter().map(Value::key).collect::<Vec<_>>())
                    .collect::<Vec<_>>();
                k.sort();
                k
            };
            assert_eq!(
                key(&r.rows),
                key(&expected.rows),
                "{} {layout:?}",
                case["id"]
            );
            assert_eq!(r.metrics.input_rows, expected.metrics.input_rows);
            let location = seen.point.unwrap();
            let saved = lume_engine::checkpoint::read(&location).unwrap();
            assert_eq!(saved.version, 8);
            assert_eq!(saved.relation_cut.unwrap().version, 3);
            std::fs::remove_dir_all(tmp.0.join("shared/relations")).unwrap();
            let restore = ExecutionContext {
                restore_from: Some(location),
                ..x
            };
            let replay = rel_stage::Task {
                plan: &p,
                config: &c,
                context: &restore,
                attempt: "restore",
                control: &Control,
                observer: &mut NoopObserver,
                kernel: &LocalRuntime,
            }
            .execute_layout(&Action::RestoreFinal, layout)
            .unwrap();
            assert_eq!(key(&replay.rows), key(&expected.rows));
        }
    }
}

#[test]
fn sum_int_sql_lowering_wraps_preserves_nulls_and_keeps_legacy_wide_kernels_readable() {
    for (sql, expected) in [
        (
            "SELECT SUM(k) AS n FROM (VALUES (2147483647),(1)) s(k)",
            Value::Int(-2_147_483_648),
        ),
        (
            "SELECT SUM(k) AS n FROM (VALUES (CAST(-2147483648 AS INT)),(CAST(-1 AS INT))) s(k)",
            Value::Int(2_147_483_647),
        ),
        (
            "SELECT SUM(DISTINCT k) AS n FROM (VALUES (2147483647),(1),(1)) s(k)",
            Value::Int(-2_147_483_648),
        ),
        (
            "SELECT SUM(k) AS n FROM (VALUES (1)) s(k) WHERE FALSE",
            Value::Null,
        ),
    ] {
        let (p, c) = prepare(sql);
        assert_eq!(p.output_schema[0].data_type, LogicalType::Int32);
        assert_eq!(execute(&p, &c).rows, vec![vec![expected]]);
    }
    let (mut old, c) =
        prepare("SELECT SUM(CAST(k AS BIGINT)) AS n FROM (VALUES (2147483647),(2147483647)) s(k)");
    let Expr::Call { args, .. } = &mut old.projection[0].expr else {
        panic!("legacy SUM")
    };
    args[0] = Expr::InputRef(0);
    assert_eq!(
        lume_application::infer(&old.projection[0].expr, &old.input_schema).unwrap(),
        LogicalType::Int64
    );
    let wire = plan_wire::Plan::encode(&old).unwrap();
    let old = wire.decode().unwrap();
    assert_eq!(
        execute(&old, &c).rows,
        vec![vec![Value::Int(4_294_967_294)]]
    );
}

#[test]
fn repeated_parent_ports_are_real_dag_edges_and_conflicting_producers_are_rejected() {
    let (mut p, mut c) =
        prepare("WITH c(n) AS (VALUES (1),(2)) SELECT n FROM c UNION ALL SELECT n FROM c");
    fn first(n: &RelInput) -> RelInput {
        match &n.kind {
            RelInputKind::Shared { .. } => n.clone(),
            RelInputKind::Kernel { plan, .. } => {
                let SourcePlan::Relational(n) = &plan.source else {
                    panic!("shared")
                };
                first(n)
            }
            RelInputKind::UnionAll { left, .. } | RelInputKind::Join { left, .. } => first(left),
        }
    }
    let SourcePlan::Relational(n) = &p.source else {
        panic!("input")
    };
    let shared = first(n);
    let input = RelInput::union_all(shared.clone(), shared.clone()).unwrap();
    p.input_schema = input.schema.clone();
    p.source = SourcePlan::Relational(Box::new(input));
    let g = RelBatchPlan::build(&p).unwrap();
    assert_eq!(g.parents(1).unwrap(), vec![0, 0]);
    assert_eq!(
        g.dag
            .ready(&[0].into_iter().collect())
            .unwrap()
            .iter()
            .map(|s| s.id)
            .collect::<Vec<_>>(),
        vec![1]
    );
    assert_eq!(execute(&p, &c).metrics.input_rows, 2);
    let (tmp_plan, _) = prepare("SELECT 3 AS n");
    let wrong = RelInput::shared(0, RelInput::kernel(tmp_plan, None).unwrap()).unwrap();
    assert!(RelInput::union_all(shared, wrong).is_err());
    for layout in [RelBatchLayout::Hash, RelBatchLayout::Broadcast] {
        c.parallelism = 4;
        let tmp = Temp::new();
        let x = ExecutionContext {
            job_id: "ports".into(),
            checkpoint_root: Some(tmp.0.to_string_lossy().into()),
            ..Default::default()
        };
        let mut refs: BTreeMap<StageId, ArtifactRef> = BTreeMap::new();
        let mut seen = Seen::default();
        let run = |name: &str, a: &Action, o: &mut Seen| {
            rel_stage::Task {
                plan: &p,
                config: &c,
                context: &x,
                attempt: name,
                control: &Control,
                observer: o,
                kernel: &LocalRuntime,
            }
            .execute_layout(a, layout)
        };
        run("pin", &Action::Prepare, &mut seen).unwrap();
        for id in g.dag.validate().unwrap() {
            let name = format!("a-{id}");
            let inputs = g
                .parents(id)
                .unwrap()
                .iter()
                .map(|p| refs[p].clone())
                .collect();
            let r = run(
                &name,
                &Action::Execute {
                    generation: "pin".into(),
                    stage: id,
                    inputs,
                },
                &mut seen,
            )
            .unwrap();
            if id == g.final_id {
                assert_eq!(r.rows.len(), 4);
                assert_eq!(r.metrics.input_rows, 2);
            } else {
                refs.insert(
                    id,
                    ArtifactRef {
                        stage: id,
                        attempt: name,
                    },
                );
            }
        }
        let location = seen.point.unwrap();
        let mut e: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&location).unwrap()).unwrap();
        let payload = e["payload"]
            .as_str()
            .unwrap()
            .replacen("\"version\":8", "\"version\":7", 1);
        e["sha256"] = lume_engine::checkpoint::hash_bytes(payload.as_bytes()).into();
        e["payload"] = payload.into();
        std::fs::write(&location, serde_json::to_vec(&e).unwrap()).unwrap();
        assert!(lume_engine::checkpoint::read(&location).is_err());
    }
}

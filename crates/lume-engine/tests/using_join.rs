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
            "lume-using-{}-{}",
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
fn try_prepare(sql: &str) -> lume_core::Result<(PhysicalPlan, SessionConfig)> {
    let mut s = Session::default();
    s.config.mode = ExecutionMode::Batch;
    for st in FlinkSqlFrontend.parse(sql)? {
        if let Prepared::Plan(p) = s.prepare(st)? {
            return Ok((p, s.config));
        }
    }
    Err(Error::validation("no query"))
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
fn prepare(sql: &str) -> (PhysicalPlan, SessionConfig) {
    try_prepare(sql).unwrap()
}
#[test]
fn outer_coalesced_key_and_qualified_originals_keep_distinct_types_and_nulls() {
    let (p, c) = prepare(
        "SELECT k,a.k AS ak,b.k AS bk FROM (VALUES (1),(2),(CAST(NULL AS INT))) a(k) FULL JOIN (VALUES (CAST(1 AS BIGINT)),(CAST(3 AS BIGINT)),(CAST(NULL AS BIGINT))) b(k) USING(k) ORDER BY 1,2,3",
    );
    assert_eq!(
        p.output_schema
            .iter()
            .map(|f| f.data_type.clone())
            .collect::<Vec<_>>(),
        vec![LogicalType::Int64, LogicalType::Int32, LogicalType::Int64]
    );
    assert!(p.output_schema.iter().all(|f| f.nullable));
    let r = execute(&p, &c);
    assert_eq!(
        r.rows,
        vec![
            vec![Value::Null, Value::Null, Value::Null],
            vec![Value::Null, Value::Null, Value::Null],
            vec![Value::Int(1), Value::Int(1), Value::Int(1)],
            vec![Value::Int(2), Value::Int(2), Value::Null],
            vec![Value::Int(3), Value::Null, Value::Int(3)]
        ]
    );
    assert_eq!(r.metrics.input_rows, 6);
    let wire = plan_wire::Plan::encode(&p).unwrap();
    assert!(matches!(wire, plan_wire::Plan::V2(_)));
    let restored: plan_wire::Plan =
        serde_json::from_slice(&serde_json::to_vec(&wire).unwrap()).unwrap();
    assert_eq!(restored.decode().unwrap(), p);
}
#[test]
fn natural_order_duplicate_using_and_qualified_stars_follow_fixed_flink() {
    for using in ["USING(k,k,x)", "USING(k,x)"] {
        let (p, c) = prepare(&format!(
            "SELECT * FROM (VALUES (10,1,100)) a(v,k,x) JOIN (VALUES (100,1,20)) b(x,k,w) {using}"
        ));
        assert_eq!(
            p.output_schema
                .iter()
                .map(|f| f.name.as_str())
                .collect::<Vec<_>>(),
            vec!["k", "x", "v", "w"]
        );
        assert_eq!(
            execute(&p, &c).rows,
            vec![vec![
                Value::Int(1),
                Value::Int(100),
                Value::Int(10),
                Value::Int(20)
            ]]
        );
    }
    let (p, c) = prepare(
        "SELECT a.*,b.* FROM (VALUES (1)) a(k) FULL JOIN (VALUES (2)) b(k) USING(k) ORDER BY 1,2",
    );
    assert_eq!(
        p.output_schema
            .iter()
            .map(|f| f.name.as_str())
            .collect::<Vec<_>>(),
        vec!["k", "k0"]
    );
    assert_eq!(
        execute(&p, &c).rows,
        vec![
            vec![Value::Null, Value::Int(2)],
            vec![Value::Int(1), Value::Null]
        ]
    );
    let (p, c) = prepare(
        "SELECT * FROM (VALUES (1),(2)) a(x) NATURAL JOIN (VALUES (3),(4)) b(y) ORDER BY 1,2",
    );
    assert_eq!(execute(&p, &c).rows.len(), 4);
}
#[test]
fn clause_namespaces_and_nested_expansion_keep_flink_two_point_zero_behavior() {
    let cases: serde_json::Value =
        serde_json::from_str(include_str!("../../../compatibility/using-join-cases.json")).unwrap();
    for case in cases.as_array().unwrap() {
        let result = try_prepare(case["sql"].as_str().unwrap());
        assert_eq!(
            result.is_ok(),
            case["accepted"].as_bool().unwrap(),
            "{}: {:?}",
            case["id"],
            result.err()
        );
    }
    let base = "FROM (VALUES (1),(2)) a(k) FULL JOIN (VALUES (1),(3)) b(k) USING(k) FULL JOIN (VALUES (3),(4)) c(k) USING(k)";
    let (p, c) = prepare(&format!("SELECT * {base} ORDER BY 1"));
    assert_eq!(
        execute(&p, &c).rows,
        vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(3)],
            vec![Value::Int(3)],
            vec![Value::Int(4)]
        ]
    );
    let (p, c) = prepare(&format!("SELECT k {base} ORDER BY 1"));
    assert_eq!(
        execute(&p, &c).rows,
        vec![
            vec![Value::Null],
            vec![Value::Null],
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(3)]
        ]
    );
}
#[test]
fn shared_using_prunes_unused_cast_and_counts_the_one_physical_source() {
    let (p, c) = prepare(
        "WITH c(k,bad) AS (SELECT k,CAST('invalid' AS INT) FROM (VALUES (1),(2)) t(k)) SELECT k FROM c a JOIN c b USING(k) ORDER BY 1",
    );
    let r = execute(&p, &c);
    assert!(p.contains_shared());
    assert_eq!(r.rows, vec![vec![Value::Int(1)], vec![Value::Int(2)]]);
    assert_eq!(r.metrics.input_rows, 2);
    let (p, _) = prepare(
        "SELECT k FROM (VALUES (1),(CAST(NULL AS INT))) a(k) JOIN (VALUES (1)) b(k) USING(k)",
    );
    assert!(!p.output_schema[0].nullable);
}
#[test]
fn using_stages_preserve_ports_multiplicity_and_recover_without_private_tables() {
    let cases: serde_json::Value =
        serde_json::from_str(include_str!("../../../compatibility/using-join-cases.json")).unwrap();
    for case in cases.as_array().unwrap() {
        if case["accepted"] == false {
            continue;
        }
        let (p, mut c) = prepare(case["sql"].as_str().unwrap());
        let expected = execute(&p, &c);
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
            assert_eq!(
                saved.version,
                if p.contains_shared() {
                    8
                } else if p.contains_union() {
                    7
                } else {
                    6
                }
            );
            assert_eq!(
                saved.relation_cut.unwrap().version,
                if p.contains_shared() {
                    3
                } else if p.contains_union() {
                    2
                } else {
                    1
                }
            );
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

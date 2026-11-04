use lume_application::*;
use lume_core::*;
use lume_engine::{LocalRuntime, plan_wire};
use lume_sql::FlinkSqlFrontend;
struct Control;
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
}
fn prepare(sql: &str, mode: ExecutionMode) -> Result<(PhysicalPlan, Session)> {
    let mut s = Session::default();
    s.config.mode = mode;
    for st in FlinkSqlFrontend.parse(sql)? {
        if let Prepared::Plan(p) = s.prepare(st)? {
            return Ok((p, s));
        }
    }
    panic!("missing query")
}
fn execute(sql: &str) -> ExecutionResult {
    let (p, s) = prepare(sql, ExecutionMode::Batch).unwrap();
    LocalRuntime
        .execute(&p, &s.config, &Control, &mut NoopObserver)
        .unwrap()
}
#[test]
fn cte_fixed_reference_cases_validate_and_resolve_without_wire_extensions() {
    let cases: serde_json::Value =
        serde_json::from_str(include_str!("../../../compatibility/cte-cases.json")).unwrap();
    for c in cases.as_array().unwrap() {
        let sql = c["setup"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .chain(std::iter::once(c["sql"].as_str().unwrap()))
            .collect::<Vec<_>>()
            .join(";");
        let actual = prepare(&sql, ExecutionMode::Batch);
        assert_eq!(
            actual.is_ok(),
            c["accepted"].as_bool().unwrap(),
            "{}: {:?}",
            c["id"],
            actual.as_ref().err()
        );
        if let Ok((plan, _)) = actual {
            let wire = plan_wire::Plan::encode(&plan).unwrap();
            let decoded: plan_wire::Plan =
                serde_json::from_slice(&serde_json::to_vec(&wire).unwrap()).unwrap();
            assert_eq!(decoded.decode().unwrap(), plan, "{}", c["id"]);
        }
    }
}
#[test]
fn cte_lexical_capture_and_same_name_predecessors_keep_their_original_bindings() {
    assert_eq!(execute("WITH a(n) AS (VALUES (1)), b AS (SELECT n FROM a) SELECT n FROM (WITH a(n) AS (VALUES (2)) SELECT n FROM b) x").rows,vec![vec![Value::Int(1)]]);
    assert_eq!(
        execute("WITH c(n) AS (VALUES (1)), c(n) AS (SELECT n+1 FROM c) SELECT n FROM c").rows,
        vec![vec![Value::Int(2)]]
    );
    assert_eq!(execute("WITH c(n) AS (VALUES (1),(1),(2)), d AS (SELECT DISTINCT n FROM c) SELECT COUNT(*) FROM d").rows,vec![vec![Value::Int(2)]]);
    assert_eq!(execute("WITH c(n) AS (VALUES (1),(1),(2)) SELECT a.n,b.n FROM c a JOIN c b ON a.n=b.n ORDER BY a.n").rows,vec![vec![Value::Int(1),Value::Int(1)];4].into_iter().chain([vec![Value::Int(2),Value::Int(2)]]).collect::<Vec<_>>());
}
#[test]
fn cte_does_not_mutate_catalog_or_leak_into_following_statements() {
    let mut s = Session::default();
    s.config.mode = ExecutionMode::Batch;
    for st in FlinkSqlFrontend
        .parse("WITH c(n) AS (VALUES (1)) SELECT n FROM c")
        .unwrap()
    {
        s.prepare(st).unwrap();
    }
    assert!(s.catalog.tables().is_empty());
    let st = FlinkSqlFrontend.parse("SELECT * FROM c").unwrap().remove(0);
    assert!(s.prepare(st).is_err());
    let st = FlinkSqlFrontend
        .parse("WITH c AS (SELECT unknown_column FROM missing_table) SELECT 1")
        .unwrap()
        .remove(0);
    assert!(s.prepare(st).is_err());
    assert!(s.catalog.tables().is_empty());
    let create = FlinkSqlFrontend
        .parse("CREATE TABLE c(n INT) WITH ('connector'='datagen','number-of-rows'='1')")
        .unwrap()
        .remove(0);
    s.prepare(create).unwrap();
    let original = s.catalog.table("c").unwrap().clone();
    let query = FlinkSqlFrontend
        .parse("WITH c(n) AS (VALUES (99)) SELECT n FROM c")
        .unwrap()
        .remove(0);
    s.prepare(query).unwrap();
    assert_eq!(s.catalog.table("c"), Some(&original));
}
#[test]
fn cte_expansion_depth_and_exponential_references_fail_without_execution() {
    let (p, s) = prepare(
        "SET 'parallelism.default'='4';WITH unused(n) AS (VALUES (7)) SELECT 1 AS n",
        ExecutionMode::Batch,
    )
    .unwrap();
    assert!(matches!(p.source, SourcePlan::Relational(_)));
    let graph = RelBatchPlan::build_parallel(&p, s.config.parallelism).unwrap();
    assert_eq!(graph.dag.stages.len(), 2);

    let mut sql = "WITH c0(n) AS (VALUES (1))".to_owned();
    for i in 1..16 {
        sql.push_str(&format!(
            ", c{i} AS (SELECT * FROM c{} UNION ALL SELECT * FROM c{})",
            i - 1,
            i - 1
        ));
    }
    sql.push_str(" SELECT COUNT(*) FROM c15");
    assert_eq!(
        prepare(&sql, ExecutionMode::Batch).err().unwrap().code,
        ErrorCode::ResourceExhausted
    );
    assert!(
        prepare(
            "WITH c AS (VALUES (1)) SELECT * FROM c",
            ExecutionMode::Streaming
        )
        .is_ok()
    );
    assert_eq!(prepare("CREATE TABLE u(n BIGINT) WITH ('connector'='datagen');WITH c AS (VALUES (1)) SELECT n FROM u",ExecutionMode::Auto).err().unwrap().code,ErrorCode::UnsupportedFeature);
}

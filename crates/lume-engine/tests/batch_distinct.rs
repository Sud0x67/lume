use lume_application::*;
use lume_core::*;
use lume_engine::{LocalRuntime, checkpoint};
use lume_sql::FlinkSqlFrontend;
struct Control;
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
}
fn plan(sql: &str) -> (PhysicalPlan, SessionConfig) {
    let mut session = Session::default();
    for s in FlinkSqlFrontend.parse(sql).unwrap() {
        if let Prepared::Plan(p) = session.prepare(s).unwrap() {
            return (p, session.config);
        }
    }
    panic!("no plan")
}
fn execute(sql: &str) -> ExecutionResult {
    let (p, c) = plan(sql);
    LocalRuntime
        .execute(&p, &c, &Control, &mut NoopObserver)
        .unwrap()
}
#[test]
fn distinct_after_projection_and_aggregation_applies_limit_to_unique_rows() {
    let result = execute(
        "SET 'execution.runtime-mode'='batch';SELECT DISTINCT CAST(v AS DECIMAL(38,2)) AS d FROM (VALUES ('1.00'),('1.0'),('2.00'),(CAST(NULL AS STRING)),(CAST(NULL AS STRING))) AS t(v) ORDER BY d NULLS FIRST LIMIT 2",
    );
    assert_eq!(
        result.rows,
        vec![vec![Value::Null], vec![Value::Decimal(100, 2)]]
    );
    let result = execute(
        "SET 'execution.runtime-mode'='batch';SELECT DISTINCT COUNT(*) AS n FROM (VALUES (1),(1),(2),(2),(3),(3)) AS t(v) GROUP BY v ORDER BY n",
    );
    assert_eq!(result.rows, vec![vec![Value::Int(2)]]);
    let result = execute(
        "SET 'execution.runtime-mode'='batch';SELECT DISTINCT v FROM (VALUES (CAST(NULL AS INT)),(CAST(NULL AS INT))) AS t(v) WHERE FALSE",
    );
    assert!(result.rows.is_empty());
}
#[test]
fn floating_distinct_keeps_signed_zeros_and_json_roundtrips_nonfinite_values() {
    let result = execute(
        "SET 'execution.runtime-mode'='batch';SELECT DISTINCT CAST(v AS DOUBLE) AS d FROM (VALUES ('-0.0'),('0.0'),('NaN'),('NaN'),('inf'),('-inf')) AS t(v) ORDER BY d",
    );
    let values = result
        .rows
        .iter()
        .map(|r| {
            if let Value::Float(v) = r[0] {
                v
            } else {
                panic!("DOUBLE")
            }
        })
        .collect::<Vec<_>>();
    assert_eq!(values.len(), 5);
    assert_eq!(values[0], f64::NEG_INFINITY);
    assert_eq!(values[1].to_bits(), (-0.0f64).to_bits());
    assert_eq!(values[2].to_bits(), 0.0f64.to_bits());
    assert_eq!(values[3], f64::INFINITY);
    assert!(values[4].is_nan());
    for v in values {
        let json = lume_engine::sink::json_value(&Value::Float(v));
        let input = if let Some(s) = json.as_str() {
            Value::String(s.into())
        } else {
            Value::String(json.to_string())
        };
        let decoded = lume_engine::scalar::cast(input, &LogicalType::Float64).unwrap();
        assert!(matches!(decoded,Value::Float(d) if d.to_bits()==v.to_bits()));
    }
}
#[test]
fn batch_never_publishes_a_partial_distinct_checkpoint() {
    struct Snapshot;
    impl ExecutionControl for Snapshot {
        fn cancelled(&self) -> bool {
            false
        }
        fn snapshot_request(&self) -> Option<SnapshotKind> {
            Some(SnapshotKind::Savepoint)
        }
    }
    let root = std::env::temp_dir().join(format!("lume-partial-distinct-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let (p, c) = plan(
        "SET 'execution.runtime-mode'='batch';SELECT DISTINCT v FROM (VALUES (1),(2),(1)) AS t(v)",
    );
    let context = ExecutionContext {
        job_id: "partial".into(),
        checkpoint_root: Some(root.to_string_lossy().into_owned()),
        ..Default::default()
    };
    assert_eq!(
        LocalRuntime
            .execute_with_context(&p, &c, &context, &Snapshot, &mut NoopObserver)
            .unwrap_err()
            .code,
        ErrorCode::UnsupportedFeature
    );
    assert!(!std::fs::read_dir(root.join("partial")).unwrap().any(|e| {
        e.unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with("checkpoint-")
    }));
    // Terminal v4 data still replays without scanning its original input.
    let (p, c) = plan(
        "SET 'execution.runtime-mode'='batch';SELECT DISTINCT v FROM (VALUES (1),(2),(1)) AS t(v)",
    );
    LocalRuntime
        .execute_with_context(&p, &c, &context, &Control, &mut NoopObserver)
        .unwrap();
    let location = root
        .join("partial/checkpoint-00000000000000000001.json")
        .to_string_lossy()
        .into_owned();
    let saved = checkpoint::read(&location).unwrap();
    assert!(saved.state.distinct.is_empty());
    let context = ExecutionContext {
        restore_from: Some(location),
        ..context
    };
    assert_eq!(
        LocalRuntime
            .execute_with_context(&p, &c, &context, &Control, &mut NoopObserver)
            .unwrap()
            .rows,
        vec![vec![Value::Int(1)], vec![Value::Int(2)]]
    );
    let mut legacy = saved;
    legacy.id = 2;
    legacy.kind = checkpoint::Kind::Checkpoint;
    legacy.terminal = false;
    let payload = serde_json::to_string(&legacy).unwrap();
    let document = serde_json::to_vec(&serde_json::json!({"version":1,"sha256":checkpoint::hash_bytes(payload.as_bytes()),"payload":payload})).unwrap();
    let location = root.join("partial/checkpoint-00000000000000000002.json");
    checkpoint::atomic_publish(&location, &document).unwrap();
    let location = location.to_string_lossy().into_owned();
    assert_eq!(
        checkpoint::descriptor(&location).unwrap_err().code,
        ErrorCode::UnsupportedFeature
    );
    let context = ExecutionContext {
        restore_from: Some(location),
        ..context
    };
    assert_eq!(
        LocalRuntime
            .execute_with_context(&p, &c, &context, &Control, &mut NoopObserver)
            .unwrap_err()
            .code,
        ErrorCode::UnsupportedFeature
    );
    std::fs::remove_dir_all(root).unwrap();
}

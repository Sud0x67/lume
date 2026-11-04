use lume_application::*;
use lume_core::*;
use lume_engine::LocalRuntime;
use lume_sql::FlinkSqlFrontend;
struct NeverCancel;
impl ExecutionControl for NeverCancel {
    fn cancelled(&self) -> bool {
        false
    }
}
fn execute(sql: &str) -> Result<ExecutionResult> {
    let mut session = Session::default();
    let mut result = None;
    for statement in FlinkSqlFrontend.parse(sql)? {
        if let Prepared::Plan(plan) = session.prepare(statement)? {
            result = Some(LocalRuntime.execute(
                &plan,
                &session.config,
                &NeverCancel,
                &mut NoopObserver,
            )?);
        }
    }
    result.ok_or_else(|| Error::validation("no query"))
}
#[test]
fn scalar_null_and_exact_decimal() {
    let result=execute("SELECT CAST(0.10 AS DECIMAL(18,2)) + CAST(0.20 AS DECIMAL(18,2)) AS amount, NULL AND FALSE AS b, NULL OR TRUE AS c, 5 NOT IN (1, NULL) AS d").unwrap();
    assert_eq!(
        result.rows[0],
        vec![
            Value::Decimal(30, 2),
            Value::Boolean(false),
            Value::Boolean(true),
            Value::Null
        ]
    );
}
#[test]
fn json_numbers_preserve_full_decimal_precision() {
    let root = std::env::temp_dir().join(format!("lume-json-decimal-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let input = root.join("amount.json");
    std::fs::write(
        &input,
        "{\"amount\":123456789012345678901234567890.12345678}\n",
    )
    .unwrap();
    let result = execute(&format!("CREATE TABLE amounts(amount DECIMAL(38,8)) WITH ('connector'='filesystem','path'='{}','format'='json'); SELECT amount FROM amounts", input.display())).unwrap();
    assert_eq!(
        result.rows,
        vec![vec![Value::Decimal(
            12345678901234567890123456789012345678,
            8
        )]]
    );
    std::fs::remove_dir_all(root).unwrap();
}
#[test]
fn stream_batch_window_equivalence() {
    let query = "SELECT user_id, window_start, window_end, SUM(amount) AS total FROM TABLE(TUMBLE(TABLE orders, DESCRIPTOR(event_time), INTERVAL '1' MINUTE)) GROUP BY user_id, window_start, window_end";
    let root = std::env::temp_dir().join(format!("lume-window-test-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let input = root.join("orders.json");
    std::fs::write(&input,"{\"user_id\":1,\"amount\":\"10.00\",\"event_time\":\"2026-01-01 12:00:10\"}\n{\"user_id\":1,\"amount\":\"20.00\",\"event_time\":\"2026-01-01 12:00:20\"}\n{\"user_id\":2,\"amount\":\"7.00\",\"event_time\":\"2026-01-01 12:00:30\"}\n").unwrap();
    let ddl = format!(
        "CREATE TABLE orders(user_id BIGINT, amount DECIMAL(18,2),event_time TIMESTAMP(3),WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND) WITH ('connector'='filesystem','path'='{}','format'='json');",
        input.display()
    );
    let stream = execute(&format!("{ddl} {query}")).unwrap();
    let batch = execute(&format!(
        "SET 'execution.runtime-mode'='batch';{ddl} {query}"
    ))
    .unwrap();
    assert_eq!(stream.rows, batch.rows);
    assert_eq!(stream.rows.len(), 2);
    assert_eq!(stream.rows[0][3], Value::Decimal(3000, 2));
    assert_eq!(stream.rows[1][3], Value::Decimal(700, 2));
    let _ = std::fs::remove_dir_all(root);
}
#[test]
fn values_group_sort_and_empty_count() {
    let result=execute("SET 'execution.runtime-mode'='batch';SELECT k, SUM(v) AS total, COUNT(*) AS n FROM (VALUES (1, 4), (2, 8), (1, 7)) AS t(k,v) GROUP BY k ORDER BY total DESC").unwrap();
    assert_eq!(
        result.rows,
        vec![
            vec![Value::Int(1), Value::Int(11), Value::Int(2)],
            vec![Value::Int(2), Value::Int(8), Value::Int(1)]
        ]
    );
    let result = execute("SELECT COUNT(*), SUM(v) FROM (VALUES (1)) AS t(v) WHERE FALSE").unwrap();
    assert_eq!(result.rows, vec![vec![Value::Int(0), Value::Null]]);
}
#[test]
fn stream_and_batch_sort_share_explicit_and_default_null_ordering() {
    let input = "SELECT k,v FROM (VALUES (CAST(NULL AS INT),3),(1,2),(CAST(NULL AS INT),1),(1,CAST(NULL AS INT))) AS t(k,v)";
    for mode in ["streaming", "batch"] {
        let default = execute(&format!(
            "SET 'execution.runtime-mode'='{mode}'; {input} ORDER BY k,v DESC"
        ))
        .unwrap();
        assert_eq!(
            default.rows,
            vec![
                vec![Value::Null, Value::Int(3)],
                vec![Value::Null, Value::Int(1)],
                vec![Value::Int(1), Value::Int(2)],
                vec![Value::Int(1), Value::Null]
            ]
        );
        let explicit=execute(&format!("SET 'execution.runtime-mode'='{mode}'; {input} ORDER BY k DESC NULLS LAST,v ASC NULLS FIRST")).unwrap();
        assert_eq!(
            explicit.rows,
            vec![
                vec![Value::Int(1), Value::Null],
                vec![Value::Int(1), Value::Int(2)],
                vec![Value::Null, Value::Int(1)],
                vec![Value::Null, Value::Int(3)]
            ]
        );
    }
}
#[test]
fn updating_stream_materializes_correctly() {
    let result =
        execute("SELECT k, SUM(v) FROM (VALUES (1, 4),(1, 7),(2, 8)) AS t(k,v) GROUP BY k")
            .unwrap();
    assert_eq!(
        result.rows,
        vec![
            vec![Value::Int(1), Value::Int(11)],
            vec![Value::Int(2), Value::Int(8)]
        ]
    );
    assert_eq!(result.metrics.output_rows, 4);
}
#[test]
fn batch_rejects_unbounded_and_unknown_capabilities() {
    assert!(execute("SET 'execution.runtime-mode'='batch';CREATE TABLE t(id BIGINT) WITH ('connector'='datagen');SELECT * FROM t").unwrap_err().message.contains("bounded"));
    assert!(execute("SET 'some.fake.option'='true';SELECT 1").is_err());
}
#[test]
fn cancelled_job_cannot_publish() {
    struct Cancelled;
    impl ExecutionControl for Cancelled {
        fn cancelled(&self) -> bool {
            true
        }
    }
    let mut session = Session::default();
    let statement = FlinkSqlFrontend.parse("SELECT 1").unwrap().remove(0);
    let Prepared::Plan(plan) = session.prepare(statement).unwrap() else {
        panic!()
    };
    let err = LocalRuntime
        .execute(&plan, &session.config, &Cancelled, &mut NoopObserver)
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Cancelled);
}

#[test]
fn parquet_sink_roundtrip_and_publication() {
    let root = std::env::temp_dir().join(format!("lume-parquet-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let sql = format!(
        "SET 'execution.runtime-mode'='batch';CREATE TABLE output(k BIGINT,amount DECIMAL(38,2)) WITH ('connector'='filesystem','path'='{}','format'='parquet'); INSERT INTO output SELECT k,SUM(v) FROM (VALUES(1,10.00),(1,20.00),(2,7.00)) AS t(k,v) GROUP BY k;",
        root.display()
    );
    let result = execute(&sql).unwrap();
    assert_eq!(result.output_files.len(), 1);
    assert!(std::path::Path::new(&result.output_files[0]).exists());
    assert!(
        !std::fs::read_dir(&root).unwrap().any(|e| e
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with('.'))
    );
    let sql = format!(
        "SET 'execution.runtime-mode'='batch';CREATE TABLE input(k BIGINT,amount DECIMAL(38,2)) WITH ('connector'='filesystem','path'='{}','format'='parquet'); SELECT * FROM input ORDER BY k;",
        root.display()
    );
    let reread = execute(&sql).unwrap();
    assert_eq!(
        reread.rows,
        vec![
            vec![Value::Int(1), Value::Decimal(3000, 2)],
            vec![Value::Int(2), Value::Decimal(700, 2)]
        ]
    );
    std::fs::remove_dir_all(root).unwrap();
}
#[test]
fn memory_budget_is_enforced() {
    let err=execute("SET 'execution.runtime-mode'='batch';SET 'lume.memory.limit'='1';SELECT * FROM (VALUES(1),(2)) AS t(v);").unwrap_err();
    assert_eq!(err.code, ErrorCode::ResourceExhausted);
}
#[test]
fn window_filter_and_overlapping_windows() {
    let ddl = "CREATE TABLE events(ts TIMESTAMP(3)) WITH ('connector'='datagen','number-of-rows'='3','rows-per-second'='1000000');";
    let tumble=execute(&format!("SET 'execution.runtime-mode'='batch';{ddl} SELECT window_start,window_end,COUNT(*) AS n FROM TABLE(TUMBLE(TABLE events,DESCRIPTOR(ts),INTERVAL '1' MINUTE)) WHERE window_start = TIMESTAMP '2025-01-01 00:00:00' GROUP BY window_start,window_end")).unwrap();
    assert_eq!(tumble.rows.len(), 1);
    assert_eq!(tumble.rows[0][2], Value::Int(3));
    let hop=execute(&format!("SET 'execution.runtime-mode'='batch';{ddl} SELECT window_start,window_end,COUNT(*) AS n FROM TABLE(HOP(TABLE events,DESCRIPTOR(ts),INTERVAL '1' MINUTE,INTERVAL '2' MINUTE)) GROUP BY window_start,window_end")).unwrap();
    assert_eq!(hop.rows.len(), 2);
    assert!(hop.rows.iter().all(|r| r[2] == Value::Int(3)));
}

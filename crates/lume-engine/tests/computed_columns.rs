use lume_application::*;
use lume_core::*;
use lume_engine::{LocalRuntime, checkpoint, source::Input};
use lume_sql::FlinkSqlFrontend;
use std::{
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};
struct Control;
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
}
fn prepare(sql: &str) -> Result<(PhysicalPlan, SessionConfig)> {
    let mut s = Session::default();
    for st in FlinkSqlFrontend.parse(sql)? {
        if let Prepared::Plan(p) = s.prepare(st)? {
            return Ok((p, s.config));
        }
    }
    Err(Error::validation("no plan"))
}
fn run(sql: &str) -> ExecutionResult {
    let (p, c) = prepare(sql).unwrap();
    LocalRuntime
        .execute(&p, &c, &Control, &mut NoopObserver)
        .unwrap()
}
fn root() -> PathBuf {
    let mut b = [0u8; 8];
    getrandom::fill(&mut b).unwrap();
    let p = std::env::temp_dir().join(format!("lume-computed-{:x}", u64::from_le_bytes(b)));
    std::fs::create_dir(&p).unwrap();
    p
}
#[test]
fn computed_dependency_types_and_source_operator_membership_are_resolved_before_io() {
    let(p,_)=prepare("CREATE TABLE t(twice AS price*qty*2,qty BIGINT NOT NULL,amount AS price*qty,price DECIMAL(18,2) NOT NULL,ts AS CAST(raw_ts AS TIMESTAMP(3)),raw_ts STRING,WATERMARK FOR ts AS ts) WITH ('connector'='filesystem','format'='json','path'='/does/not/exist');SELECT * FROM t").unwrap();
    assert_eq!(
        p.input_schema[0].data_type,
        LogicalType::Decimal {
            precision: 38,
            scale: 2
        }
    );
    assert!(!p.input_schema[0].nullable);
    assert!(matches!(
        p.input_schema[4].data_type,
        LogicalType::Timestamp { precision: 3, .. }
    ));
    let g = ExecutionGraph::source_compute(&p).unwrap();
    assert_eq!(g.tasks[0].operator_ids, vec![0, 1]);
    assert!(!g.tasks[1].operator_ids.contains(&1));
    assert_eq!(g.exchanges[0].schema, p.input_schema);
    for fields in [
        "a AS missing+1",
        "a AS a+1",
        "a AS b+1,b AS a+1",
        "a AS COUNT(*)",
        "x INT,a AS x+1,b AS a+1",
        "a INT,c AS a+1,WATERMARK FOR c AS c",
        "a INT,c AS COALESCE(a,1),PRIMARY KEY(c) NOT ENFORCED",
    ] {
        assert!(prepare(&format!("CREATE TABLE t({fields}) WITH ('connector'='filesystem','format'='json','path'='/does/not/exist');SELECT * FROM t")).is_err(),"{fields}");
    }
}
#[test]
fn physical_json_and_csv_ignore_supplied_computed_values_and_restore_partial_batches() {
    let root = root();
    let json = root.join("rows.json");
    let csv = root.join("rows.csv");
    std::fs::write(&json,"{\"qty\":2,\"price\":\"1.25\",\"amount\":999}\n{\"qty\":3,\"price\":\"2.10\",\"twice\":888}\n{\"qty\":null,\"price\":\"4.00\"}\n").unwrap();
    std::fs::write(&csv, "qty,price\n2,1.25\n3,2.10\n,4.00\n").unwrap();
    for (path, format, extra) in [
        (&json, "json", ""),
        (&csv, "csv", ",'csv.ignore-first-line'='true'"),
    ] {
        for mode in ["streaming", "batch"] {
            let sql = format!(
                "SET 'execution.runtime-mode'='{mode}';CREATE TABLE t(twice AS price*qty*2,qty BIGINT,amount AS price*qty,price DECIMAL(18,2)) WITH ('connector'='filesystem','format'='{format}','path'='{}'{extra});SELECT twice,amount,qty FROM t",
                path.display()
            );
            let result = run(&sql);
            assert_eq!(
                result.rows,
                vec![
                    vec![
                        Value::Decimal(500, 2),
                        Value::Decimal(250, 2),
                        Value::Int(2)
                    ],
                    vec![
                        Value::Decimal(1260, 2),
                        Value::Decimal(630, 2),
                        Value::Int(3)
                    ],
                    vec![Value::Null, Value::Null, Value::Null]
                ]
            );
            let unused = format!(
                "CREATE TABLE u(bad AS CAST(price AS INT),qty BIGINT,price STRING,ts AS CAST(price AS TIMESTAMP(3))) WITH ('connector'='filesystem','format'='{format}','path'='{}'{extra});SELECT qty FROM u",
                path.display()
            );
            let result = run(&unused);
            assert_eq!(
                result.rows,
                vec![vec![Value::Int(2)], vec![Value::Int(3)], vec![Value::Null]]
            );
            let (p, _) = prepare(&sql).unwrap();
            let input = Input::open(&p.source).unwrap();
            let mut state = input.snapshot();
            drop(input);
            state.offset = 1;
            let mut restored = Input::restore(&p.source, &state).unwrap();
            let batch = match restored.poll().unwrap() {
                lume_engine::source::InputPoll::Batch(b) => b,
                _ => panic!("no batch"),
            };
            assert_eq!(batch.num_rows(), 2);
            assert_eq!(restored.snapshot().offset, 3);
            assert_eq!(
                lume_engine::columnar::batch_rows(&batch).unwrap()[0],
                vec![
                    Value::Decimal(1260, 2),
                    Value::Int(3),
                    Value::Decimal(630, 2),
                    Value::Decimal(210, 2)
                ]
            );
        }
    }
    std::fs::remove_dir_all(root).unwrap();
}
#[test]
fn computed_sink_columns_are_not_written_and_parquet_reconstructs_them() {
    let root = root();
    let output = root.join("out");
    let result = run(&format!(
        "SET 'execution.runtime-mode'='batch';CREATE TABLE target(qty BIGINT,amount AS price*qty,price DECIMAL(18,2)) WITH ('connector'='filesystem','format'='parquet','path'='{}');INSERT INTO target SELECT CAST(2 AS BIGINT),CAST(1.25 AS DECIMAL(18,2))",
        output.display()
    ));
    assert_eq!(result.output_files.len(), 1);
    let result = run(&format!(
        "SET 'execution.runtime-mode'='batch';CREATE TABLE t(qty BIGINT,amount AS price*qty,price DECIMAL(18,2)) WITH ('connector'='filesystem','format'='parquet','path'='{}');SELECT * FROM t",
        output.display()
    ));
    assert_eq!(
        result.rows,
        vec![vec![
            Value::Int(2),
            Value::Decimal(250, 2),
            Value::Decimal(125, 2)
        ]]
    );
    let result = run(
        "CREATE TABLE t(c AS 7,next AS 8) WITH ('connector'='datagen','number-of-rows'='3','rows-per-second'='100000');SELECT * FROM t",
    );
    assert_eq!(result.rows, vec![vec![Value::Int(7), Value::Int(8)]; 3]);
    std::fs::remove_dir_all(root).unwrap();
}
#[test]
fn computed_expansion_has_a_source_budget() {
    let root = root();
    let path = root.join("input.json");
    std::fs::write(&path, format!("{{\"s\":\"{}\"}}\n", "x".repeat(1000))).unwrap();
    let(p,_)=prepare(&format!("CREATE TABLE t(s STRING,a AS s||s,b AS s||s||s||s,c AS s||s||s||s||s||s||s||s,d AS s||s||s||s||s||s||s||s||s||s||s||s||s||s||s||s) WITH ('connector'='filesystem','format'='json','path'='{}');SELECT * FROM t",path.display())).unwrap();
    let mut input = Input::open_with_budget(&p.source, 8192).unwrap();
    assert_eq!(
        input.poll().err().unwrap().code,
        ErrorCode::ResourceExhausted
    );
    std::fs::remove_dir_all(root).unwrap();
}
#[test]
fn derived_watermark_and_decimal_state_survive_stop_restore_in_frozen_v4() {
    struct Stop(Arc<AtomicBool>);
    impl ExecutionControl for Stop {
        fn cancelled(&self) -> bool {
            false
        }
        fn snapshot_request(&self) -> Option<SnapshotKind> {
            self.0
                .swap(false, Ordering::SeqCst)
                .then_some(SnapshotKind::Stop)
        }
    }
    struct Observer {
        request: Arc<AtomicBool>,
        location: Arc<Mutex<Option<String>>>,
    }
    impl ExecutionObserver for Observer {
        fn changes(&mut self, _: &[Change]) {}
        fn metrics(&mut self, m: &Metrics) {
            if m.input_rows >= 20 {
                self.request.store(true, Ordering::SeqCst);
            }
        }
        fn checkpoint(&mut self, p: &CheckpointInfo) {
            *self.location.lock().unwrap() = Some(p.location.clone());
        }
    }
    let root = root();
    let sql = "SET 'lume.state.backend'='disk';SET 'lume.memory.limit'='4194304';CREATE TABLE t(amount AS price*qty,price DECIMAL(18,2),qty BIGINT,event_time AS CAST(ts AS TIMESTAMP(3)),ts TIMESTAMP(3),WATERMARK FOR event_time AS event_time) WITH ('connector'='datagen','number-of-rows'='40','rows-per-second'='200','fields.price.start'='1','fields.price.end'='5','fields.qty.start'='2','fields.qty.end'='2');SELECT window_start,window_end,COUNT(*),SUM(amount) FROM TABLE(TUMBLE(TABLE t,DESCRIPTOR(event_time),INTERVAL '10' SECOND)) GROUP BY window_start,window_end";
    let (p, c) = prepare(sql).unwrap();
    let baseline = LocalRuntime
        .execute(&p, &c, &Control, &mut NoopObserver)
        .unwrap();
    let request = Arc::new(AtomicBool::new(false));
    let location = Arc::new(Mutex::new(None));
    let context = ExecutionContext {
        job_id: "calc".into(),
        checkpoint_root: Some(root.to_string_lossy().into_owned()),
        sql: sql.into(),
        ..Default::default()
    };
    let stopped = LocalRuntime
        .execute_with_context(
            &p,
            &c,
            &context,
            &Stop(request.clone()),
            &mut Observer {
                request,
                location: location.clone(),
            },
        )
        .unwrap();
    assert!(stopped.stopped);
    assert_eq!(stopped.metrics.input_rows, 20);
    let saved = location.lock().unwrap().clone().unwrap();
    let snapshot = checkpoint::read(&saved).unwrap();
    assert_eq!(snapshot.version, 4);
    assert_eq!(snapshot.state.source.offset, 20);
    let context = ExecutionContext {
        restore_from: Some(saved),
        ..context
    };
    let result = LocalRuntime
        .execute_with_context(&p, &c, &context, &Control, &mut NoopObserver)
        .unwrap();
    assert_eq!(result.rows, baseline.rows);
    assert_eq!(result.rows.len(), 4);
    assert!(
        result
            .rows
            .iter()
            .all(|r| r[2] == Value::Int(10) && r[3] == Value::Decimal(6000, 2))
    );
    std::fs::remove_dir_all(root).unwrap();
}

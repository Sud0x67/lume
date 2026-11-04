use lume_application::*;
use lume_core::*;
use lume_engine::plan_wire::Plan;
use lume_sql::FlinkSqlFrontend;

fn prepare(query: &str) -> Result<PhysicalPlan> {
    let mut s = Session::default();
    let text = format!(
        "CREATE TABLE a(n BIGINT,raw_ts STRING,ts AS CAST(raw_ts AS TIMESTAMP(3)),WATERMARK FOR ts AS ts-INTERVAL '0.125' SECOND) WITH ('connector'='datagen');CREATE TABLE b(n BIGINT,raw_ts STRING,ts AS CAST(raw_ts AS TIMESTAMP(3)),WATERMARK FOR ts AS ts-INTERVAL '0.5' SECOND) WITH ('connector'='datagen');{query}"
    );
    for st in FlinkSqlFrontend.parse(&text)? {
        if let Prepared::Plan(p) = s.prepare(st)? {
            return Ok(p);
        }
    }
    panic!("no plan")
}
#[test]
fn time_attributes_forward_by_position_and_materialize_in_explicit_expressions() {
    for (query, time) in [
        (
            "WITH c AS (SELECT n,ts AS event_time FROM a) SELECT event_time,n FROM c",
            vec![0],
        ),
        (
            "WITH c(x,y) AS (SELECT n,ts FROM a) SELECT y,x,y AS again FROM c",
            vec![0, 2],
        ),
        (
            "WITH c AS (SELECT n,CAST(ts AS TIMESTAMP(3)) AS ts FROM a) SELECT * FROM c",
            vec![],
        ),
        (
            "WITH c AS (SELECT n,COALESCE(ts,ts) AS ts FROM a) SELECT * FROM c",
            vec![],
        ),
        (
            "WITH c AS (SELECT n,ts FROM a UNION ALL SELECT n,CAST(ts AS TIMESTAMP(3)) AS ts FROM b) SELECT * FROM c",
            vec![1],
        ),
        (
            "WITH c AS (SELECT n,CAST(ts AS TIMESTAMP(3)) AS ts FROM a UNION ALL SELECT n,ts FROM b) SELECT * FROM c",
            vec![],
        ),
    ] {
        let p = prepare(query).unwrap();
        assert_eq!(
            p.rowtime_columns().unwrap().into_iter().collect::<Vec<_>>(),
            time,
            "{query}"
        );
        let encoded = Plan::encode(&p).unwrap();
        assert!(matches!(encoded, Plan::V6(_)));
        assert_eq!(encoded.decode().unwrap(), p);
    }
}
#[test]
fn relational_windows_have_a_strict_plan_and_source_compute_ownership() {
    for function in [
        "TUMBLE(TABLE c,DESCRIPTOR(ts),INTERVAL '10' SECOND)",
        "HOP(TABLE c,DESCRIPTOR(ts),INTERVAL '2' SECOND,INTERVAL '10' SECOND)",
        "CUMULATE(TABLE c,DESCRIPTOR(ts),INTERVAL '2' SECOND,INTERVAL '10' SECOND)",
    ] {
        let p=prepare(&format!("WITH c AS (SELECT n,ts FROM a UNION ALL SELECT n,ts FROM b) SELECT window_start,window_end,COUNT(*) AS n FROM TABLE({function}) GROUP BY window_start,window_end")).unwrap();
        let encoded = Plan::encode(&p).unwrap();
        assert!(matches!(encoded, Plan::V7(_)));
        assert_eq!(encoded.clone().decode().unwrap(), p);
        let graph = ExecutionGraph::streaming_inputs(&p).unwrap();
        assert_eq!(graph.tasks.len(), 3);
        assert_eq!(graph.exchanges.len(), 2);
        let window = p.nodes.iter().find(|n| n.label.contains("Window")).unwrap();
        assert!(graph.tasks[2].operator_ids.contains(&window.id));
        for version in [1, 2, 3, 4, 5, 6] {
            let mut bad = serde_json::to_value(&encoded).unwrap();
            bad["wire_version"] = version.into();
            assert!(
                serde_json::from_value::<Plan>(bad)
                    .ok()
                    .and_then(|p| p.decode().ok())
                    .is_none(),
                "relabel {version}"
            );
        }
    }
    assert!(prepare("WITH c AS (SELECT n,CAST(ts AS TIMESTAMP(3)) AS ts FROM a) SELECT COUNT(*) FROM TABLE(TUMBLE(TABLE c,DESCRIPTOR(ts),INTERVAL '10' SECOND)) GROUP BY window_start,window_end").is_err());
}

#[test]
fn a_window_adapter_cannot_persist_a_watermark_beyond_the_source_vector() {
    use lume_engine::{
        LocalRuntime,
        columnar::to_batch,
        source::{InputPoll, SourceState},
        stream_state::{StreamCut, StreamLeafCut},
        task_input::TaskInput,
    };
    use std::time::Duration;
    struct Control;
    impl ExecutionControl for Control {
        fn cancelled(&self) -> bool {
            false
        }
    }
    struct Observer;
    impl ExecutionObserver for Observer {
        fn changes(&mut self, _: &[Change]) {}
        fn metrics(&mut self, _: &Metrics) {}
    }
    struct Input {
        schema: Schema,
        cut: StreamCut,
        done: bool,
        command: bool,
    }
    impl TaskInput for Input {
        fn stream_cut(&self) -> Option<StreamCut> {
            Some(self.cut.clone())
        }
        fn coordinates_checkpoints(&self) -> bool {
            true
        }
        fn checkpoint_epoch(&self) -> Option<u64> {
            Some(1)
        }
        fn snapshot_command(&mut self) -> Option<SnapshotCommand> {
            if self.done && !self.command {
                self.command = true;
                Some(SnapshotCommand {
                    kind: SnapshotKind::Savepoint,
                    correlation_id: Some("bad-watermark".into()),
                })
            } else {
                None
            }
        }
        fn poll(&mut self) -> Result<InputPoll> {
            if self.done {
                return Ok(InputPoll::Idle);
            }
            self.done = true;
            let row = self
                .schema
                .iter()
                .map(|f| {
                    if matches!(f.data_type, LogicalType::Timestamp { .. }) {
                        Value::Timestamp(1735689601000)
                    } else {
                        Value::Int(1)
                    }
                })
                .collect::<Vec<_>>();
            Ok(InputPoll::Batch(to_batch(
                &self.schema,
                &[row.clone(), row],
            )?))
        }
        fn snapshot(&self) -> Result<SourceState> {
            Ok(SourceState {
                offset: 2,
                files: vec![],
                kafka: None,
            })
        }
        fn is_partitioned(&self) -> bool {
            true
        }
        fn partition_watermark(&self, _: i64) -> Option<i64> {
            Some(1735689699999)
        }
        fn delay(&self, _: usize) -> Duration {
            Duration::ZERO
        }
    }
    let p=prepare("WITH c AS (SELECT n,ts FROM a UNION ALL SELECT n,ts FROM b) SELECT window_start,window_end,COUNT(*) FROM TABLE(TUMBLE(TABLE c,DESCRIPTOR(ts),INTERVAL '10' SECOND)) GROUP BY window_start,window_end").unwrap();
    let SourcePlan::Relational(tree) = &p.source else {
        panic!()
    };
    let cut = StreamCut {
        version: 1,
        rows: 2,
        input_rows: 2,
        cursor: 0,
        inputs: tree
            .stream_leaves()
            .unwrap()
            .iter()
            .map(|leaf| StreamLeafCut {
                path: leaf.path.clone(),
                state: SourceState {
                    offset: 1,
                    files: vec![],
                    kafka: None,
                },
                delivered: 1,
                max_event: Some(1735689601000),
                watermark: Some(1735689600500),
                ended: false,
            })
            .collect(),
    };
    let root = std::env::temp_dir().join(format!(
        "lume-window-watermark-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&root).unwrap();
    let result = LocalRuntime.execute_input(
        &p,
        &SessionConfig::default(),
        &ExecutionContext {
            job_id: "window-test".into(),
            checkpoint_root: Some(root.to_string_lossy().into_owned()),
            ..Default::default()
        },
        &Control,
        &mut Observer,
        Box::new(Input {
            schema: p.source.schema(),
            cut,
            done: false,
            command: false,
        }),
    );
    let error = result.unwrap_err();
    assert!(
        error
            .message
            .contains("window watermark exceeds its Source cut"),
        "{error:?}"
    );
    assert!(
        std::fs::read_dir(root.join("window-test"))
            .unwrap()
            .all(|p| !p
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("checkpoint-"))
    );
    std::fs::remove_dir_all(root).unwrap();
}

use lume_application::*;
use lume_core::*;
use lume_engine::{LocalRuntime, checkpoint, plan_wire, wire};
use lume_sql::FlinkSqlFrontend;
use std::{fs, path::PathBuf};
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let mut id = [0u8; 16];
        getrandom::fill(&mut id).unwrap();
        let p =
            std::env::temp_dir().join(format!("lume-cumulate-{:032x}", u128::from_le_bytes(id)));
        fs::create_dir(&p).unwrap();
        Self(p)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
struct Control(bool);
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
    fn snapshot_request(&self) -> Option<SnapshotKind> {
        self.0.then_some(SnapshotKind::Stop)
    }
}
fn prepare(sql: &str) -> Result<(PhysicalPlan, SessionConfig)> {
    let mut s = Session::default();
    let mut p = None;
    for statement in FlinkSqlFrontend.parse(sql)? {
        if let Prepared::Plan(plan) = s.prepare(statement)? {
            p = Some(plan)
        }
    }
    Ok((p.unwrap(), s.config))
}
fn sql(t: &Temp, mode: &str, backend: &str, wrapped: bool) -> String {
    let path = t.0.join("input.json");
    fs::write(&path,"{\"n\":1,\"ts\":\"1970-01-01 00:00:01.000\"}\n{\"n\":2,\"ts\":\"1970-01-01 00:00:03.000\"}\n{\"n\":3,\"ts\":\"1970-01-01 00:00:05.000\"}\n{\"n\":4,\"ts\":\"1970-01-01 00:00:11.000\"}\n").unwrap();
    let tvf = "CUMULATE(TABLE s,DESCRIPTOR(ts),INTERVAL '2' SECOND,INTERVAL '10' SECOND)";
    let from = if wrapped {
        format!("TABLE({tvf})")
    } else {
        tvf.into()
    };
    format!(
        "SET 'execution.runtime-mode'='{mode}';SET 'lume.state.backend'='{backend}';CREATE TABLE s(n BIGINT,ts TIMESTAMP(3),WATERMARK FOR ts AS ts-INTERVAL '1' SECOND) WITH ('connector'='filesystem','path'='{}','format'='json');SELECT window_start,window_end,window_time,COUNT(DISTINCT n),SUM(n) FROM {from} GROUP BY window_start,window_end,window_time",
        path.display()
    )
}
fn expected() -> Vec<Vec<Value>> {
    [
        (0, 2, 1, 1),
        (0, 4, 2, 3),
        (0, 6, 3, 6),
        (0, 8, 3, 6),
        (0, 10, 3, 6),
        (10, 12, 1, 4),
        (10, 14, 1, 4),
        (10, 16, 1, 4),
        (10, 18, 1, 4),
        (10, 20, 1, 4),
    ]
    .into_iter()
    .map(|(s, e, n, sum)| {
        vec![
            Value::Timestamp(s * 1000),
            Value::Timestamp(e * 1000),
            Value::Timestamp(e * 1000 - 1),
            Value::Int(n),
            Value::Int(sum),
        ]
    })
    .collect()
}
fn sorted(mut r: Vec<Vec<Value>>) -> Vec<Vec<Value>> {
    r.sort_by_key(|r| match (&r[0], &r[1]) {
        (Value::Timestamp(a), Value::Timestamp(b)) => (*a, *b),
        _ => panic!(),
    });
    r
}

#[test]
fn cumulative_window_aggregation_matches_in_memory_disk_streaming_and_batch() {
    for mode in ["streaming", "batch"] {
        for backend in ["memory", "disk"] {
            for wrapped in [true, false] {
                let t = Temp::new();
                let (p, c) = prepare(&sql(&t, mode, backend, wrapped)).unwrap();
                assert!(p.contains_cumulate());
                let x = ExecutionContext {
                    job_id: "job".into(),
                    checkpoint_root: Some(t.0.join("checkpoints").to_string_lossy().into_owned()),
                    ..Default::default()
                };
                let result = LocalRuntime
                    .execute_with_context(&p, &c, &x, &Control(false), &mut NoopObserver)
                    .unwrap();
                assert_eq!(sorted(result.rows.clone()), sorted(expected()));
                assert_eq!(result.metrics.input_rows, 4);
                let final_path =
                    t.0.join("checkpoints/job/checkpoint-00000000000000000001.json");
                let saved = checkpoint::read(&final_path.to_string_lossy()).unwrap();
                assert!(matches!(saved.plan, plan_wire::Plan::V5(_)));
                let mut restore = x;
                restore.restore_from = Some(final_path.to_string_lossy().into_owned());
                assert_eq!(
                    LocalRuntime
                        .execute_with_context(&p, &c, &restore, &Control(false), &mut NoopObserver)
                        .unwrap()
                        .rows,
                    result.rows
                );
            }
        }
    }
}

#[test]
fn a_cumulative_stop_restores_open_endpoints_and_distinct_state_without_replaying_closed_windows() {
    for backend in ["memory", "disk"] {
        let t = Temp::new();
        let (p, c) = prepare(&sql(&t, "streaming", backend, true)).unwrap();
        let mut x = ExecutionContext {
            job_id: "job".into(),
            checkpoint_root: Some(t.0.join("checkpoints").to_string_lossy().into_owned()),
            ..Default::default()
        };
        let stopped = LocalRuntime
            .execute_with_context(&p, &c, &x, &Control(true), &mut NoopObserver)
            .unwrap();
        assert!(stopped.stopped);
        let path =
            t.0.join("checkpoints/job/checkpoint-00000000000000000001.json");
        let s = checkpoint::read(&path.to_string_lossy()).unwrap();
        assert_eq!(s.version, 4);
        assert_eq!(s.state.source.offset, 4);
        assert_eq!(stopped.rows.len(), 5);
        x.restore_from = Some(path.to_string_lossy().into_owned());
        let resumed = LocalRuntime
            .execute_with_context(&p, &c, &x, &Control(false), &mut NoopObserver)
            .unwrap();
        assert_eq!(sorted(resumed.rows), sorted(expected()));
        assert_eq!(resumed.metrics.input_rows, 4);
    }
}

#[test]
fn explicit_window_wire_rejects_legacy_encoding_relabels_and_invalid_steps_or_schema() {
    let t = Temp::new();
    let (p, _) = prepare(&sql(&t, "batch", "memory", true)).unwrap();
    assert!(wire::v1::PhysicalPlan::try_from(&p).is_err());
    let encoded = plan_wire::Plan::encode(&p).unwrap();
    let value = serde_json::to_value(&encoded).unwrap();
    assert_eq!(value["wire_version"], 5);
    assert_eq!(encoded.decode().unwrap(), p);
    for change in 0..5 {
        let mut v = value.clone();
        match change {
            0 => v["wire_version"] = 4.into(),
            1 => {
                v.as_object_mut().unwrap().remove("wire_version");
            }
            2 => v["window"]["step_ms"] = 0.into(),
            3 => v["window"]["step_ms"] = 3000.into(),
            _ => v["kernel"]["input_schema"][2]["name"] = "not_window_start".into(),
        };
        let read = serde_json::from_value::<plan_wire::Plan>(v);
        assert!(read.is_err() || read.unwrap().decode().is_err());
    }
    for tvf in [
        "CUMULATE(TABLE s,DESCRIPTOR(ts),INTERVAL '0' SECOND,INTERVAL '10' SECOND)",
        "CUMULATE(TABLE s,DESCRIPTOR(ts),INTERVAL '3' SECOND,INTERVAL '10' SECOND)",
        "CUMULATE(TABLE s,DESCRIPTOR(ts),INTERVAL '12' SECOND,INTERVAL '10' SECOND)",
    ] {
        assert!(prepare(&format!("CREATE TABLE s(ts TIMESTAMP(3)) WITH ('connector'='datagen','number-of-rows'='1');SELECT * FROM TABLE({tvf})")).is_err());
    }
}

#[test]
fn null_event_time_fails_streaming_cumulate_but_batch_skips_it() {
    for mode in ["streaming", "batch"] {
        let t = Temp::new();
        let (p, c) = prepare(&sql(&t, mode, "memory", true)).unwrap();
        use std::io::Write;
        let mut f = fs::OpenOptions::new()
            .append(true)
            .open(t.0.join("input.json"))
            .unwrap();
        writeln!(f, "{{\"n\":5,\"ts\":null}}").unwrap();
        drop(f);
        let r = LocalRuntime.execute(&p, &c, &Control(false), &mut NoopObserver);
        if mode == "streaming" {
            assert_eq!(r.unwrap_err().code, ErrorCode::Validation);
        } else {
            assert_eq!(sorted(r.unwrap().rows), sorted(expected()));
        }
    }
}

#[test]
fn raw_tvf_forwards_late_assignments_while_aggregation_drops_only_closed_endpoints() {
    use lume_engine::{
        columnar,
        source::{InputPoll, SourceState},
        task_input::TaskInput,
    };
    struct Ordered {
        schema: Schema,
        rows: std::collections::VecDeque<Vec<Value>>,
        max: Option<i64>,
        offset: u64,
    }
    impl TaskInput for Ordered {
        fn poll(&mut self) -> Result<InputPoll> {
            let Some(row) = self.rows.pop_front() else {
                return Ok(InputPoll::End);
            };
            if let Value::Timestamp(t) = row[1] {
                self.max = Some(self.max.map_or(t, |m| m.max(t)));
            }
            self.offset += 1;
            Ok(InputPoll::Batch(columnar::to_batch(&self.schema, &[row])?))
        }
        fn snapshot(&self) -> Result<SourceState> {
            Ok(SourceState {
                offset: self.offset,
                files: vec![],
                kafka: None,
            })
        }
        fn is_partitioned(&self) -> bool {
            true
        }
        fn partition_watermark(&self, _: i64) -> Option<i64> {
            self.max
        }
        fn delay(&self, _: usize) -> std::time::Duration {
            std::time::Duration::ZERO
        }
    }
    for aggregate in [false, true] {
        let projection = if aggregate {
            "n,window_end,COUNT(*)"
        } else {
            "n,window_end"
        };
        let grouping = if aggregate {
            " GROUP BY n,window_start,window_end"
        } else {
            ""
        };
        let(p,c)=prepare(&format!("CREATE TABLE s(n BIGINT,ts TIMESTAMP(3),WATERMARK FOR ts AS ts) WITH ('connector'='datagen','number-of-rows'='2');SELECT {projection} FROM TABLE(CUMULATE(TABLE s,DESCRIPTOR(ts),INTERVAL '2' SECOND,INTERVAL '10' SECOND)){grouping}")).unwrap();
        let input = Ordered {
            schema: p.source.schema(),
            rows: [
                vec![Value::Int(1), Value::Timestamp(14_000)],
                vec![Value::Int(2), Value::Timestamp(13_000)],
            ]
            .into(),
            max: None,
            offset: 0,
        };
        let result = LocalRuntime
            .execute_input(
                &p,
                &c,
                &ExecutionContext::default(),
                &Control(false),
                &mut NoopObserver,
                Box::new(input),
            )
            .unwrap();
        assert_eq!(result.rows.len(), if aggregate { 6 } else { 7 });
        assert_eq!(result.metrics.late_rows, if aggregate { 1 } else { 0 });
        assert_eq!(
            result
                .rows
                .iter()
                .any(|r| r[0] == Value::Int(2) && r[1] == Value::Timestamp(14_000)),
            !aggregate
        );
    }
}

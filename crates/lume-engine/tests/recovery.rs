use lume_application::*;
use lume_core::*;
use lume_engine::{LocalRuntime, checkpoint};
use lume_sql::FlinkSqlFrontend;
use std::{
    path::PathBuf,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let p = std::env::temp_dir().join(format!(
            "lume-recovery-{}-{}",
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
struct Control {
    stop: AtomicBool,
    request: Mutex<Option<SnapshotKind>>,
}
impl Default for Control {
    fn default() -> Self {
        Self {
            stop: AtomicBool::new(false),
            request: Mutex::new(None),
        }
    }
}
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        self.stop.load(Ordering::Relaxed)
    }
    fn snapshot_request(&self) -> Option<SnapshotKind> {
        self.request.lock().unwrap().take()
    }
}
struct Observer {
    locations: Vec<String>,
    fail: Option<&'static str>,
}
impl ExecutionObserver for Observer {
    fn changes(&mut self, _: &[Change]) {}
    fn metrics(&mut self, _: &Metrics) {}
    fn checkpoint(&mut self, info: &CheckpointInfo) {
        self.locations.push(info.location.clone());
    }
    fn checkpoint_decided(&mut self, info: &CheckpointInfo) -> Result<()> {
        if self.fail == Some("decision") {
            self.locations.push(info.location.clone());
            return Err(Error::new(
                ErrorCode::Io,
                "injected process death after decision",
            ));
        }
        Ok(())
    }
    fn checkpoint_committed(&mut self, info: &CheckpointInfo) -> Result<()> {
        if self.fail == Some("commit") {
            self.locations.push(info.location.clone());
            return Err(Error::new(
                ErrorCode::Io,
                "injected loss of commit acknowledgement",
            ));
        }
        Ok(())
    }
}
fn prepare(sql: &str) -> (PhysicalPlan, SessionConfig) {
    let mut session = Session::default();
    let mut result = None;
    for statement in FlinkSqlFrontend.parse(sql).unwrap() {
        if let Prepared::Plan(plan) = session.prepare(statement).unwrap() {
            result = Some(plan);
        }
    }
    (result.unwrap(), session.config)
}
fn context(temp: &Temp, id: &str, restore: Option<String>, sql: &str) -> ExecutionContext {
    ExecutionContext {
        job_id: id.into(),
        checkpoint_root: Some(temp.0.join("snapshots").to_string_lossy().into_owned()),
        retention: CheckpointRetention::default(),
        restore_from: restore,
        sql: sql.into(),
    }
}
#[test]
fn payload_v1_migrates_explicitly_without_losing_decimal_precision() {
    let temp = Temp::new();
    let sql = "SELECT CAST('123456789012345678901234567890.12345678' AS DECIMAL(38,8)) AS amount";
    let (plan, config) = prepare(sql);
    let mut observer = Observer {
        locations: vec![],
        fail: None,
    };
    let result = LocalRuntime
        .execute_with_context(
            &plan,
            &config,
            &context(&temp, "v1", None, sql),
            &Control::default(),
            &mut observer,
        )
        .unwrap();
    #[derive(serde::Serialize, serde::Deserialize)]
    struct Envelope {
        version: u32,
        sha256: String,
        payload: String,
    }
    let mut envelope: Envelope =
        serde_json::from_str(&std::fs::read_to_string(&observer.locations[0]).unwrap()).unwrap();
    assert!(envelope.payload.contains("\"kafka\":null"));
    let mut payload: serde_json::Value = serde_json::from_str(&envelope.payload).unwrap();
    payload["version"] = 1.into();
    payload.as_object_mut().unwrap().remove("state_backend");
    payload.as_object_mut().unwrap().remove("disk_state");
    payload["state"]["source"]
        .as_object_mut()
        .unwrap()
        .remove("kafka");
    envelope.payload = serde_json::to_string(&payload).unwrap();
    envelope.sha256 = checkpoint::hash_bytes(envelope.payload.as_bytes());
    let legacy = std::path::Path::new(&observer.locations[0]).with_file_name("legacy-v1.json");
    std::fs::write(&legacy, serde_json::to_vec(&envelope).unwrap()).unwrap();
    let legacy = legacy.to_string_lossy().into_owned();
    let migrated = checkpoint::read(&legacy).unwrap();
    assert_eq!(migrated.version, 4);
    assert!(migrated.state.source.kafka.is_none());
    let descriptor = LocalRuntime.recovery_descriptor(&legacy).unwrap();
    let restored = LocalRuntime
        .execute_with_context(
            &descriptor.plan,
            &descriptor.config,
            &context(&temp, "restored", Some(legacy), sql),
            &Control::default(),
            &mut NoopObserver,
        )
        .unwrap();
    assert_eq!(result.rows, restored.rows);
    assert_eq!(
        restored.rows,
        vec![vec![Value::Decimal(
            12345678901234567890123456789012345678,
            8
        )]]
    );
    let mut v3: Envelope =
        serde_json::from_str(&std::fs::read_to_string(&observer.locations[0]).unwrap()).unwrap();
    let mut payload: serde_json::Value = serde_json::from_str(&v3.payload).unwrap();
    payload["version"] = 3.into();
    payload.as_object_mut().unwrap().remove("state_backend");
    payload.as_object_mut().unwrap().remove("disk_state");
    v3.payload = serde_json::to_string(&payload).unwrap();
    v3.sha256 = checkpoint::hash_bytes(v3.payload.as_bytes());
    let legacy = std::path::Path::new(&observer.locations[0]).with_file_name("legacy-v3.json");
    std::fs::write(&legacy, serde_json::to_vec(&v3).unwrap()).unwrap();
    let descriptor = LocalRuntime
        .recovery_descriptor(&legacy.to_string_lossy())
        .unwrap();
    assert_eq!(descriptor.config.state.backend, StateBackend::Memory);
    let result = LocalRuntime
        .execute_with_context(
            &descriptor.plan,
            &descriptor.config,
            &context(
                &temp,
                "v3",
                Some(legacy.to_string_lossy().into_owned()),
                sql,
            ),
            &Control::default(),
            &mut NoopObserver,
        )
        .unwrap();
    assert_eq!(result.rows, restored.rows);
}
#[test]
fn stopped_aggregate_resumes_with_exact_accumulators_and_source_offset() {
    let temp = Temp::new();
    let sql = "SET 'execution.runtime-mode'='streaming'; CREATE TABLE events(k BIGINT,v DECIMAL(18,2)) WITH ('connector'='datagen','number-of-rows'='25','rows-per-second'='100','fields.k.start'='1','fields.k.end'='3'); SELECT k,SUM(v) AS total,COUNT(*) AS n,AVG(v) AS mean,COUNT(DISTINCT v) AS unique_n FROM events GROUP BY k;";
    let (plan, config) = prepare(sql);
    let baseline = LocalRuntime
        .execute(&plan, &config, &Control::default(), &mut NoopObserver)
        .unwrap();
    let control = Control {
        request: Mutex::new(Some(SnapshotKind::Stop)),
        ..Control::default()
    };
    let mut observer = Observer {
        locations: vec![],
        fail: None,
    };
    let first = LocalRuntime
        .execute_with_context(
            &plan,
            &config,
            &context(&temp, "original", None, sql),
            &control,
            &mut observer,
        )
        .unwrap();
    assert!(first.stopped);
    let location = observer.locations.pop().unwrap();
    let snapshot = checkpoint::read(&location).unwrap();
    assert!(snapshot.state.source.offset > 0);
    let restored = LocalRuntime
        .execute_with_context(
            &plan,
            &config,
            &context(&temp, "resumed", Some(location), sql),
            &Control::default(),
            &mut NoopObserver,
        )
        .unwrap();
    assert!(!restored.stopped);
    assert_eq!(restored.rows, baseline.rows);
    assert_eq!(restored.metrics.input_rows, 25);
    assert_eq!(restored.metrics.output_rows, baseline.metrics.output_rows);
}

#[test]
fn payload_v2_file_decision_migrates_and_finishes_its_pending_commit() {
    let temp = Temp::new();
    let output = temp.0.join("output");
    let sql = format!(
        "CREATE TABLE input(id BIGINT) WITH ('connector'='datagen','number-of-rows'='8','rows-per-second'='10'); CREATE TABLE output(id BIGINT) WITH ('connector'='filesystem','path'='{}','format'='json'); INSERT INTO output SELECT * FROM input",
        output.display()
    );
    let (plan, config) = prepare(&sql);
    let control = Control {
        request: Mutex::new(Some(SnapshotKind::Stop)),
        ..Control::default()
    };
    let mut observer = Observer {
        locations: vec![],
        fail: Some("decision"),
    };
    assert!(
        LocalRuntime
            .execute_with_context(
                &plan,
                &config,
                &context(&temp, "v2", None, &sql),
                &control,
                &mut observer
            )
            .is_err()
    );
    let path = &observer.locations[0];
    let mut envelope: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let mut payload: serde_json::Value =
        serde_json::from_str(envelope["payload"].as_str().unwrap()).unwrap();
    payload["version"] = 2.into();
    payload.as_object_mut().unwrap().remove("state_backend");
    payload.as_object_mut().unwrap().remove("disk_state");
    payload["prepared_sink"] = payload["prepared_sink"]["handle"].take();
    let published = payload["prepared_sink"]["published"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(!std::path::Path::new(&published).exists());
    let payload = serde_json::to_string(&payload).unwrap();
    envelope["sha256"] = checkpoint::hash_bytes(payload.as_bytes()).into();
    envelope["payload"] = payload.into();
    let legacy = std::path::Path::new(path).with_file_name("legacy-v2.json");
    std::fs::write(&legacy, serde_json::to_vec(&envelope).unwrap()).unwrap();
    let legacy = legacy.to_string_lossy().into_owned();
    assert_eq!(checkpoint::read(&legacy).unwrap().version, 4);
    let descriptor = LocalRuntime.recovery_descriptor(&legacy).unwrap();
    let result = LocalRuntime
        .execute_with_context(
            &descriptor.plan,
            &descriptor.config,
            &context(&temp, "resume-v2", Some(legacy), &sql),
            &Control::default(),
            &mut NoopObserver,
        )
        .unwrap();
    assert_eq!(result.metrics.input_rows, 8);
    assert!(std::path::Path::new(&published).exists());
    let mut ids = std::fs::read_dir(output)
        .unwrap()
        .filter_map(|entry| {
            let path = entry.unwrap().path();
            (path.extension().is_some_and(|ext| ext == "json"))
                .then(|| std::fs::read_to_string(path).unwrap())
        })
        .flat_map(|text| {
            text.lines()
                .map(|line| {
                    serde_json::from_str::<serde_json::Value>(line).unwrap()["id"]
                        .as_str()
                        .unwrap()
                        .parse::<i64>()
                        .unwrap()
                })
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    ids.sort_unstable();
    assert_eq!(ids, (1..=8).collect::<Vec<_>>());
}
#[test]
fn durable_file_commit_recovers_both_decision_and_acknowledgement_crashes_without_duplicates() {
    for fault in ["decision", "commit"] {
        let temp = Temp::new();
        let output = temp.0.join("output");
        let sql = format!(
            "SET 'execution.runtime-mode'='streaming'; CREATE TABLE events(k BIGINT,ts TIMESTAMP(3), WATERMARK FOR ts AS ts - INTERVAL '0' SECOND) WITH ('connector'='datagen','number-of-rows'='40','rows-per-second'='100','fields.k.start'='1','fields.k.end'='3'); CREATE TABLE output(k BIGINT,ws TIMESTAMP(3),we TIMESTAMP(3),n BIGINT) WITH ('connector'='filesystem','path'='{}','format'='parquet'); INSERT INTO output SELECT k,window_start,window_end,COUNT(*) FROM TABLE(TUMBLE(TABLE events,DESCRIPTOR(ts),INTERVAL '10' SECOND)) GROUP BY k,window_start,window_end;",
            output.display()
        );
        let (plan, mut config) = prepare(&sql);
        config.checkpoint_interval_ms = Some(1);
        let mut observer = Observer {
            locations: vec![],
            fail: Some(fault),
        };
        assert!(
            LocalRuntime
                .execute_with_context(
                    &plan,
                    &config,
                    &context(&temp, "initial", None, &sql),
                    &Control::default(),
                    &mut observer
                )
                .is_err()
        );
        let location = observer.locations[0].clone();
        let before = checkpoint::read(&location).unwrap();
        assert!(before.state.source.offset < 40);
        let result = LocalRuntime
            .execute_with_context(
                &plan,
                &config,
                &context(&temp, "resumed", Some(location), &sql),
                &Control::default(),
                &mut NoopObserver,
            )
            .unwrap();
        assert_eq!(result.metrics.input_rows, 40);
        assert_eq!(
            result
                .rows
                .iter()
                .map(|r| if let Value::Int(n) = r[3] { n } else { 0 })
                .sum::<i64>(),
            40
        );
        let read_sql = format!(
            "SET 'execution.runtime-mode'='batch';CREATE TABLE data(k BIGINT,ws TIMESTAMP(3),we TIMESTAMP(3),n BIGINT) WITH ('connector'='filesystem','path'='{}','format'='parquet'); SELECT SUM(n),COUNT(*) FROM data;",
            output.display()
        );
        let (read_plan, read_config) = prepare(&read_sql);
        let read = LocalRuntime
            .execute(
                &read_plan,
                &read_config,
                &Control::default(),
                &mut NoopObserver,
            )
            .unwrap();
        assert_eq!(read.rows[0][0], Value::Int(40));
        assert_eq!(read.rows[0][1], Value::Int(result.rows.len() as i64));
        // Restoring a terminal decision is an idempotent read, not another write.
        let final_checkpoint = std::fs::read_dir(temp.0.join("snapshots/initial"))
            .unwrap()
            .filter_map(|e| {
                let p = e.ok()?.path();
                p.file_name()?
                    .to_str()?
                    .starts_with("checkpoint-")
                    .then_some(p)
            })
            .max()
            .unwrap();
        let count = std::fs::read_dir(&output).unwrap().count();
        let mut replay_observer = Observer {
            locations: vec![],
            fail: None,
        };
        let replay = LocalRuntime
            .execute_with_context(
                &plan,
                &config,
                &context(
                    &temp,
                    "terminal-replay",
                    Some(final_checkpoint.to_string_lossy().into_owned()),
                    &sql,
                ),
                &Control::default(),
                &mut replay_observer,
            )
            .unwrap();
        assert_eq!(replay.rows, result.rows);
        assert_eq!(
            replay_observer.locations,
            vec![final_checkpoint.to_string_lossy().into_owned()]
        );
        assert_eq!(std::fs::read_dir(&output).unwrap().count(), count);
    }
}
#[test]
fn source_manifest_is_fixed_and_changed_content_is_rejected() {
    let temp = Temp::new();
    let input = temp.0.join("input");
    std::fs::create_dir_all(&input).unwrap();
    let file = input.join("a.json");
    std::fs::write(&file, "{\"n\":1}\n{\"n\":2}\n").unwrap();
    let sql = format!(
        "CREATE TABLE data(n BIGINT) WITH ('connector'='filesystem','path'='{}','format'='json');SELECT SUM(n) FROM data;",
        input.display()
    );
    let (plan, config) = prepare(&sql);
    let mut observer = Observer {
        locations: vec![],
        fail: None,
    };
    let control = Control {
        request: Mutex::new(Some(SnapshotKind::Stop)),
        ..Control::default()
    };
    LocalRuntime
        .execute_with_context(
            &plan,
            &config,
            &context(&temp, "fixed", None, &sql),
            &control,
            &mut observer,
        )
        .unwrap();
    let location = observer.locations[0].clone();
    std::fs::write(input.join("new.json"), "{\"n\":999}\n").unwrap();
    let result = LocalRuntime
        .execute_with_context(
            &plan,
            &config,
            &context(&temp, "resumed", Some(location.clone()), &sql),
            &Control::default(),
            &mut NoopObserver,
        )
        .unwrap();
    assert_eq!(result.rows, vec![vec![Value::Int(3)]]);
    // Terminal commits do not need to reread an already completed source.
    // Create a separate nonterminal cut to test changed-source rejection.
    let control = Control {
        request: Mutex::new(Some(SnapshotKind::Stop)),
        ..Control::default()
    };
    let mut next = Observer {
        locations: vec![],
        fail: None,
    };
    LocalRuntime
        .execute_with_context(
            &plan,
            &config,
            &context(&temp, "changed-input", None, &sql),
            &control,
            &mut next,
        )
        .unwrap();
    std::fs::write(file, "{\"n\":9}\n{\"n\":9}\n").unwrap();
    let error = LocalRuntime
        .execute_with_context(
            &plan,
            &config,
            &context(&temp, "changed", Some(next.locations[0].clone()), &sql),
            &Control::default(),
            &mut NoopObserver,
        )
        .unwrap_err();
    assert!(error.message.contains("content changed"));
}

#[test]
fn checkpoint_corruption_is_detected_and_live_lineage_is_fenced() {
    let temp = Temp::new();
    let sql = "SELECT CAST('12345678901234567890.12' AS DECIMAL(38,2)) AS amount";
    let (plan, config) = prepare(sql);
    let mut observer = Observer {
        locations: vec![],
        fail: None,
    };
    let result = LocalRuntime
        .execute_with_context(
            &plan,
            &config,
            &context(&temp, "decimal", None, sql),
            &Control::default(),
            &mut observer,
        )
        .unwrap();
    let location = observer.locations[0].clone();
    let snapshot = checkpoint::read(&location).unwrap();
    assert_eq!(result.rows[0][0], Value::Decimal(1234567890123456789012, 2));
    let lineage = checkpoint::Lineage::acquire(
        &context(&temp, "resumer", Some(location.clone()), sql),
        Some((&snapshot, &location)),
    )
    .unwrap();
    assert!(
        LocalRuntime
            .execute_with_context(
                &plan,
                &config,
                &context(&temp, "concurrent", Some(location.clone()), sql),
                &Control::default(),
                &mut NoopObserver
            )
            .unwrap_err()
            .message
            .contains("live writer")
    );
    drop(lineage);
    let mut envelope: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&location).unwrap()).unwrap();
    let payload = envelope["payload"]
        .as_str()
        .unwrap()
        .replace("12345678901234567890.12", "9");
    envelope["payload"] = format!("{payload} ").into();
    std::fs::write(&location, serde_json::to_vec(&envelope).unwrap()).unwrap();
    assert!(
        checkpoint::read(&location)
            .unwrap_err()
            .message
            .contains("checksum")
    );
}

#[test]
fn decided_sink_commit_is_recovered_before_a_missing_source_is_reported() {
    let temp = Temp::new();
    let input = temp.0.join("source.json");
    let output = temp.0.join("output");
    std::fs::write(
        &input,
        (0..2000)
            .map(|n| format!("{{\"n\":{n}}}\n"))
            .collect::<String>(),
    )
    .unwrap();
    let sql = format!(
        "CREATE TABLE source(n BIGINT) WITH ('connector'='filesystem','path'='{}','format'='json'); CREATE TABLE output(n BIGINT) WITH ('connector'='filesystem','path'='{}','format'='parquet'); INSERT INTO output SELECT * FROM source;",
        input.display(),
        output.display()
    );
    let (plan, config) = prepare(&sql);
    let control = Control {
        request: Mutex::new(Some(SnapshotKind::Savepoint)),
        ..Control::default()
    };
    let mut observer = Observer {
        locations: vec![],
        fail: Some("decision"),
    };
    assert!(
        LocalRuntime
            .execute_with_context(
                &plan,
                &config,
                &context(&temp, "decision-priority", None, &sql),
                &control,
                &mut observer
            )
            .is_err()
    );
    let location = observer.locations[0].clone();
    let snapshot = checkpoint::read(&location).unwrap();
    assert_eq!(snapshot.state.source.offset, 1024);
    let lume_engine::sink::PreparedSink::File(prepared) = snapshot.prepared_sink.unwrap() else {
        panic!("expected a file decision")
    };
    assert!(!std::path::Path::new(&prepared.published).exists());
    std::fs::remove_file(input).unwrap();
    let descriptor = LocalRuntime.recovery_descriptor(&location).unwrap();
    assert!(
        LocalRuntime
            .execute_with_context(
                &descriptor.plan,
                &descriptor.config,
                &context(&temp, "recover-decision", Some(location), &sql),
                &Control::default(),
                &mut NoopObserver
            )
            .is_err()
    );
    assert!(
        std::path::Path::new(&prepared.published).exists(),
        "durable commit must not depend on source availability"
    );
    let (read_plan, read_config) = prepare(&format!(
        "SET 'execution.runtime-mode'='batch';CREATE TABLE output(n BIGINT) WITH ('connector'='filesystem','path'='{}','format'='parquet');SELECT COUNT(*) FROM output;",
        output.display()
    ));
    let result = LocalRuntime
        .execute(
            &read_plan,
            &read_config,
            &Control::default(),
            &mut NoopObserver,
        )
        .unwrap();
    assert_eq!(result.rows, vec![vec![Value::Int(1024)]]);
}

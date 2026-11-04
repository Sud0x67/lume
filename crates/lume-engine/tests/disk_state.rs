use lume_application::*;
use lume_core::*;
use lume_engine::{LocalRuntime, checkpoint};
use lume_sql::FlinkSqlFrontend;
use std::{
    path::PathBuf,
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let path = std::env::temp_dir().join(format!(
            "lume-disk-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
#[derive(Default)]
struct Control(Mutex<Option<SnapshotKind>>);
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
    fn snapshot_request(&self) -> Option<SnapshotKind> {
        self.0.lock().unwrap().take()
    }
}
fn prepare(sql: &str, backend: &str) -> Result<(PhysicalPlan, SessionConfig)> {
    let mut session = Session::default();
    let sql =
        format!("SET 'lume.memory.limit'='4194304'; SET 'lume.state.backend'='{backend}'; {sql}");
    for statement in FlinkSqlFrontend.parse(&sql)? {
        if let Prepared::Plan(plan) = session.prepare(statement)? {
            return Ok((plan, session.config));
        }
    }
    Err(Error::validation("no query"))
}
#[derive(Default)]
struct Peak {
    logical: u64,
    resident: usize,
    seen: Vec<bool>,
    changes: usize,
}
impl ExecutionObserver for Peak {
    fn changes(&mut self, changes: &[Change]) {
        for change in changes {
            self.changes += 1;
            if !self.seen.is_empty() {
                let [Value::Int(id), Value::Int(sum), Value::Int(count)] = change.row.as_slice()
                else {
                    panic!("unexpected group output")
                };
                assert!(*id > 0 && (*id as usize) < self.seen.len());
                assert_eq!((*sum, *count), (*id, 1));
                assert!(!self.seen[*id as usize], "duplicate output group");
                self.seen[*id as usize] = true;
            }
        }
    }
    fn metrics(&mut self, metrics: &Metrics) {
        self.logical = self.logical.max(metrics.state_logical_bytes);
        self.resident = self.resident.max(metrics.state_bytes);
    }
}

#[test]
fn high_cardinality_state_exceeds_task_memory_and_finishes_on_disk() {
    let sql = "SET 'execution.runtime-mode'='batch'; CREATE TABLE input(id BIGINT,v BIGINT) WITH ('connector'='datagen','number-of-rows'='40000','rows-per-second'='1000000000'); CREATE TABLE output(id BIGINT,total BIGINT,n BIGINT) WITH ('connector'='blackhole'); INSERT INTO output SELECT id,SUM(v),COUNT(*) FROM input GROUP BY id";
    let (plan, config) = prepare(sql, "memory").unwrap();
    assert_eq!(
        LocalRuntime
            .execute(&plan, &config, &Control::default(), &mut NoopObserver)
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    let (plan, config) = prepare(sql, "disk").unwrap();
    let mut peak = Peak {
        seen: vec![false; 40001],
        ..Peak::default()
    };
    let result = LocalRuntime
        .execute(&plan, &config, &Control::default(), &mut peak)
        .unwrap();
    assert_eq!(
        (result.metrics.input_rows, result.metrics.output_rows),
        (40000, 40000)
    );
    assert!(peak.seen[1..].iter().all(|seen| *seen));
    assert!(
        peak.logical > config.memory_limit_bytes as u64,
        "logical state was only {} bytes",
        peak.logical
    );
    assert!(peak.resident <= config.memory_limit_bytes);
    assert!(result.metrics.state_disk_bytes > 0 && result.preview_truncated);
}
#[test]
fn single_key_distinct_uses_disk_membership_and_exact_accumulators() {
    let sql = "SET 'execution.runtime-mode'='batch'; CREATE TABLE input(id BIGINT) WITH ('connector'='datagen','number-of-rows'='100000','rows-per-second'='1000000000'); SELECT COUNT(DISTINCT id),SUM(id),AVG(id),MIN(id),MAX(id) FROM input";
    let (plan, config) = prepare(sql, "memory").unwrap();
    assert_eq!(
        LocalRuntime
            .execute(&plan, &config, &Control::default(), &mut NoopObserver)
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    let (plan, config) = prepare(sql, "disk").unwrap();
    let result = LocalRuntime
        .execute(&plan, &config, &Control::default(), &mut NoopObserver)
        .unwrap();
    assert_eq!(
        result.rows,
        vec![vec![
            Value::Int(100000),
            Value::Int(5000050000),
            Value::Int(50000),
            Value::Int(1),
            Value::Int(100000)
        ]]
    );
}

struct StopObserver<'a> {
    control: &'a Control,
    stop_at: u64,
    locations: Vec<String>,
}
impl ExecutionObserver for StopObserver<'_> {
    fn changes(&mut self, _: &[Change]) {}
    fn metrics(&mut self, metrics: &Metrics) {
        if metrics.input_rows >= self.stop_at && self.locations.is_empty() {
            *self.control.0.lock().unwrap() = Some(SnapshotKind::Stop);
        }
    }
    fn checkpoint(&mut self, checkpoint: &CheckpointInfo) {
        self.locations.push(checkpoint.location.clone());
    }
}
#[test]
fn disk_windows_restore_distinct_timers_and_averages_from_portable_state() {
    let temp = Temp::new();
    let sql = "CREATE TABLE input(k BIGINT,v DECIMAL(18,2),ts TIMESTAMP(3),WATERMARK FOR ts AS ts - INTERVAL '0' SECOND) WITH ('connector'='datagen','number-of-rows'='120','rows-per-second'='50','fields.k.start'='1','fields.k.end'='3','fields.v.start'='1','fields.v.end'='6'); SELECT k,window_start,window_end,SUM(v),AVG(v),COUNT(DISTINCT v),COUNT(*) FROM TABLE(HOP(TABLE input,DESCRIPTOR(ts),INTERVAL '10' SECOND,INTERVAL '30' SECOND)) GROUP BY k,window_start,window_end";
    let (plan, config) = prepare(sql, "memory").unwrap();
    let mut baseline = LocalRuntime
        .execute(&plan, &config, &Control::default(), &mut NoopObserver)
        .unwrap()
        .rows;
    let (plan, config) = prepare(sql, "disk").unwrap();
    let context = ExecutionContext {
        job_id: "disk-windows".into(),
        checkpoint_root: Some(temp.0.to_string_lossy().into_owned()),
        retention: CheckpointRetention::default(),
        restore_from: None,
        sql: sql.into(),
    };
    let control = Control::default();
    let mut observer = StopObserver {
        control: &control,
        stop_at: 35,
        locations: vec![],
    };
    let stopped = LocalRuntime
        .execute_with_context(&plan, &config, &context, &control, &mut observer)
        .unwrap();
    assert!(stopped.stopped && stopped.metrics.input_rows < 120);
    let location = &observer.locations[0];
    let snapshot = checkpoint::read(location).unwrap();
    assert_eq!(snapshot.version, 4);
    assert!(snapshot.state.groups.is_empty());
    let archive = snapshot.disk_state.unwrap();
    assert!(archive.entries > 0 && archive.logical_bytes > 0);
    let original = std::fs::read(&archive.path).unwrap();
    std::fs::write(&archive.path, b"corrupted state\n").unwrap();
    let descriptor = LocalRuntime.recovery_descriptor(location).unwrap();
    assert_eq!(descriptor.config.state.backend, StateBackend::Disk);
    let context = ExecutionContext {
        job_id: "resumed".into(),
        restore_from: Some(location.clone()),
        ..context
    };
    let error = LocalRuntime
        .execute_with_context(
            &descriptor.plan,
            &descriptor.config,
            &context,
            &Control::default(),
            &mut NoopObserver,
        )
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Validation);
    assert!(error.message.contains("checksum"));
    std::fs::write(&archive.path, original).unwrap();
    let working = temp.0.join("disk-windows/working-state");
    std::fs::write(
        working.join("attempt-stale.redb"),
        b"uncheckpointed working state must never be reused",
    )
    .unwrap();
    let mut result = LocalRuntime
        .execute_with_context(
            &descriptor.plan,
            &descriptor.config,
            &context,
            &Control::default(),
            &mut NoopObserver,
        )
        .unwrap();
    assert_eq!(result.metrics.input_rows, 120);
    let key = |row: &[Value]| row.iter().map(Value::key).collect::<Vec<_>>().join("/");
    baseline.sort_by_key(|row| key(row));
    result.rows.sort_by_key(|row| key(row));
    assert_eq!(result.rows, baseline);
}
#[test]
fn disk_timer_order_handles_pre_epoch_time_without_waiting_for_eof() {
    let temp = Temp::new();
    let input = temp.0.join("times.json");
    std::fs::write(&input, "{\"ts\":\"1969-12-31 23:59:45\"}\n{\"ts\":\"1969-12-31 23:59:59\"}\n{\"ts\":\"1970-01-01 00:00:01\"}\n{\"ts\":\"1970-01-01 00:00:25\"}\n").unwrap();
    let sql = format!(
        "CREATE TABLE input(ts TIMESTAMP(3),WATERMARK FOR ts AS ts - INTERVAL '0' SECOND) WITH ('connector'='filesystem','path'='{}','format'='json'); SELECT window_start,window_end,COUNT(*) FROM TABLE(TUMBLE(TABLE input,DESCRIPTOR(ts),INTERVAL '10' SECOND)) GROUP BY window_start,window_end",
        input.display()
    );
    let (plan, config) = prepare(&sql, "disk").unwrap();
    let control = Control(Mutex::new(Some(SnapshotKind::Stop)));
    let result = LocalRuntime
        .execute_with_context(
            &plan,
            &config,
            &ExecutionContext {
                job_id: "negative-time".into(),
                checkpoint_root: Some(temp.0.to_string_lossy().into_owned()),
                retention: CheckpointRetention::default(),
                ..ExecutionContext::default()
            },
            &control,
            &mut NoopObserver,
        )
        .unwrap();
    assert!(result.stopped);
    assert_eq!(result.rows.len(), 3);
    assert_eq!(result.rows[0][0], Value::Timestamp(-20000));
}
#[test]
fn disk_settings_reject_unknown_backends_and_cache_over_task_budget() {
    assert!(prepare("SELECT 1", "missing").is_err());
    assert!(prepare("SET 'lume.state.cache.bytes'='32'; SELECT 1", "disk").is_err());
    let error = prepare("SET 'lume.state.cache.bytes'='4194304'; SELECT 1", "disk").unwrap_err();
    assert_eq!(error.code, ErrorCode::Validation);
    assert!(error.message.contains("cache"));
}

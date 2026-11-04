//! Process fault harness for public SQL compilation and local execution/recovery.
use lume_application::*;
use lume_core::*;
use lume_engine::{LocalRuntime, wire::v1};
use lume_sql::FlinkSqlFrontend;
use std::{
    io::Write,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
struct Control {
    stop: Arc<AtomicBool>,
}
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
    fn snapshot_command(&self) -> Option<SnapshotCommand> {
        self.stop
            .swap(false, Ordering::SeqCst)
            .then_some(SnapshotCommand {
                kind: SnapshotKind::Stop,
                correlation_id: Some("process-stop".into()),
            })
    }
}
struct Observer {
    phase: String,
    root: PathBuf,
    latest: Option<String>,
    stop: Arc<AtomicBool>,
}
impl Observer {
    fn hold(&self, location: &str) {
        std::fs::write(self.root.join("gate.json"),serde_json::to_vec(&serde_json::json!({"location":location,"phase":self.phase,"pid":std::process::id()})).unwrap()).unwrap();
        println!("held {} at {}", self.phase, location);
        std::io::stdout().flush().unwrap();
        loop {
            std::thread::sleep(Duration::from_millis(30));
        }
    }
}
impl ExecutionObserver for Observer {
    fn changes(&mut self, _: &[Change]) {
        if self.phase == "inflight" {
            self.hold(self.latest.as_ref().unwrap());
        }
        if self.phase == "stop_decided" {
            self.stop.store(true, Ordering::SeqCst);
        }
    }
    fn metrics(&mut self, _: &Metrics) {}
    fn checkpoint(&mut self, p: &CheckpointInfo) {
        self.latest = Some(p.location.clone());
    }
    fn checkpoint_decided(&mut self, p: &CheckpointInfo) -> Result<()> {
        if self.phase == "initial" && p.id == 1
            || self.phase == "decided" && p.source_offset > 0 && p.kind == SnapshotKind::Checkpoint
            || self.phase == "stop_decided" && p.kind == SnapshotKind::Stop
            || self.phase == "final_decided" && p.kind == SnapshotKind::Final
        {
            self.hold(&p.location);
        }
        Ok(())
    }
    fn checkpoint_committed(&mut self, p: &CheckpointInfo) -> Result<()> {
        if self.phase == "committed" && p.source_offset > 0 && p.kind == SnapshotKind::Checkpoint {
            self.hold(&p.location);
        }
        Ok(())
    }
}
fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let args = std::env::args().collect::<Vec<_>>();
    let stop = Arc::new(AtomicBool::new(false));
    let control = Control { stop: stop.clone() };
    let root = Path::new(&args[2]);
    std::fs::create_dir_all(root)?;
    let mut observer = Observer {
        phase: args.get(4).cloned().unwrap_or_default(),
        root: root.into(),
        latest: None,
        stop,
    };
    let result = if args[1] == "run" {
        let ddl=["a","b"].iter().map(|n|if args[3]=="datagen"{format!("CREATE TABLE {n}(k BIGINT,v BIGINT) WITH ('connector'='datagen','number-of-rows'='60','rows-per-second'='20');")}else{format!("CREATE TABLE {n}(k BIGINT,v BIGINT) WITH ('connector'='filesystem','path'='{}','format'='json');",root.join(n).display())}).collect::<String>();
        let sql = ddl
            + "SELECT a.k AS k,COUNT(*) AS n,SUM(b.v) AS total FROM a FULL JOIN b ON a.k=b.k GROUP BY a.k";
        let mut session = Session::default();
        session.config.mode = ExecutionMode::Streaming;
        let mut plan = None;
        for stmt in FlinkSqlFrontend.parse(&sql)? {
            if let Prepared::Plan(p) = session.prepare(stmt)? {
                plan = Some(p);
            }
        }
        let mut config = SessionConfig {
            memory_limit_bytes: 16 * 1024 * 1024,
            checkpoint_interval_ms: Some(150),
            ..Default::default()
        };
        config.state.backend = StateBackend::Disk;
        let context = ExecutionContext {
            job_id: "real-process".into(),
            sql,
            checkpoint_root: Some(root.join("state").to_string_lossy().into()),
            ..Default::default()
        };
        LocalRuntime.execute_with_context(
            &plan.unwrap(),
            &config,
            &context,
            &control,
            &mut observer,
        )?
    } else {
        let descriptor = LocalRuntime.recovery_descriptor(&args[3])?;
        let context = ExecutionContext {
            job_id: "resumed-process".into(),
            checkpoint_root: Some(root.join("state").to_string_lossy().into()),
            restore_from: Some(args[3].clone()),
            sql: descriptor.sql,
            ..Default::default()
        };
        LocalRuntime.execute_with_context(
            &descriptor.plan,
            &descriptor.config,
            &context,
            &control,
            &mut observer,
        )?
    };
    let output = serde_json::json!({"status":"passed","input_rows":result.metrics.input_rows,"changes":result.metrics.output_rows,"rows":result.rows.iter().map(|r|r.iter().map(v1::Value::from).collect::<Vec<_>>()).collect::<Vec<_>>(),"output_files":result.output_files,"latest":observer.latest});
    std::fs::write(
        root.join("result.json"),
        serde_json::to_vec_pretty(&output)?,
    )?;
    println!(
        "task completed: {} input rows, {} changes",
        result.metrics.input_rows, result.metrics.output_rows
    );
    Ok(())
}

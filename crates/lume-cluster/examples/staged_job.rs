//! Thin process harness over the production Worker29 ExecutionRuntime adapter.
use lume_application::*;
use lume_cluster::StagedRuntime;
use lume_core::*;
use lume_sql::FlinkSqlFrontend;
use serde::Deserialize;
use std::{
    io::Write,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
#[derive(Deserialize)]
struct Request {
    workers: Vec<String>,
    admission_profile: Option<u32>,
    sql: Option<String>,
    restore: Option<String>,
    phase: Option<String>,
}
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
                correlation_id: Some("harness-stop".into()),
            })
    }
}
struct Observer {
    root: PathBuf,
    stop: Arc<AtomicBool>,
    phase: String,
    placements: Vec<serde_json::Value>,
    points: Vec<serde_json::Value>,
    changes: u64,
}
impl Observer {
    fn hold(&self, p: &CheckpointInfo) {
        std::fs::write(self.root.join("gate.json"),serde_json::to_vec(&serde_json::json!({"pid":std::process::id(),"phase":self.phase,"location":p.location,"placements":self.placements})).unwrap()).unwrap();
        println!("held {}", self.phase);
        std::io::stdout().flush().unwrap();
        loop {
            std::thread::park_timeout(std::time::Duration::from_millis(50));
        }
    }
}
impl ExecutionObserver for Observer {
    fn changes(&mut self, c: &[Change]) {
        self.changes += c.len() as u64;
        if self.phase == "stop" {
            self.stop.store(true, Ordering::SeqCst);
        }
    }
    fn metrics(&mut self, _: &Metrics) {}
    fn task_deployed(&mut self, p: &TaskPlacement) {
        self.placements.push(serde_json::json!({"task_id":p.task_id,"role":p.role.as_str(),"worker":p.worker_id,"attempt":p.attempt_id,"pid":p.process_id}));
    }
    fn checkpoint_decided(&mut self, p: &CheckpointInfo) -> Result<()> {
        if self.phase == "genesis_decided" && p.id == 1
            || self.phase == "decided" && p.source_offset > 0
        {
            self.hold(p);
        }
        Ok(())
    }
    fn checkpoint_committed(&mut self, p: &CheckpointInfo) -> Result<()> {
        if self.phase == "committed" && p.source_offset > 0 {
            self.hold(p);
        }
        Ok(())
    }
    fn checkpoint_reported(&mut self, p: &CheckpointInfo) -> Result<()> {
        self.points.push(serde_json::json!({"id":p.id,"kind":format!("{:?}",p.kind),"location":p.location,"offset":p.source_offset}));
        if self.phase == "reported" && p.source_offset > 0 {
            self.hold(p);
        }
        Ok(())
    }
}
fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let args = std::env::args().collect::<Vec<_>>();
    let root = Path::new(&args[1]);
    std::fs::create_dir_all(root)?;
    let req: Request = serde_json::from_slice(&std::fs::read(&args[2])?)?;
    let runtime = StagedRuntime::connect_profile(req.workers, req.admission_profile.unwrap_or(29))?;
    let phase = req.phase.unwrap_or_default();
    let stop = Arc::new(AtomicBool::new(phase == "zero-stop"));
    let control = Control { stop: stop.clone() };
    let mut observer = Observer {
        root: root.into(),
        stop,
        phase,
        placements: vec![],
        points: vec![],
        changes: 0,
    };
    let (plan, config, sql) = if let Some(location) = &req.restore {
        let d = runtime.recovery_descriptor(location)?;
        (d.plan, d.config, d.sql)
    } else {
        let sql = req.sql.ok_or("SQL missing")?;
        let mut session = Session::default();
        let mut plan = None;
        for stmt in FlinkSqlFrontend.parse(&sql)? {
            if let Prepared::Plan(p) = session.prepare(stmt)? {
                plan = Some(p);
            }
        }
        (plan.ok_or("plan missing")?, session.config, sql)
    };
    let context = ExecutionContext {
        job_id: "staged-process-job".into(),
        checkpoint_root: Some(root.join("state").to_string_lossy().into()),
        restore_from: req.restore,
        sql,
        ..Default::default()
    };
    let result = runtime.execute_with_context(&plan, &config, &context, &control, &mut observer);
    let report = match result {
        Ok(r) => {
            serde_json::json!({"status":"passed","stopped":r.stopped,"schema":r.schema.iter().map(lume_engine::wire::v1::Field::from).collect::<Vec<_>>(),"rows":r.rows.iter().map(|row|row.iter().map(lume_engine::wire::v1::Value::from).collect::<Vec<_>>()).collect::<Vec<_>>(),"input_rows":r.metrics.input_rows,"output_rows":r.metrics.output_rows,"files":r.output_files,"placements":observer.placements,"points":observer.points,"changes_observed":observer.changes,"pid":std::process::id()})
        }
        Err(e) => {
            let report = serde_json::json!({"status":"failed","code":format!("{:?}",e.code),"message":e.message,"placements":observer.placements,"points":observer.points});
            std::fs::write(
                root.join("result.json"),
                serde_json::to_vec_pretty(&report)?,
            )?;
            return Err(e.into());
        }
    };
    std::fs::write(
        root.join("result.json"),
        serde_json::to_vec_pretty(&report)?,
    )?;
    println!("{}", serde_json::to_string(&report)?);
    Ok(())
}

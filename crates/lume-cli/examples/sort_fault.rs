//! Real process cut points. Used only by sort_acceptance.py, not production.
use lume_application::*;
use lume_core::*;
use lume_engine::LocalRuntime;
use lume_sql::FlinkSqlFrontend;
use std::{
    io::{BufRead, Write},
    path::PathBuf,
};
struct Control;
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
}
struct Observer {
    phase: String,
    ready: bool,
}
impl Observer {
    fn gate(&mut self, label: &str) {
        if self.ready {
            return;
        }
        self.ready = true;
        println!("READY {label}");
        std::io::stdout().flush().unwrap();
        let mut line = String::new();
        std::io::stdin().lock().read_line(&mut line).unwrap();
    }
}
impl ExecutionObserver for Observer {
    fn changes(&mut self, _: &[Change]) {}
    fn metrics(&mut self, _: &Metrics) {}
    fn sort_progress(&mut self, p: &SortProgress) {
        if (self.phase == "spill" && p.spill_runs > 0)
            || (self.phase == "merge" && p.phase == "merging")
        {
            self.gate("sort");
        }
    }
    fn checkpoint_decided(&mut self, _: &CheckpointInfo) -> Result<()> {
        if self.phase == "decided" {
            self.gate("decided");
        }
        Ok(())
    }
    fn checkpoint_committed(&mut self, _: &CheckpointInfo) -> Result<()> {
        if self.phase == "committed" {
            self.gate("committed");
        }
        Ok(())
    }
}
fn main() -> Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    assert_eq!(args.len(), 3);
    let sql =
        std::fs::read_to_string(&args[0]).map_err(|e| Error::new(ErrorCode::Io, e.to_string()))?;
    let root = PathBuf::from(&args[1]);
    let mut session = Session::default();
    for statement in FlinkSqlFrontend.parse(&sql)? {
        if let Prepared::Plan(plan) = session.prepare(statement)? {
            let context = ExecutionContext {
                job_id: "sort-fault".into(),
                checkpoint_root: Some(root.join("checkpoints").to_string_lossy().into_owned()),
                sql: sql.clone(),
                ..Default::default()
            };
            LocalRuntime.execute_with_context(
                &plan,
                &session.config,
                &context,
                &Control,
                &mut Observer {
                    phase: args[2].clone(),
                    ready: false,
                },
            )?;
        }
    }
    Ok(())
}

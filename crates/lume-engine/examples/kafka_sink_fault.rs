//! Real-process fault points used by the Kafka acceptance harness.
use lume_application::*;
use lume_core::*;
use lume_engine::LocalRuntime;
use lume_sql::FlinkSqlFrontend;
use std::io::Write;

struct Control;
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
}
struct Fault {
    phase: String,
}
impl Fault {
    fn halt(&self, phase: &str, checkpoint: &CheckpointInfo) {
        if self.phase == phase && checkpoint.source_offset > 0 {
            println!("FAULT {phase} {}", checkpoint.location);
            std::io::stdout().flush().unwrap();
            loop {
                std::thread::park();
            }
        }
    }
}
impl ExecutionObserver for Fault {
    fn changes(&mut self, _: &[Change]) {}
    fn metrics(&mut self, _: &Metrics) {}
    fn checkpoint_decided(&mut self, checkpoint: &CheckpointInfo) -> Result<()> {
        self.halt("decision", checkpoint);
        Ok(())
    }
    fn checkpoint_external_ready(&mut self, checkpoint: &CheckpointInfo) -> Result<()> {
        self.halt("prepared", checkpoint);
        Ok(())
    }
    fn checkpoint_committed(&mut self, checkpoint: &CheckpointInfo) -> Result<()> {
        self.halt("commit", checkpoint);
        Ok(())
    }
}
fn main() {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    assert_eq!(
        args.len(),
        5,
        "brokers output-topic marker-topic checkpoint-root phase"
    );
    let sql = format!(
        "SET 'execution.checkpointing.interval'='20 ms'; SET 'lume.state.backend'='disk'; SET 'lume.memory.limit'='4194304'; CREATE TABLE input(id BIGINT,amount DECIMAL(18,2),ts TIMESTAMP(3),WATERMARK FOR ts AS ts - INTERVAL '0' SECOND) WITH ('connector'='datagen','number-of-rows'='40','rows-per-second'='20'); CREATE TABLE output(id BIGINT,amount DECIMAL(18,2)) WITH ('connector'='kafka','topic'='{}','properties.bootstrap.servers'='{}','format'='json','sink.delivery-guarantee'='exactly-once','sink.transactional-id-prefix'='lume-fault','lume.kafka.commit-marker-topic'='{}'); INSERT INTO output SELECT id,SUM(amount) FROM TABLE(TUMBLE(TABLE input,DESCRIPTOR(ts),INTERVAL '1' SECOND)) GROUP BY id,window_start,window_end",
        args[1], args[0], args[2]
    );
    let mut session = Session::default();
    for statement in FlinkSqlFrontend.parse(&sql).unwrap() {
        if let Prepared::Plan(plan) = session.prepare(statement).unwrap() {
            LocalRuntime
                .execute_with_context(
                    &plan,
                    &session.config,
                    &ExecutionContext {
                        job_id: format!("fault-{}", args[4]),
                        checkpoint_root: Some(args[3].clone()),
                        retention: CheckpointRetention::default(),
                        restore_from: None,
                        sql: sql.clone(),
                    },
                    &Control,
                    &mut Fault {
                        phase: args[4].clone(),
                    },
                )
                .unwrap();
        }
    }
    panic!("fault point was never reached");
}

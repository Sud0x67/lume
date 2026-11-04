//! Actual v1 component writer to v2 reader migration and continued retraction.
use lume_application::*;
use lume_core::*;
use lume_engine::{
    retract_aggregate::{AggregateSpec, RetractAggregate, RetractAggregateSnapshot},
    wire::v1,
};
use lume_sql::FlinkSqlFrontend;
use serde::Deserialize;
use std::path::Path;
#[derive(Deserialize)]
struct Event {
    row: Vec<v1::Value>,
}
#[derive(Deserialize)]
struct Case {
    query: String,
    v_type: String,
    events: Vec<Event>,
}
struct Control;
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
}
fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let args = std::env::args().collect::<Vec<_>>();
    let cases: Vec<Case> = serde_json::from_slice(&std::fs::read(&args[1])?)?;
    let case = &cases[0];
    assert!(case.v_type == "BIGINT");
    let saved: RetractAggregateSnapshot = serde_json::from_slice(&std::fs::read(&args[2])?)?;
    assert_eq!(saved.version, 1);
    let sql = format!(
        "CREATE TABLE t(g BIGINT,v BIGINT,d DECIMAL(10,2),s STRING,f DOUBLE) WITH ('connector'='filesystem','path'='/component/no-source-read','format'='json');{}",
        case.query
    );
    let mut session = Session::default();
    session.config.mode = ExecutionMode::Streaming;
    let mut plan = None;
    for statement in FlinkSqlFrontend.parse(&sql)? {
        if let Prepared::Plan(p) = session.prepare(statement)? {
            plan = Some(p);
        }
    }
    let spec = AggregateSpec::from_plan(&plan.ok_or("missing plan")?)?;
    let path = Path::new(&args[3]);
    std::fs::create_dir_all(path)?;
    let mut config = SessionConfig::default();
    config.state.backend = StateBackend::Disk;
    let mut aggregate =
        RetractAggregate::open(spec.clone(), &config, Some(path), Some(&saved), &Control)?;
    let migrated = aggregate.snapshot(path, 900, &Control)?;
    assert_eq!(migrated.version, 2);
    assert_eq!(migrated.rows, 2);
    drop(aggregate);
    let mut aggregate =
        RetractAggregate::open(spec, &config, Some(path), Some(&migrated), &Control)?;
    aggregate.push(
        Change {
            op: RowOp::Delete,
            row: case.events[0]
                .row
                .clone()
                .into_iter()
                .map(Into::into)
                .collect(),
        },
        &Control,
    )?;
    let mut changes = vec![];
    while !aggregate.idle() {
        if let Some(c) = aggregate.next(&Control)? {
            changes.push(c);
        }
    }
    assert_eq!(changes.len(), 2);
    assert_eq!(changes[0].op, RowOp::UpdateBefore);
    assert_eq!(changes[1].op, RowOp::UpdateAfter);
    assert_eq!(changes[1].row[1], Value::Int(1));
    let after = aggregate.snapshot(path, 901, &Control)?;
    assert_eq!(after.rows, 1);
    std::fs::write(
        &args[4],
        serde_json::to_vec_pretty(
            &serde_json::json!({"old":saved,"migrated":migrated,"after":after,"changes":changes.iter().map(|c|serde_json::json!({"op":format!("{:?}",c.op),"row":c.row.iter().map(v1::Value::from).collect::<Vec<_>>()})).collect::<Vec<_>>()}),
        )?,
    )?;
    Ok(())
}

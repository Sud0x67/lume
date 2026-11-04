//! Component driver for fixed Flink prefix comparison; no outer SQL admission.
use lume_application::*;
use lume_core::*;
use lume_engine::{
    retract_aggregate::{AggregateSpec, RetractAggregate},
    scalar,
    wire::v1,
};
use lume_sql::FlinkSqlFrontend;
use serde::Deserialize;
use std::{collections::BTreeMap, path::Path};
#[derive(Deserialize)]
struct Event {
    op: String,
    row: Vec<v1::Value>,
}
#[derive(Deserialize)]
struct Case {
    id: String,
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
    let root = Path::new(&args[2]);
    std::fs::create_dir_all(root)?;
    let mut checks = vec![];
    for case in cases {
        for initial in [StateBackend::Memory, StateBackend::Disk] {
            assert!(case.v_type == "INT" || case.v_type == "BIGINT");
            let sql = format!(
                "CREATE TABLE t(g BIGINT,v {},d DECIMAL(10,2),s STRING,f DOUBLE) WITH ('connector'='filesystem','path'='/component/no-source-read','format'='json');{}",
                case.v_type, case.query
            );
            let mut session = Session::default();
            session.config.mode = ExecutionMode::Streaming;
            let mut plan = None;
            for statement in FlinkSqlFrontend.parse(&sql)? {
                if let Prepared::Plan(p) = session.prepare(statement)? {
                    plan = Some(p);
                }
            }
            let plan = plan.ok_or("missing aggregate plan")?;
            let spec = AggregateSpec::from_plan(&plan)?;
            let schema=spec.output_schema().iter().map(|f|serde_json::json!({"name":f.name,"type":f.data_type.to_string(),"nullable":f.nullable})).collect::<Vec<_>>();
            let mut config = SessionConfig::default();
            config.state.backend = initial;
            let dir = root.join(format!("{}-{initial:?}", case.id));
            std::fs::create_dir_all(&dir)?;
            let mut aggregate =
                RetractAggregate::open(spec.clone(), &config, Some(&dir), None, &Control)?;
            let mut materialized: BTreeMap<Vec<String>, (Vec<Value>, u64)> = BTreeMap::new();
            for (i, event) in case.events.iter().enumerate() {
                let op = match event.op.as_str() {
                    "insert" => RowOp::Insert,
                    "delete" => RowOp::Delete,
                    "before" => RowOp::UpdateBefore,
                    "after" => RowOp::UpdateAfter,
                    _ => return Err("unknown RowOp".into()),
                };
                aggregate.push(
                    Change {
                        op,
                        row: event.row.clone().into_iter().map(Into::into).collect(),
                    },
                    &Control,
                )?;
                let mut changes = vec![];
                let mut polls = 0;
                while !aggregate.idle() {
                    polls += 1;
                    assert!(polls < 1000000);
                    if let Some(c) = aggregate.next(&Control)? {
                        let key = c.row.iter().map(Value::key).collect::<Vec<_>>();
                        let positive = matches!(c.op, RowOp::Insert | RowOp::UpdateAfter);
                        let n = materialized.get(&key).map_or(0, |(_, n)| *n);
                        let next = if positive {
                            n.checked_add(1)
                        } else {
                            n.checked_sub(1)
                        }
                        .ok_or("invalid aggregate result multiplicity")?;
                        if next == 0 {
                            materialized.remove(&key);
                        } else {
                            materialized.insert(key, (c.row.clone(), next));
                        }
                        changes.push(serde_json::json!({"op":format!("{:?}",c.op),"row":c.row.iter().map(v1::Value::from).collect::<Vec<_>>()}));
                    }
                }
                let rows = materialized
                    .values()
                    .flat_map(|(r, n)| std::iter::repeat_n(r, *n as usize))
                    .map(|r| {
                        r.iter()
                            .map(|v| {
                                if v.is_null() {
                                    None
                                } else {
                                    Some(scalar::format_value(v))
                                }
                            })
                            .collect::<Vec<_>>()
                    })
                    .collect::<Vec<_>>();
                let snapshot = aggregate.snapshot(&dir, i as u64, &Control)?;
                checks.push(serde_json::json!({"id":case.id,"prefix":i+1,"initial_backend":format!("{initial:?}"),"schema":schema,"rows":rows,"changes":changes,"snapshot":snapshot}));
                drop(aggregate);
                config.state.backend = if config.state.backend == StateBackend::Memory {
                    StateBackend::Disk
                } else {
                    StateBackend::Memory
                };
                aggregate = RetractAggregate::open(
                    spec.clone(),
                    &config,
                    Some(&dir),
                    Some(&snapshot),
                    &Control,
                )?;
            }
        }
    }
    std::fs::write(
        &args[3],
        serde_json::to_vec_pretty(&serde_json::json!({"checks":checks}))?,
    )?;
    Ok(())
}

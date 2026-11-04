//! Fixed-reference driver for relation graphs; it does not enable SQL admission.
use lume_application::*;
use lume_core::*;
use lume_engine::{change_graph::ChangeGraphRuntime, scalar, wire::v1};
use lume_sql::FlinkSqlFrontend;
use serde::Deserialize;
use std::{collections::BTreeMap, path::Path};
#[derive(Deserialize)]
struct Event {
    table: String,
    op: String,
    row: Vec<Option<i64>>,
}
#[derive(Deserialize)]
struct Case {
    id: String,
    query: String,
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
            let mut session = Session::default();
            session.config.mode = ExecutionMode::Batch;
            let ddl=["a","b","c"].iter().map(|name|format!("CREATE TABLE {name}(k BIGINT,v BIGINT) WITH ('connector'='filesystem','path'='/component/{name}','format'='json');")).collect::<String>();
            let mut plan = None;
            for stmt in FlinkSqlFrontend.parse(&(ddl + &case.query))? {
                if let Prepared::Plan(p) = session.prepare(stmt)? {
                    plan = Some(p);
                }
            }
            let plan = plan.ok_or("missing relation plan")?;
            let graph = ChangeGraph::compile(&plan, ChangelogMode::Retract)?;
            let schema=graph.nodes[graph.root].schema.iter().map(|f|serde_json::json!({"name":f.name,"type":f.data_type.to_string(),"nullable":f.nullable})).collect::<Vec<_>>();
            let mut config = SessionConfig::default();
            config.state.backend = initial;
            let dir = root.join(format!("{}-{initial:?}", case.id));
            std::fs::create_dir_all(&dir)?;
            let mut runtime =
                ChangeGraphRuntime::open(graph.clone(), &config, Some(&dir), None, &Control)?;
            let mut materialized: BTreeMap<Vec<String>, (Vec<Value>, u64)> = BTreeMap::new();
            for (i, event) in case.events.iter().enumerate() {
                let ports=graph.ports.iter().enumerate().filter_map(|(i,p)|matches!(&p.source,SourcePlan::Table(t) if t.name.eq_ignore_ascii_case(&event.table)).then_some(i)).collect::<Vec<_>>();
                let op = match event.op.as_str() {
                    "insert" => RowOp::Insert,
                    "delete" => RowOp::Delete,
                    "before" => RowOp::UpdateBefore,
                    "after" => RowOp::UpdateAfter,
                    _ => return Err("unknown change kind".into()),
                };
                let mut changes = vec![];
                for port in ports {
                    let sequence = runtime.port_cuts()[port].sequence + 1;
                    runtime.push(
                        port,
                        sequence,
                        Change {
                            op,
                            row: event
                                .row
                                .iter()
                                .map(|n| n.map_or(Value::Null, Value::Int))
                                .collect(),
                        },
                        &Control,
                    )?;
                    let mut polls = 0;
                    while !runtime.idle() {
                        polls += 1;
                        assert!(polls < 1000000);
                        if let Some(c) = runtime.next(&Control)? {
                            let key = c.row.iter().map(Value::key).collect::<Vec<_>>();
                            let old = materialized.get(&key).map_or(0, |(_, n)| *n);
                            let next = if c.op.is_add() {
                                old.checked_add(1)
                            } else {
                                old.checked_sub(1)
                            }
                            .ok_or("invalid result retraction")?;
                            if next == 0 {
                                materialized.remove(&key);
                            } else {
                                materialized.insert(key, (c.row.clone(), next));
                            }
                            changes.push(serde_json::json!({"op":format!("{:?}",c.op),"row":c.row.iter().map(v1::Value::from).collect::<Vec<_>>()}));
                        }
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
                let snapshot = runtime.snapshot(&dir, i as u64, &Control)?;
                checks.push(serde_json::json!({"id":case.id,"prefix":i+1,"initial_backend":format!("{initial:?}"),"rows":rows,"schema":schema,"changes":changes,"snapshot":snapshot}));
                drop(runtime);
                config.state.backend = if config.state.backend == StateBackend::Memory {
                    StateBackend::Disk
                } else {
                    StateBackend::Memory
                };
                runtime = ChangeGraphRuntime::open(
                    graph.clone(),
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

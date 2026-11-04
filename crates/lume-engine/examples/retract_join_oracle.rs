//! Component acceptance driver. It deliberately does not enable outer SQL plans.
use lume_application::*;
use lume_core::*;
use lume_engine::retract_join::{JoinSpec, RetractJoin};
use serde::Deserialize;
use std::{collections::BTreeMap, path::Path};
#[derive(Deserialize)]
struct Event {
    side: usize,
    op: String,
    row: Vec<Option<i64>>,
}
#[derive(Deserialize)]
struct Case {
    id: String,
    kind: String,
    residual: bool,
    events: Vec<Event>,
}
struct Control;
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
}
fn schema(prefix: &str) -> Schema {
    ["k", "n"]
        .into_iter()
        .map(|n| Field {
            name: format!("{prefix}.{n}"),
            data_type: LogicalType::Int64,
            nullable: true,
            computed: None,
        })
        .collect()
}
fn compare(a: usize, op: BinaryOp, b: usize) -> Expr {
    Expr::Binary {
        left: Box::new(Expr::InputRef(a)),
        op,
        right: Box::new(Expr::InputRef(b)),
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
            let kind = match case.kind.as_str() {
                "inner" => JoinKind::Inner,
                "left" => JoinKind::Left,
                "right" => JoinKind::Right,
                "full" => JoinKind::Full,
                "cross" => JoinKind::Cross,
                _ => return Err("unknown Join kind".into()),
            };
            let condition = if kind == JoinKind::Cross {
                None
            } else if case.residual {
                Some(Expr::Binary {
                    left: Box::new(compare(0, BinaryOp::Eq, 2)),
                    op: BinaryOp::And,
                    right: Box::new(compare(1, BinaryOp::Lt, 3)),
                })
            } else {
                Some(compare(0, BinaryOp::Eq, 2))
            };
            let spec = JoinSpec {
                left: schema("a"),
                right: schema("b"),
                kind,
                condition,
            };
            let mut config = SessionConfig::default();
            config.state.backend = initial;
            let dir = root.join(format!("{}-{initial:?}", case.id));
            std::fs::create_dir_all(&dir)?;
            let mut join = RetractJoin::open(spec.clone(), &config, Some(&dir), None, &Control)?;
            let mut materialized: BTreeMap<Vec<Option<i64>>, u64> = BTreeMap::new();
            for (i, event) in case.events.iter().enumerate() {
                let side = match event.side {
                    0 => JoinSide::Left,
                    1 => JoinSide::Right,
                    _ => return Err("unknown input side".into()),
                };
                let op = match event.op.as_str() {
                    "insert" => RowOp::Insert,
                    "delete" => RowOp::Delete,
                    "before" => RowOp::UpdateBefore,
                    "after" => RowOp::UpdateAfter,
                    _ => return Err("unknown RowOp".into()),
                };
                join.push(
                    side,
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
                let mut changes = vec![];
                let mut polls = 0;
                while !join.idle() {
                    polls += 1;
                    assert!(polls < 1000000);
                    if let Some(c) = join.next(&Control)? {
                        let row = c
                            .row
                            .into_iter()
                            .map(|v| match v {
                                Value::Null => Ok(None),
                                Value::Int(n) => Ok(Some(n)),
                                _ => Err("unexpected result type"),
                            })
                            .collect::<std::result::Result<Vec<_>, _>>()?;
                        let positive = matches!(c.op, RowOp::Insert | RowOp::UpdateAfter);
                        let old = materialized.get(&row).copied().unwrap_or(0);
                        let next = if positive {
                            old.checked_add(1)
                        } else {
                            old.checked_sub(1)
                        }
                        .ok_or("invalid output multiplicity")?;
                        if next == 0 {
                            materialized.remove(&row);
                        } else {
                            materialized.insert(row.clone(), next);
                        }
                        changes.push(serde_json::json!({"insert":positive,"row":row}));
                    }
                }
                let rows = materialized
                    .iter()
                    .flat_map(|(r, n)| std::iter::repeat_n(r.clone(), *n as usize))
                    .collect::<Vec<_>>();
                assert_eq!(rows.len() as u64, join.live_output());
                let snapshot = join.snapshot(&dir, i as u64, &Control)?;
                checks.push(serde_json::json!({"id":case.id,"prefix":i+1,"initial_backend":format!("{initial:?}"),"rows":rows,"changes":changes,"snapshot":snapshot,"counts":join.counts()}));
                drop(join);
                config.state.backend = if config.state.backend == StateBackend::Memory {
                    StateBackend::Disk
                } else {
                    StateBackend::Memory
                };
                join = RetractJoin::open(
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

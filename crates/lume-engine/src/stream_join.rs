//! Incremental append joins with paged keyed state and resumable output work.
//! A poll never materializes a Cartesian product or checkpoints pending work.
use crate::{columnar::arrow_error, scalar::eval, state, state_row::validate_row, wire::v1};
use lume_application::*;
use lume_core::*;
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JoinSnapshot {
    pub version: u32,
    pub produced: u64,
    pub counts: Vec<[u64; 2]>,
    pub outputs: Vec<u64>,
    pub state: state::StateSnapshot,
}
#[derive(Clone)]
enum Work {
    Row {
        node: usize,
        row: Vec<Value>,
    },
    Probe {
        node: usize,
        side: usize,
        row: Vec<Value>,
        prefix: Vec<u8>,
        after: Option<Vec<u8>>,
    },
}
pub struct JoinState {
    graph: JoinFlow,
    parents: Vec<Option<(usize, usize)>>,
    store: Box<dyn KeyValueState>,
    counts: Vec<[u64; 2]>,
    outputs: Vec<u64>,
    pub produced: u64,
    work: Vec<Work>,
    budget: usize,
}
fn row_bytes(row: &[Value]) -> usize {
    row.iter()
        .map(|v| match v {
            Value::String(s) => s.len() + 32,
            _ => 32,
        })
        .sum()
}
fn prefix(node: usize, side: usize, keys: &[(usize, usize)], row: &[Value]) -> Vec<u8> {
    let mut p = vec![b'J'];
    p.extend((node as u16).to_be_bytes());
    p.push(side as u8);
    let mut key = String::new();
    for pair in keys {
        let value = &row[if side == 0 { pair.0 } else { pair.1 }];
        let part = if matches!(value,Value::Float(v) if *v==0.0) {
            Value::Float(0.0).key()
        } else {
            value.key()
        };
        key.push_str(&format!("{}:{part};", part.len()));
    }
    p.extend((key.len() as u32).to_be_bytes());
    p.extend(key.as_bytes());
    p
}
fn decode(bytes: &[u8]) -> Result<Vec<Value>> {
    let wire: Vec<v1::Value> = serde_json::from_slice(bytes).map_err(arrow_error)?;
    Ok(wire.into_iter().map(Into::into).collect())
}
impl JoinState {
    pub fn open(
        graph: JoinFlow,
        config: &SessionConfig,
        working: Option<&Path>,
        restore: Option<&JoinSnapshot>,
        control: &dyn ExecutionControl,
    ) -> Result<Self> {
        let budget = (config.memory_limit_bytes / 3).max(65536);
        let mut c = config.clone();
        c.memory_limit_bytes = budget;
        c.state.cache_bytes = c.state.cache_bytes.min(budget / 2);
        let store: Box<dyn KeyValueState> = match c.state.backend {
            StateBackend::Memory => Box::new(crate::state_memory::Memory::new(budget)),
            StateBackend::Disk => Box::new(state::DiskState::open(&c, working)?),
        };
        let mut parents = vec![None; graph.nodes.len()];
        for (id, node) in graph.nodes.iter().enumerate() {
            let children = match &node.op {
                JoinFlowOp::Source { .. } => vec![],
                JoinFlowOp::Map { input, .. } => vec![*input],
                JoinFlowOp::Union { left, right } | JoinFlowOp::Join { left, right, .. } => {
                    vec![*left, *right]
                }
            };
            for (side, child) in children.into_iter().enumerate() {
                if child >= id || parents[child].replace((id, side)).is_some() {
                    return Err(Error::validation("invalid streaming Join flow graph"));
                }
            }
        }
        let mut state = Self {
            counts: vec![[0, 0]; graph.nodes.len()],
            outputs: vec![0; graph.nodes.len()],
            graph,
            parents,
            store,
            produced: 0,
            work: vec![],
            budget,
        };
        if let Some(saved) = restore {
            if saved.version != 1
                || saved.counts.len() != state.counts.len()
                || saved.outputs.len() != state.outputs.len()
            {
                return Err(Error::validation("stream Join state topology mismatch"));
            }
            state.counts = saved.counts.clone();
            state.outputs = saved.outputs.clone();
            state.produced = saved.produced;
            state::import(state.store.as_mut(), &saved.state, budget / 8, control)?;
            state.validate(control)?;
        }
        Ok(state)
    }
    fn validate(&mut self, control: &dyn ExecutionControl) -> Result<()> {
        let mut found = vec![[0u64; 2]; self.counts.len()];
        let mut after = None;
        loop {
            if control.cancelled() {
                return Err(Error::new(
                    ErrorCode::Cancelled,
                    "stream Join state validation cancelled",
                ));
            }
            let page = self
                .store
                .scan(&[], after.as_deref(), 128, self.budget / 2)?;
            for entry in page.entries {
                let k = &entry.key;
                if k.len() < 16 || k[0] != b'J' {
                    return Err(Error::validation("invalid stream Join state key"));
                }
                let node = usize::from(u16::from_be_bytes([k[1], k[2]]));
                let side = usize::from(k[3]);
                let Some(JoinFlowNode {
                    op:
                        JoinFlowOp::Join {
                            left, right, keys, ..
                        },
                    ..
                }) = self.graph.nodes.get(node)
                else {
                    return Err(Error::validation("state row has no Join owner"));
                };
                if side > 1 {
                    return Err(Error::validation("invalid stream Join side"));
                }
                let row = decode(&entry.value)?;
                let schema = &self.graph.nodes[if side == 0 { *left } else { *right }].schema;
                validate_row(&row, schema)?;
                let prefix = prefix(node, side, keys, &row);
                if k.len() != prefix.len() + 8 || !k.starts_with(&prefix) {
                    return Err(Error::validation(
                        "stream Join row key disagrees with values",
                    ));
                }
                let sequence = u64::from_be_bytes(k[k.len() - 8..].try_into().unwrap());
                if sequence == 0 || sequence > self.counts[node][side] {
                    return Err(Error::validation(
                        "stream Join row sequence exceeds its cut",
                    ));
                }
                found[node][side] += 1;
            }
            after = page.continuation;
            if after.is_none() {
                break;
            }
        }
        if found != self.counts {
            return Err(Error::validation(
                "stream Join table counts disagree with cut",
            ));
        }
        Ok(())
    }
    pub fn idle(&self) -> bool {
        self.work.is_empty()
    }
    pub fn feed(&mut self, leaf: usize, rows: Vec<Vec<Value>>) -> Result<()> {
        if !self.idle() {
            return Err(Error::validation(
                "stream Join cannot advance a Source with pending output",
            ));
        }
        let node = *self
            .graph
            .leaves
            .get(leaf)
            .ok_or_else(|| Error::validation("unknown stream Join Source"))?;
        let bytes: usize = rows.iter().map(|r| row_bytes(r) + 64).sum();
        if bytes > self.budget {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "stream Join input exceeds work budget",
            ));
        }
        self.work = rows
            .into_iter()
            .rev()
            .map(|row| Work::Row { node, row })
            .collect();
        Ok(())
    }
    fn forward(&mut self, node: usize, row: Vec<Value>) -> Result<Option<Vec<Value>>> {
        let Some((parent, side)) = self.parents[node] else {
            self.produced = self
                .produced
                .checked_add(1)
                .ok_or_else(|| Error::validation("stream Join output cursor overflow"))?;
            return Ok(Some(row));
        };
        match self.graph.nodes[parent].op.clone() {
            JoinFlowOp::Source { .. } => unreachable!(),
            JoinFlowOp::Union { .. } => self.work.push(Work::Row { node: parent, row }),
            JoinFlowOp::Map { transform, .. } => {
                if transform
                    .filter
                    .as_ref()
                    .map(|e| eval(e, &row))
                    .transpose()?
                    .is_some_and(|v| v != Value::Boolean(true))
                {
                    return Ok(None);
                }
                let projected = transform
                    .projection
                    .iter()
                    .map(|p| eval(&p.expr, &row))
                    .collect::<Result<Vec<_>>>()?;
                let mut row: Vec<Value> = transform
                    .columns
                    .iter()
                    .map(|i| projected[*i].clone())
                    .collect();
                // Match the typed Arrow boundary of the bounded kernel: SQL
                // INT arithmetic narrows to 32 bits before downstream operators.
                for (value, field) in row.iter_mut().zip(&transform.schema) {
                    if field.data_type == LogicalType::Int32
                        && let Value::Int(n) = value
                    {
                        *n = i64::from(*n as i32);
                    }
                }
                validate_row(&row, &transform.schema)?;
                self.work.push(Work::Row { node: parent, row });
            }
            JoinFlowOp::Join { keys, .. } => {
                let next = self.counts[parent][side]
                    .checked_add(1)
                    .ok_or_else(|| Error::validation("stream Join input cursor overflow"))?;
                let mut key = prefix(parent, side, &keys, &row);
                key.extend(next.to_be_bytes());
                let bytes =
                    serde_json::to_vec(&row.iter().map(v1::Value::from).collect::<Vec<_>>())
                        .map_err(arrow_error)?;
                self.store.put(&key, &bytes)?;
                self.counts[parent][side] = next;
                if keys
                    .iter()
                    .any(|(l, r)| row[if side == 0 { *l } else { *r }].is_null())
                {
                    return Ok(None);
                }
                // Match the other side's key using this side's value positions.
                let mut p = prefix(parent, side, &keys, &row);
                p[3] = (1 - side) as u8;
                self.work.push(Work::Probe {
                    node: parent,
                    side,
                    row,
                    prefix: p,
                    after: None,
                });
            }
        }
        Ok(None)
    }
    pub fn next(&mut self, control: &dyn ExecutionControl) -> Result<Option<Vec<Value>>> {
        for _ in 0..256 {
            let Some(work) = self.work.pop() else {
                self.store.finish_batch()?;
                return Ok(None);
            };
            if control.cancelled() {
                return Err(Error::new(ErrorCode::Cancelled, "stream Join cancelled"));
            }
            match work {
                Work::Row { node, row } => {
                    if matches!(self.graph.nodes[node].op, JoinFlowOp::Join { .. }) {
                        self.outputs[node] =
                            self.outputs[node].checked_add(1).ok_or_else(|| {
                                Error::validation("stream Join matched output count overflow")
                            })?;
                    }
                    if let Some(row) = self.forward(node, row)? {
                        return Ok(Some(row));
                    }
                }
                Work::Probe {
                    node,
                    side,
                    row,
                    prefix,
                    after,
                } => {
                    let page = self
                        .store
                        .scan(&prefix, after.as_deref(), 1, self.budget / 4)?;
                    if let Some(entry) = page.entries.into_iter().next() {
                        let partner = decode(&entry.value)?;
                        self.work.push(Work::Probe {
                            node,
                            side,
                            row: row.clone(),
                            prefix,
                            after: Some(entry.key),
                        });
                        let combined = if side == 0 {
                            row.into_iter().chain(partner).collect::<Vec<_>>()
                        } else {
                            partner.into_iter().chain(row).collect::<Vec<_>>()
                        };
                        if row_bytes(&combined) > self.budget / 4 {
                            return Err(Error::new(
                                ErrorCode::ResourceExhausted,
                                "stream Join result row exceeds work budget",
                            ));
                        }
                        let JoinFlowOp::Join { condition, .. } = &self.graph.nodes[node].op else {
                            unreachable!()
                        };
                        if condition
                            .as_ref()
                            .map(|e| eval(e, &combined))
                            .transpose()?
                            .is_none_or(|v| v == Value::Boolean(true))
                        {
                            self.work.push(Work::Row {
                                node,
                                row: combined,
                            });
                        }
                    }
                }
            }
        }
        self.store.finish_batch()?;
        Ok(None)
    }
    pub fn snapshot(
        &mut self,
        directory: &Path,
        id: u64,
        control: &dyn ExecutionControl,
    ) -> Result<JoinSnapshot> {
        if !self.idle() {
            return Err(Error::validation(
                "stream Join snapshot contains pending matches",
            ));
        }
        Ok(JoinSnapshot {
            version: 1,
            produced: self.produced,
            counts: self.counts.clone(),
            outputs: self.outputs.clone(),
            state: state::export(self.store.as_mut(), directory, id, self.budget / 2, control)?,
        })
    }
    pub fn progress(&self, finished: bool) -> Vec<JoinProgress> {
        self.graph
            .nodes
            .iter()
            .enumerate()
            .filter_map(|(id, n)| {
                if let JoinFlowOp::Join {
                    keys, condition, ..
                } = &n.op
                {
                    Some(JoinProgress {
                        path: format!("stream/join/{id}"),
                        kind: if condition.is_some() {
                            "inner".into()
                        } else {
                            "cross".into()
                        },
                        phase: if finished {
                            "finished".into()
                        } else {
                            "streaming".into()
                        },
                        algorithm: if keys.is_empty() {
                            "incremental_loop".into()
                        } else {
                            "incremental_hash".into()
                        },
                        left_rows: self.counts[id][0],
                        right_rows: self.counts[id][1],
                        output_rows: self.outputs[id],
                        ..Default::default()
                    })
                } else {
                    None
                }
            })
            .collect()
    }
    pub fn stats(&self) -> Result<StateStats> {
        self.store.stats()
    }
}

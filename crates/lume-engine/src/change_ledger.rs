//! Source change multiset ledger; scalar filters cannot hide invalid retractions.
use crate::{columnar::arrow_error, state, state_memory::Memory, wire::v1};
use lume_application::*;
use lume_core::*;
use serde::{Deserialize, Serialize};
use std::path::Path;
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Row {
    count: u64,
    values: Vec<v1::Value>,
}
pub(crate) struct Ledger {
    store: Box<dyn KeyValueState>,
    budget: usize,
}
fn exact_key(row: &[Value]) -> Result<Vec<u8>> {
    serde_json::to_vec(&row.iter().map(v1::Value::from).collect::<Vec<_>>()).map_err(arrow_error)
}
impl Ledger {
    pub fn open(
        config: &SessionConfig,
        budget: usize,
        working: Option<&Path>,
        saved: Option<&state::StateSnapshot>,
        control: &dyn ExecutionControl,
    ) -> Result<Self> {
        let mut c = config.clone();
        c.memory_limit_bytes = budget;
        c.state.cache_bytes = c.state.cache_bytes.min(budget / 2);
        let store: Box<dyn KeyValueState> = match c.state.backend {
            StateBackend::Memory => Box::new(Memory::new(budget)),
            StateBackend::Disk => Box::new(state::DiskState::open(&c, working)?),
        };
        let mut result = Self { store, budget };
        if let Some(saved) = saved {
            state::import(result.store.as_mut(), saved, budget / 8, control)?;
        }
        Ok(result)
    }
    pub fn push(
        &mut self,
        port: usize,
        c: &Change,
        control: &dyn ExecutionControl,
    ) -> Result<Change> {
        let prefix = vec![b'L', port as u8];
        let mut key = prefix.clone();
        key.extend(exact_key(&c.row)?);
        let mut old = self
            .store
            .get(&key)?
            .map(|b| serde_json::from_slice::<Row>(&b).map_err(arrow_error))
            .transpose()?;
        // Exact signed-zero payloads remain independent records. Only when no
        // exact before-image exists may SQL-equivalent zero select a live row.
        if !c.op.is_add()
            && old.is_none()
            && c.row
                .iter()
                .any(|v| matches!(v, Value::Float(n) if *n==0.0))
        {
            let mut after = None;
            loop {
                if control.cancelled() {
                    return Err(Error::new(
                        ErrorCode::Cancelled,
                        "source ledger retraction cancelled",
                    ));
                }
                let page = self
                    .store
                    .scan(&prefix, after.as_deref(), 1, self.budget / 4)?;
                let Some(entry) = page.entries.into_iter().next() else {
                    break;
                };
                after = Some(entry.key.clone());
                let record: Row = serde_json::from_slice(&entry.value).map_err(arrow_error)?;
                let row = record
                    .values
                    .iter()
                    .cloned()
                    .map(Into::into)
                    .collect::<Vec<Value>>();
                if row == c.row {
                    key = entry.key;
                    old = Some(record);
                    break;
                }
            }
        }
        let values = if c.op.is_add() {
            c.row.clone()
        } else {
            old.as_ref().map_or_else(
                || c.row.clone(),
                |r| r.values.iter().cloned().map(Into::into).collect(),
            )
        };
        let n = old.as_ref().map_or(0, |r| r.count);
        let next = if c.op.is_add() {
            n.checked_add(1)
        } else {
            n.checked_sub(1)
        }
        .ok_or_else(|| {
            Error::validation("source port retracts an absent row or overflows its count")
        })?;
        if next == 0 {
            self.store.remove(&key)?;
        } else {
            let row = Row {
                count: next,
                values: old.map_or_else(
                    || values.iter().map(v1::Value::from).collect(),
                    |r| r.values,
                ),
            };
            let bytes = serde_json::to_vec(&row).map_err(arrow_error)?;
            if key.len() + bytes.len() > self.budget / 8 {
                return Err(Error::new(
                    ErrorCode::ResourceExhausted,
                    "source change ledger row exceeds budget",
                ));
            }
            self.store.put(&key, &bytes)?;
        }
        Ok(Change {
            op: c.op,
            row: values,
        })
    }
    pub fn scan(
        &mut self,
        mut emit: impl FnMut(usize, &[Value], u64) -> Result<()>,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        let mut after = None;
        loop {
            if control.cancelled() {
                return Err(Error::new(
                    ErrorCode::Cancelled,
                    "source ledger scan cancelled",
                ));
            }
            let page = self.store.scan(&[], after.as_deref(), 1, self.budget / 4)?;
            let Some(entry) = page.entries.into_iter().next() else {
                break;
            };
            after = Some(entry.key.clone());
            if entry.key.len() < 2 || entry.key[0] != b'L' {
                return Err(Error::validation("unknown source ledger namespace"));
            }
            let row: Row = serde_json::from_slice(&entry.value).map_err(arrow_error)?;
            let values = row
                .values
                .into_iter()
                .map(Into::into)
                .collect::<Vec<Value>>();
            if row.count == 0 || entry.key[2..] != exact_key(&values)? {
                return Err(Error::validation(
                    "source ledger row identity/count mismatch",
                ));
            }
            emit(entry.key[1] as usize, &values, row.count)?;
        }
        Ok(())
    }
    pub fn snapshot(
        &mut self,
        path: &Path,
        id: u64,
        control: &dyn ExecutionControl,
    ) -> Result<state::StateSnapshot> {
        state::export(self.store.as_mut(), path, id, self.budget / 2, control)
    }
    pub fn stats(&self) -> Result<StateStats> {
        self.store.stats()
    }
}

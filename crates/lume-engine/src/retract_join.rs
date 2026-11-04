//! Paged binary Join kernel with retractable multisets and outer NULL rows.
//! This adapter has its own snapshot contract; Plan8/CPF12 remain append-only.
use crate::{
    columnar::arrow_error, scalar::eval, state, state_memory::Memory, state_row::validate_row,
    wire::v1,
};
use lume_application::*;
use lume_core::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::VecDeque, path::Path};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetractJoinSnapshot {
    pub version: u32,
    pub spec_sha256: String,
    /// Live records, with duplicates retained as independent associations.
    pub counts: [u64; 2],
    /// Monotonic insertion ordinals; deletion never reuses a record identity.
    pub sequences: [u64; 2],
    pub emitted: u64,
    pub live_output: u64,
    pub state: state::StateSnapshot,
}
#[derive(Clone, Debug)]
pub struct JoinSpec {
    pub left: Schema,
    pub right: Schema,
    pub kind: JoinKind,
    pub condition: Option<Expr>,
}
impl JoinSpec {
    fn schema(&self, side: JoinSide) -> &Schema {
        if side == JoinSide::Left {
            &self.left
        } else {
            &self.right
        }
    }
    fn digest(&self) -> Result<String> {
        let bytes = serde_json::to_vec(&(
            self.left.iter().map(v1::Field::from).collect::<Vec<_>>(),
            self.right.iter().map(v1::Field::from).collect::<Vec<_>>(),
            match self.kind {
                JoinKind::Inner => "inner",
                JoinKind::Left => "left",
                JoinKind::Right => "right",
                JoinKind::Full => "full",
                JoinKind::Cross => "cross",
            },
            self.condition.as_ref().map(v1::Expr::from),
        ))
        .map_err(arrow_error)?;
        Ok(format!("{:x}", Sha256::digest(bytes)))
    }
    fn validate(&self) -> Result<()> {
        if self.left.len() + self.right.len() > 4096 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "Join schema exceeds width limit",
            ));
        }
        if self.kind == JoinKind::Cross && self.condition.is_some() {
            return Err(Error::validation("CROSS Join cannot carry an ON predicate"));
        }
        if let Some(expr) = &self.condition {
            let schema = self.left.iter().chain(&self.right).cloned().collect();
            if expr.aggregate() || lume_application::infer(expr, &schema)? != LogicalType::Boolean {
                return Err(Error::validation(
                    "Join ON requires a bound scalar BOOLEAN predicate",
                ));
            }
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    row: Vec<v1::Value>,
    matches: u64,
}
impl Record {
    fn values(&self) -> Vec<Value> {
        self.row.clone().into_iter().map(Into::into).collect()
    }
}
struct Probe {
    side: JoinSide,
    insert: bool,
    key: Vec<u8>,
    row: Vec<Value>,
    matches: u64,
    initially_unmatched: bool,
    prefix: Vec<u8>,
    after: Option<Vec<u8>>,
    skip: bool,
}
pub struct RetractJoin {
    spec: JoinSpec,
    keys: Vec<(usize, usize)>,
    store: Box<dyn KeyValueState>,
    counts: [u64; 2],
    sequences: [u64; 2],
    emitted: u64,
    live_output: u64,
    probe: Option<Probe>,
    ready: VecDeque<Change>,
    budget: usize,
    failed: bool,
}
fn cancelled(control: &dyn ExecutionControl) -> Result<()> {
    if control.cancelled() {
        Err(Error::new(
            ErrorCode::Cancelled,
            "retractable Join cancelled",
        ))
    } else {
        Ok(())
    }
}
fn row_bytes(row: &[Value]) -> usize {
    row.iter()
        .map(|v| match v {
            Value::String(s) => s.len() + 32,
            _ => 32,
        })
        .sum()
}
fn decode(bytes: &[u8]) -> Result<Record> {
    serde_json::from_slice(bytes).map_err(arrow_error)
}
impl RetractJoin {
    pub fn open(
        spec: JoinSpec,
        config: &SessionConfig,
        working: Option<&Path>,
        saved: Option<&RetractJoinSnapshot>,
        control: &dyn ExecutionControl,
    ) -> Result<Self> {
        spec.validate()?;
        cancelled(control)?;
        let budget = config.memory_limit_bytes / 3;
        if budget < 262144 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "retractable Join requires at least 768 KiB task memory",
            ));
        }
        let mut config = config.clone();
        config.memory_limit_bytes = budget;
        config.state.cache_bytes = config.state.cache_bytes.min(budget / 2);
        let store: Box<dyn KeyValueState> = match config.state.backend {
            StateBackend::Memory => Box::new(Memory::new(budget)),
            StateBackend::Disk => Box::new(state::DiskState::open(&config, working)?),
        };
        let keys = lume_core::join_equi_keys(spec.condition.as_ref(), &spec.left, &spec.right);
        let mut result = Self {
            spec,
            keys,
            store,
            counts: [0; 2],
            sequences: [0; 2],
            emitted: 0,
            live_output: 0,
            probe: None,
            ready: VecDeque::new(),
            budget,
            failed: false,
        };
        if let Some(saved) = saved {
            if saved.version != 1
                || saved.spec_sha256 != result.spec.digest()?
                || saved
                    .counts
                    .iter()
                    .zip(saved.sequences)
                    .any(|(n, seq)| *n > seq)
                || saved.counts[0].checked_add(saved.counts[1]) != Some(saved.state.entries)
            {
                return Err(Error::validation(
                    "invalid retractable Join snapshot profile/counts",
                ));
            }
            result.counts = saved.counts;
            result.sequences = saved.sequences;
            result.emitted = saved.emitted;
            result.live_output = saved.live_output;
            state::import(result.store.as_mut(), &saved.state, budget / 8, control)?;
            result.validate_state(control)?;
        }
        Ok(result)
    }
    pub fn idle(&self) -> bool {
        !self.failed && self.probe.is_none() && self.ready.is_empty()
    }
    pub fn counts(&self) -> [u64; 2] {
        self.counts
    }
    pub fn emitted(&self) -> u64 {
        self.emitted
    }
    pub fn live_output(&self) -> u64 {
        self.live_output
    }
    pub fn stats(&self) -> Result<StateStats> {
        self.store.stats()
    }
    fn prefix(&self, side: JoinSide, row: &[Value]) -> Vec<u8> {
        let mut key = vec![b'R', side.index() as u8];
        let mut encoded = String::new();
        for &(l, r) in &self.keys {
            let value = &row[if side == JoinSide::Left { l } else { r }];
            let part = match value {
                Value::Float(v) if *v == 0.0 => Value::Float(0.0).key(),
                v => v.key(),
            };
            encoded.push_str(&format!("{}:{part};", part.len()));
        }
        key.extend((encoded.len() as u32).to_be_bytes());
        key.extend(encoded.as_bytes());
        key
    }
    fn opposite_prefix(&self, side: JoinSide, row: &[Value]) -> Vec<u8> {
        let mut key = self.prefix(side, row);
        key[1] = side.other().index() as u8;
        key
    }
    fn combined(&self, side: JoinSide, row: &[Value], partner: &[Value]) -> Vec<Value> {
        if side == JoinSide::Left {
            row.iter().chain(partner).cloned().collect()
        } else {
            partner.iter().chain(row).cloned().collect()
        }
    }
    fn null_row(&self, side: JoinSide, row: &[Value]) -> Vec<Value> {
        let nulls = vec![Value::Null; self.spec.schema(side.other()).len()];
        self.combined(side, row, &nulls)
    }
    fn matches(&self, side: JoinSide, row: &[Value], partner: &[Value]) -> Result<bool> {
        // SQL '=' never matches a NULL equi-key, including NULL = NULL.
        if self
            .keys
            .iter()
            .any(|&(l, r)| row[if side == JoinSide::Left { l } else { r }].is_null())
        {
            return Ok(false);
        }
        self.spec
            .condition
            .as_ref()
            .map(|e| eval(e, &self.combined(side, row, partner)))
            .transpose()
            .map(|v| v.is_none_or(|v| v == Value::Boolean(true)))
    }
    fn save(&mut self, key: &[u8], row: &[Value], matches: u64) -> Result<()> {
        let record = Record {
            row: row.iter().map(v1::Value::from).collect(),
            matches,
        };
        let bytes = serde_json::to_vec(&record).map_err(arrow_error)?;
        if bytes.len() + key.len() > self.budget / 8 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "retractable Join state row exceeds entry budget",
            ));
        }
        self.store.put(key, &bytes)
    }
    /// One complete input change is drained before accepting the next one.
    /// Errors poison this attempt: a partially applied change is never snapshotted.
    pub fn push(
        &mut self,
        side: JoinSide,
        change: Change,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        if !self.idle() {
            return Err(Error::validation(
                "retractable Join has pending or failed work",
            ));
        }
        let result = self.begin(side, change, control);
        if result.is_err() {
            self.failed = true;
        }
        result
    }
    fn begin(
        &mut self,
        side: JoinSide,
        mut change: Change,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        cancelled(control)?;
        validate_row(&change.row, self.spec.schema(side))?;
        if row_bytes(&change.row) > self.budget / 16 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "Join decoded row exceeds transition budget",
            ));
        }
        let insert = matches!(change.op, RowOp::Insert | RowOp::UpdateAfter);
        let index = side.index();
        let mut key = self.prefix(side, &change.row);
        let matches = if insert {
            let next = self.sequences[index]
                .checked_add(1)
                .ok_or_else(|| Error::validation("Join sequence overflow"))?;
            key.extend(next.to_be_bytes());
            self.save(&key, &change.row, 0)?;
            self.sequences[index] = next;
            self.counts[index] = self.counts[index]
                .checked_add(1)
                .ok_or_else(|| Error::validation("Join live input overflow"))?;
            0
        } else {
            let mut after = None;
            let mut fallback = None;
            let selected = loop {
                cancelled(control)?;
                let page = self
                    .store
                    .scan(&key, after.as_deref(), 1, self.budget / 4)?;
                let Some(entry) = page.entries.into_iter().next() else {
                    break fallback;
                };
                after = Some(entry.key.clone());
                let record = decode(&entry.value)?;
                let values = record.values();
                if same_row_payload(&values, &change.row) {
                    break Some((entry.key, record));
                }
                if fallback.is_none() && values == change.row {
                    fallback = Some((entry.key, record));
                }
            };
            let (selected, record) = selected.ok_or_else(|| {
                Error::validation("Join retracts a row absent from its input multiset")
            })?;
            key = selected;
            change.row = record.values();
            let matches = record.matches;
            self.counts[index] = self.counts[index]
                .checked_sub(1)
                .ok_or_else(|| Error::validation("Join live input underflow"))?;
            matches
        };
        let prefix = self.opposite_prefix(side, &change.row);
        let skip = self
            .keys
            .iter()
            .any(|&(l, r)| change.row[if side == JoinSide::Left { l } else { r }].is_null());
        self.probe = Some(Probe {
            side,
            insert,
            key,
            row: change.row,
            matches,
            initially_unmatched: matches == 0,
            prefix,
            after: None,
            skip,
        });
        Ok(())
    }
    fn enqueue(&mut self, insert: bool, row: Vec<Value>) -> Result<()> {
        if row_bytes(&row) > self.budget / 8 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "Join output row exceeds transition budget",
            ));
        }
        if self.ready.len() >= 2 {
            return Err(Error::validation(
                "Join output queue exceeds bounded transition",
            ));
        }
        self.live_output = if insert {
            self.live_output.checked_add(1)
        } else {
            self.live_output.checked_sub(1)
        }
        .ok_or_else(|| Error::validation("Join result cardinality underflow or overflow"))?;
        self.ready.push_back(Change {
            op: if insert { RowOp::Insert } else { RowOp::Delete },
            row,
        });
        Ok(())
    }
    /// At most 128 paged records per poll; None with !idle means yield, not EOF.
    pub fn next(&mut self, control: &dyn ExecutionControl) -> Result<Option<Change>> {
        if self.failed {
            return Err(Error::validation("retractable Join attempt has failed"));
        }
        let result = self.poll(control);
        if result.is_err() {
            self.failed = true;
        }
        result
    }
    fn poll(&mut self, control: &dyn ExecutionControl) -> Result<Option<Change>> {
        for _ in 0..128 {
            cancelled(control)?;
            if let Some(change) = self.ready.pop_front() {
                self.emitted = self
                    .emitted
                    .checked_add(1)
                    .ok_or_else(|| Error::validation("Join output cursor overflow"))?;
                return Ok(Some(change));
            }
            let Some(mut probe) = self.probe.take() else {
                self.store.finish_batch()?;
                return Ok(None);
            };
            let entry = if probe.skip {
                None
            } else {
                self.store
                    .scan(&probe.prefix, probe.after.as_deref(), 1, self.budget / 4)?
                    .entries
                    .into_iter()
                    .next()
            };
            if let Some(entry) = entry {
                probe.after = Some(entry.key.clone());
                let partner = decode(&entry.value)?;
                let values = partner.values();
                if self.matches(probe.side, &probe.row, &values)? {
                    let transition = JoinAssociation::change(
                        partner.matches,
                        probe.insert,
                        self.spec.kind.preserves(probe.side.other()),
                    )?;
                    if transition.null_delta < 0 {
                        self.enqueue(false, self.null_row(probe.side.other(), &values))?;
                    }
                    self.enqueue(probe.insert, self.combined(probe.side, &probe.row, &values))?;
                    if transition.null_delta > 0 {
                        self.enqueue(true, self.null_row(probe.side.other(), &values))?;
                    }
                    self.save(&entry.key, &values, transition.matches)?;
                    probe.matches =
                        JoinAssociation::change(probe.matches, probe.insert, false)?.matches;
                }
                self.probe = Some(probe);
            } else {
                if probe.insert {
                    self.save(&probe.key, &probe.row, probe.matches)?;
                    if probe.matches == 0 && self.spec.kind.preserves(probe.side) {
                        self.enqueue(true, self.null_row(probe.side, &probe.row))?;
                    }
                } else {
                    if probe.matches != 0 {
                        return Err(Error::validation(
                            "Join stored associations differ from matching partners",
                        ));
                    }
                    self.store.remove(&probe.key)?;
                    if probe.initially_unmatched && self.spec.kind.preserves(probe.side) {
                        self.enqueue(false, self.null_row(probe.side, &probe.row))?;
                    }
                }
            }
        }
        self.store.finish_batch()?;
        Ok(None)
    }
    pub fn snapshot(
        &mut self,
        path: &Path,
        id: u64,
        control: &dyn ExecutionControl,
    ) -> Result<RetractJoinSnapshot> {
        if !self.idle() {
            return Err(Error::validation(
                "retractable Join snapshot requires a complete input transition",
            ));
        }
        Ok(RetractJoinSnapshot {
            version: 1,
            spec_sha256: self.spec.digest()?,
            counts: self.counts,
            sequences: self.sequences,
            emitted: self.emitted,
            live_output: self.live_output,
            state: state::export(self.store.as_mut(), path, id, self.budget / 2, control)?,
        })
    }
    /// Audit live rows without materializing a whole side or Cartesian product.
    pub(crate) fn audit(
        &mut self,
        mut input: impl FnMut(JoinSide, &[Value], u64) -> Result<()>,
        mut output: impl FnMut(&[Value], u64) -> Result<()>,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        if !self.idle() {
            return Err(Error::validation("Join audit needs an idle component"));
        }
        let mut after = None;
        loop {
            cancelled(control)?;
            let page = self.store.scan(&[], after.as_deref(), 1, self.budget / 4)?;
            let Some(entry) = page.entries.into_iter().next() else {
                break;
            };
            after = Some(entry.key.clone());
            let side = match entry.key.get(1) {
                Some(0) => JoinSide::Left,
                Some(1) => JoinSide::Right,
                _ => return Err(Error::validation("invalid Join audit side")),
            };
            let record = decode(&entry.value)?;
            let row = record.values();
            input(side, &row, 1)?;
            if side == JoinSide::Left {
                let prefix = self.opposite_prefix(side, &row);
                let mut cursor = None;
                loop {
                    cancelled(control)?;
                    let page = self
                        .store
                        .scan(&prefix, cursor.as_deref(), 1, self.budget / 4)?;
                    let Some(partner) = page.entries.into_iter().next() else {
                        break;
                    };
                    cursor = Some(partner.key);
                    let values = decode(&partner.value)?.values();
                    if self.matches(side, &row, &values)? {
                        output(&self.combined(side, &row, &values), 1)?;
                    }
                }
            }
            if record.matches == 0 && self.spec.kind.preserves(side) {
                output(&self.null_row(side, &row), 1)?;
            }
        }
        Ok(())
    }
    fn validate_state(&mut self, control: &dyn ExecutionControl) -> Result<()> {
        let mut counts = [0u64; 2];
        let mut live = 0u64;
        let mut after = None;
        loop {
            cancelled(control)?;
            let page = self.store.scan(&[], after.as_deref(), 1, self.budget / 4)?;
            let Some(entry) = page.entries.into_iter().next() else {
                break;
            };
            after = Some(entry.key.clone());
            let side = match entry.key.get(..2) {
                Some([b'R', 0]) => JoinSide::Left,
                Some([b'R', 1]) => JoinSide::Right,
                _ => return Err(Error::validation("unknown retractable Join state owner")),
            };
            let record = decode(&entry.value)?;
            let values = record.values();
            validate_row(&values, self.spec.schema(side))?;
            if row_bytes(&values) > self.budget / 16 {
                return Err(Error::new(
                    ErrorCode::ResourceExhausted,
                    "Join restored row exceeds transition budget",
                ));
            }
            let prefix = self.prefix(side, &values);
            if entry.key.len() != prefix.len() + 8 || !entry.key.starts_with(&prefix) {
                return Err(Error::validation("Join state key disagrees with typed row"));
            }
            let ordinal = u64::from_be_bytes(entry.key[prefix.len()..].try_into().unwrap());
            if ordinal == 0 || ordinal > self.sequences[side.index()] {
                return Err(Error::validation(
                    "Join state ordinal exceeds its insertion history",
                ));
            }
            counts[side.index()] += 1;
            // Validate actual associations, not only a trusted cached count.
            let opposite = self.opposite_prefix(side, &values);
            let mut cursor = None;
            let mut matched = 0u64;
            loop {
                cancelled(control)?;
                let page = self
                    .store
                    .scan(&opposite, cursor.as_deref(), 1, self.budget / 4)?;
                let Some(partner) = page.entries.into_iter().next() else {
                    break;
                };
                cursor = Some(partner.key);
                let partner = decode(&partner.value)?.values();
                validate_row(&partner, self.spec.schema(side.other()))?;
                if self.matches(side, &values, &partner)? {
                    matched = matched
                        .checked_add(1)
                        .ok_or_else(|| Error::validation("Join association overflow"))?;
                }
            }
            if matched != record.matches {
                return Err(Error::validation(
                    "Join association count disagrees with actual partners",
                ));
            }
            let contribution = if side == JoinSide::Left { matched } else { 0 }
                + u64::from(matched == 0 && self.spec.kind.preserves(side));
            live = live
                .checked_add(contribution)
                .ok_or_else(|| Error::validation("Join result cardinality overflow"))?;
        }
        if counts != self.counts || live != self.live_output || self.emitted < live {
            return Err(Error::validation(
                "Join live input/output counters disagree with keyed state",
            ));
        }
        Ok(())
    }
}

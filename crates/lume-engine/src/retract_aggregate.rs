//! Retractable aggregate component. Row/value multiplicities are durable; a
//! bounded rescan computes the touched group's result, including DISTINCT/extrema.
use crate::{
    aggregate_expr::{aggregate_calls, replace},
    columnar::arrow_error,
    retract_aggregate_math::Accumulator,
    scalar::eval,
    state,
    state_memory::Memory,
    state_row::validate_row,
    wire::v1,
};
use lume_application::*;
use lume_core::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::VecDeque, path::Path};

#[derive(Clone, Debug)]
pub struct AggregateSpec {
    input: Schema,
    output: Schema,
    projection: Vec<NamedExpr>,
    groups: Vec<Expr>,
    filter: Option<Expr>,
    having: Option<Expr>,
}
impl AggregateSpec {
    pub fn from_plan(plan: &PhysicalPlan) -> Result<Self> {
        if !plan.aggregate
            || plan.window.is_some()
            || plan.distinct
            || !plan.order_by.is_empty()
            || plan.limit.is_some()
        {
            return Err(Error::unsupported(
                "retractable aggregate component requires a non-window aggregate without final ordering/limit/DISTINCT",
            ));
        }
        if plan.input_schema.len() > 4096
            || plan.projection.len() != plan.output_schema.len()
            || plan.group_by.len() > 64
        {
            return Err(Error::validation("invalid aggregate schema or group width"));
        }
        for group in &plan.group_by {
            if group.aggregate() {
                return Err(Error::validation(
                    "aggregate GROUP BY contains an aggregate call",
                ));
            }
            lume_application::infer(group, &plan.input_schema)?;
        }
        for (p, f) in plan.projection.iter().zip(&plan.output_schema) {
            lume_application::validate_grouped_expression(&p.expr, &plan.group_by)?;
            if lume_application::infer(&p.expr, &plan.input_schema)? != f.data_type {
                return Err(Error::validation("aggregate output type mismatch"));
            }
        }
        if let Some(e) = &plan.having {
            lume_application::validate_grouped_expression(e, &plan.group_by)?;
        }
        if plan.filter.as_ref().is_some_and(Expr::aggregate) {
            return Err(Error::validation(
                "aggregate WHERE contains an aggregate call",
            ));
        }
        for e in plan.filter.iter().chain(plan.having.iter()) {
            if lume_application::infer(e, &plan.input_schema)? != LogicalType::Boolean {
                return Err(Error::validation("aggregate filter must be BOOLEAN"));
            }
        }
        Ok(Self {
            input: plan.input_schema.clone(),
            output: plan.output_schema.clone(),
            projection: plan.projection.clone(),
            groups: plan.group_by.clone(),
            filter: plan.filter.clone(),
            having: plan.having.clone(),
        })
    }
    pub fn input_schema(&self) -> &Schema {
        &self.input
    }
    pub fn output_schema(&self) -> &Schema {
        &self.output
    }
    fn calls(&self) -> Result<Vec<Expr>> {
        let mut calls = vec![];
        for p in &self.projection {
            aggregate_calls(&p.expr, &mut calls);
        }
        if let Some(e) = &self.having {
            aggregate_calls(e, &mut calls);
        }
        if calls.len() > 128 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "too many aggregate calls",
            ));
        }
        Ok(calls)
    }
    fn digest(&self) -> Result<String> {
        let bytes = serde_json::to_vec(&(
            self.input.iter().map(v1::Field::from).collect::<Vec<_>>(),
            self.output.iter().map(v1::Field::from).collect::<Vec<_>>(),
            self.projection
                .iter()
                .map(v1::NamedExpr::from)
                .collect::<Vec<_>>(),
            self.groups.iter().map(v1::Expr::from).collect::<Vec<_>>(),
            self.filter.as_ref().map(v1::Expr::from),
            self.having.as_ref().map(v1::Expr::from),
        ))
        .map_err(arrow_error)?;
        Ok(format!("{:x}", Sha256::digest(bytes)))
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetractAggregateSnapshot {
    pub version: u32,
    pub spec_sha256: String,
    pub rows: u64,
    pub groups: u64,
    pub processed: u64,
    pub emitted: u64,
    pub state: state::StateSnapshot,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Group {
    rows: u64,
    representative: Vec<v1::Value>,
    previous: Option<Vec<v1::Value>>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Row {
    count: u64,
    row: Vec<v1::Value>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Member {
    count: u64,
    value: v1::Value,
}
struct Pending {
    key: Vec<u8>,
    group: Group,
    call: usize,
    after: Option<Vec<u8>>,
    values: Vec<Value>,
    acc: Accumulator,
}
pub struct RetractAggregate {
    row_key_version: u32,
    spec: AggregateSpec,
    calls: Vec<Expr>,
    store: Box<dyn KeyValueState>,
    rows: u64,
    groups: u64,
    processed: u64,
    emitted: u64,
    pending: Option<Pending>,
    ready: VecDeque<Change>,
    budget: usize,
    failed: bool,
}
fn cancelled(control: &dyn ExecutionControl) -> Result<()> {
    if control.cancelled() {
        Err(Error::new(
            ErrorCode::Cancelled,
            "retractable aggregate cancelled",
        ))
    } else {
        Ok(())
    }
}
fn values(row: &[v1::Value]) -> Vec<Value> {
    row.iter().cloned().map(Into::into).collect()
}
fn wire(row: &[Value]) -> Vec<v1::Value> {
    row.iter().map(v1::Value::from).collect()
}
fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    serde_json::from_slice(bytes).map_err(arrow_error)
}
fn row_bytes(row: &[Value]) -> usize {
    row.iter()
        .map(|v| match v {
            Value::String(s) => s.len() + 32,
            _ => 32,
        })
        .sum()
}
fn text(row: &[Value]) -> Vec<u8> {
    let mut key = String::new();
    for v in row {
        let s = match v {
            Value::Float(n) if *n == 0.0 => Value::Float(0.0).key(),
            v => v.key(),
        };
        key.push_str(&format!("{}:{s};", s.len()));
    }
    key.into_bytes()
}
fn pack(namespace: u8, group: &[u8], tail: &[u8]) -> Vec<u8> {
    let mut key = vec![namespace];
    key.extend((group.len() as u32).to_be_bytes());
    key.extend(group);
    key.extend(tail);
    key
}
fn unpack(key: &[u8]) -> Result<(u8, &[u8], &[u8])> {
    if key.len() < 5 {
        return Err(Error::validation("truncated aggregate state key"));
    }
    let n = u32::from_be_bytes(key[1..5].try_into().unwrap()) as usize;
    if n > key.len() - 5 {
        return Err(Error::validation("invalid aggregate state key width"));
    }
    Ok((key[0], &key[5..5 + n], &key[5 + n..]))
}
fn value_prefix(group: &[u8], call: usize) -> Vec<u8> {
    pack(b'V', group, &(call as u16).to_be_bytes())
}
impl RetractAggregate {
    pub fn open(
        spec: AggregateSpec,
        config: &SessionConfig,
        working: Option<&Path>,
        saved: Option<&RetractAggregateSnapshot>,
        control: &dyn ExecutionControl,
    ) -> Result<Self> {
        cancelled(control)?;
        let calls = spec.calls()?;
        let budget = config.memory_limit_bytes / 3;
        if budget < 262144 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "retractable aggregate requires at least 768 KiB task memory",
            ));
        }
        let mut config = config.clone();
        config.memory_limit_bytes = budget;
        config.state.cache_bytes = config.state.cache_bytes.min(budget / 2);
        let store: Box<dyn KeyValueState> = match config.state.backend {
            StateBackend::Memory => Box::new(Memory::new(budget)),
            StateBackend::Disk => Box::new(state::DiskState::open(&config, working)?),
        };
        let mut result = Self {
            row_key_version: saved.map_or(2, |s| s.version),
            spec,
            calls,
            store,
            rows: 0,
            groups: 0,
            processed: 0,
            emitted: 0,
            pending: None,
            ready: VecDeque::new(),
            budget,
            failed: false,
        };
        if let Some(s) = saved {
            if !matches!(s.version, 1 | 2)
                || s.spec_sha256 != result.spec.digest()?
                || s.processed < s.rows
            {
                return Err(Error::validation(
                    "aggregate snapshot profile/spec mismatch",
                ));
            }
            result.rows = s.rows;
            result.groups = s.groups;
            result.processed = s.processed;
            result.emitted = s.emitted;
            state::import(result.store.as_mut(), &s.state, budget / 8, control)?;
            result.validate(control)?;
            if s.version == 1 {
                result.migrate_rows(control)?;
                result.row_key_version = 2;
                result.validate(control)?;
            }
        }
        Ok(result)
    }
    pub fn idle(&self) -> bool {
        !self.failed && self.pending.is_none() && self.ready.is_empty()
    }
    pub fn rows(&self) -> u64 {
        self.rows
    }
    pub fn groups(&self) -> u64 {
        self.groups
    }
    pub fn emitted(&self) -> u64 {
        self.emitted
    }
    pub fn stats(&self) -> Result<StateStats> {
        self.store.stats()
    }
    fn group_key(&self, row: &[Value]) -> Result<Vec<u8>> {
        Ok(text(
            &self
                .spec
                .groups
                .iter()
                .map(|e| eval(e, row))
                .collect::<Result<Vec<_>>>()?,
        ))
    }
    fn argument(&self, call: usize, row: &[Value]) -> Result<Value> {
        let Expr::Call { name, args, .. } = &self.calls[call] else {
            unreachable!()
        };
        let (value, ty) = if name == "COUNT" && args == &[Expr::Wildcard] {
            (Value::Int(1), LogicalType::Int64)
        } else {
            (
                eval(&args[0], row)?,
                lume_application::infer(&args[0], &self.spec.input)?,
            )
        };
        validate_row(
            std::slice::from_ref(&value),
            &vec![Field {
                name: "argument".into(),
                data_type: ty,
                nullable: true,
                computed: None,
            }],
        )?;
        if row_bytes(std::slice::from_ref(&value)) > self.budget / 32 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "aggregate argument exceeds working budget",
            ));
        }
        Ok(value)
    }
    fn put<T: Serialize>(&mut self, key: &[u8], record: &T) -> Result<()> {
        let bytes = serde_json::to_vec(record).map_err(arrow_error)?;
        if key.len() + bytes.len() > self.budget / 8 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "aggregate state entry exceeds budget",
            ));
        }
        self.store.put(key, &bytes)
    }
    fn checked_row(&self, row: &[Value], schema: &Schema) -> Result<()> {
        validate_row(row, schema)?;
        if row_bytes(row) > self.budget / 32 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "aggregate decoded row exceeds working budget",
            ));
        }
        Ok(())
    }
    pub fn push(&mut self, change: Change, control: &dyn ExecutionControl) -> Result<()> {
        if !self.idle() {
            return Err(Error::validation("aggregate has pending or failed work"));
        }
        let result = self.begin(change, control);
        if result.is_err() {
            self.failed = true;
        }
        result
    }
    fn begin(&mut self, mut change: Change, control: &dyn ExecutionControl) -> Result<()> {
        cancelled(control)?;
        self.checked_row(&change.row, &self.spec.input)?;
        self.processed = self
            .processed
            .checked_add(1)
            .ok_or_else(|| Error::validation("aggregate input cursor overflow"))?;
        if self
            .spec
            .filter
            .as_ref()
            .map(|e| eval(e, &change.row))
            .transpose()?
            .is_some_and(|v| v != Value::Boolean(true))
        {
            return Ok(());
        }
        let insert = matches!(change.op, RowOp::Insert | RowOp::UpdateAfter);
        let mut group = self.group_key(&change.row)?;
        let mut row_key = pack(b'R', &group, &self.row_identity(&change.row)?);
        let mut record = self
            .store
            .get(&row_key)?
            .map(|bytes| decode::<Row>(&bytes))
            .transpose()?;
        if !insert
            && record.is_none()
            && change
                .row
                .iter()
                .any(|v| matches!(v,Value::Float(n) if *n==0.0))
        {
            let mut after = None;
            loop {
                cancelled(control)?;
                let page = self
                    .store
                    .scan(b"R", after.as_deref(), 1, self.budget / 4)?;
                let Some(entry) = page.entries.into_iter().next() else {
                    break;
                };
                after = Some(entry.key.clone());
                let candidate: Row = decode(&entry.value)?;
                let actual = values(&candidate.row);
                if actual == change.row {
                    change.row = actual;
                    group = self.group_key(&change.row)?;
                    row_key = entry.key;
                    record = Some(candidate);
                    break;
                }
            }
        }
        let header_key = pack(b'G', &group, &[]);
        let existing = self
            .store
            .get(&header_key)?
            .map(|bytes| decode::<Group>(&bytes))
            .transpose()?;
        let new_group = existing.is_none();
        if new_group && !insert {
            return Err(Error::validation("aggregate retracts an absent group"));
        }
        let mut header = existing.unwrap_or(Group {
            rows: 0,
            representative: wire(&change.row),
            previous: None,
        });
        let n = record.as_ref().map_or(0, |r| r.count);
        let next = if insert {
            n.checked_add(1)
        } else {
            n.checked_sub(1)
        }
        .ok_or_else(|| {
            Error::validation("aggregate retracts an absent row or overflows its multiplicity")
        })?;
        if next == 0 {
            self.store.remove(&row_key)?;
        } else {
            self.put(
                &row_key,
                &Row {
                    count: next,
                    row: record.map_or_else(|| wire(&change.row), |r| r.row),
                },
            )?;
        }
        for i in 0..self.calls.len() {
            cancelled(control)?;
            let value = self.argument(i, &change.row)?;
            if value.is_null() {
                continue;
            }
            let mut key = value_prefix(&group, i);
            key.extend(text(std::slice::from_ref(&value)));
            let record = self
                .store
                .get(&key)?
                .map(|bytes| decode::<Member>(&bytes))
                .transpose()?;
            let n = record.as_ref().map_or(0, |m| m.count);
            let next = if insert {
                n.checked_add(1)
            } else {
                n.checked_sub(1)
            }
            .ok_or_else(|| Error::validation("aggregate member multiplicity underflow/overflow"))?;
            if next == 0 {
                self.store.remove(&key)?;
            } else {
                self.put(
                    &key,
                    &Member {
                        count: next,
                        value: record.map_or_else(|| v1::Value::from(&value), |m| m.value),
                    },
                )?;
            }
        }
        header.rows = if insert {
            header.rows.checked_add(1)
        } else {
            header.rows.checked_sub(1)
        }
        .ok_or_else(|| Error::validation("aggregate group size underflow/overflow"))?;
        self.rows = if insert {
            self.rows.checked_add(1)
        } else {
            self.rows.checked_sub(1)
        }
        .ok_or_else(|| Error::validation("aggregate row count underflow/overflow"))?;
        if new_group {
            self.groups = self
                .groups
                .checked_add(1)
                .ok_or_else(|| Error::validation("aggregate group count overflow"))?;
        }
        self.pending = Some(Pending {
            key: group,
            group: header,
            call: 0,
            after: None,
            values: vec![],
            acc: Accumulator::default(),
        });
        Ok(())
    }
    fn output(&self, group: &Group, aggregate_values: &[Value]) -> Result<Option<Vec<Value>>> {
        if group.rows == 0 && !self.spec.groups.is_empty() {
            return Ok(None);
        }
        let row = values(&group.representative);
        if let Some(h) = &self.spec.having
            && eval(&replace(h, &self.calls, aggregate_values)?, &row)? != Value::Boolean(true)
        {
            return Ok(None);
        }
        let result = self
            .spec
            .projection
            .iter()
            .map(|p| eval(&replace(&p.expr, &self.calls, aggregate_values)?, &row))
            .collect::<Result<Vec<_>>>()?;
        self.checked_row(&result, &self.spec.output)?;
        Ok(Some(result))
    }
    fn enqueue(&mut self, op: RowOp, row: Vec<Value>) -> Result<()> {
        if self.ready.len() >= 2 {
            return Err(Error::validation(
                "aggregate change queue exceeds transition bound",
            ));
        }
        self.ready.push_back(Change { op, row });
        Ok(())
    }
    pub fn next(&mut self, control: &dyn ExecutionControl) -> Result<Option<Change>> {
        if self.failed {
            return Err(Error::validation("aggregate attempt has failed"));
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
                    .ok_or_else(|| Error::validation("aggregate output cursor overflow"))?;
                return Ok(Some(change));
            }
            let Some(mut pending) = self.pending.take() else {
                self.store.finish_batch()?;
                return Ok(None);
            };
            if pending.call < self.calls.len() {
                let prefix = value_prefix(&pending.key, pending.call);
                let page =
                    self.store
                        .scan(&prefix, pending.after.as_deref(), 1, self.budget / 4)?;
                if let Some(entry) = page.entries.into_iter().next() {
                    let member: Member = decode(&entry.value)?;
                    pending.acc.add(
                        &self.calls[pending.call],
                        member.value.into(),
                        member.count,
                    )?;
                    pending.after = Some(entry.key);
                } else {
                    pending.values.push(
                        pending
                            .acc
                            .finish(&self.calls[pending.call], &self.spec.input)?,
                    );
                    if row_bytes(&pending.values) > self.budget / 8 {
                        return Err(Error::new(
                            ErrorCode::ResourceExhausted,
                            "aggregate resolved values exceed working budget",
                        ));
                    }
                    pending.acc = Accumulator::default();
                    pending.call += 1;
                    pending.after = None;
                }
                self.pending = Some(pending);
                continue;
            }
            let current = self.output(&pending.group, &pending.values)?;
            let previous = pending.group.previous.as_ref().map(|r| values(r));
            if previous != current {
                match (previous, current.clone()) {
                    (Some(before), Some(after)) => {
                        self.enqueue(RowOp::UpdateBefore, before)?;
                        self.enqueue(RowOp::UpdateAfter, after)?;
                    }
                    (Some(before), None) => self.enqueue(RowOp::Delete, before)?,
                    (None, Some(after)) => self.enqueue(RowOp::Insert, after)?,
                    (None, None) => {}
                }
            }
            if pending.group.rows == 0 && !self.spec.groups.is_empty() {
                self.store.remove(&pack(b'G', &pending.key, &[]))?;
                self.groups -= 1;
            } else {
                pending.group.previous = current.as_ref().map(|r| wire(r));
                self.put(&pack(b'G', &pending.key, &[]), &pending.group)?;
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
    ) -> Result<RetractAggregateSnapshot> {
        if !self.idle() {
            return Err(Error::validation(
                "aggregate snapshot requires a complete input transition",
            ));
        }
        Ok(RetractAggregateSnapshot {
            version: 2,
            spec_sha256: self.spec.digest()?,
            rows: self.rows,
            groups: self.groups,
            processed: self.processed,
            emitted: self.emitted,
            state: state::export(self.store.as_mut(), path, id, self.budget / 2, control)?,
        })
    }
    fn compute_values(
        &mut self,
        group: &[u8],
        control: &dyn ExecutionControl,
    ) -> Result<Vec<Value>> {
        let mut result = vec![];
        for (i, call) in self.calls.iter().enumerate() {
            let mut after = None;
            let mut acc = Accumulator::default();
            loop {
                cancelled(control)?;
                let page = self.store.scan(
                    &value_prefix(group, i),
                    after.as_deref(),
                    1,
                    self.budget / 4,
                )?;
                let Some(entry) = page.entries.into_iter().next() else {
                    break;
                };
                after = Some(entry.key);
                let m: Member = decode(&entry.value)?;
                acc.add(call, m.value.into(), m.count)?;
            }
            result.push(acc.finish(call, &self.spec.input)?);
            if row_bytes(&result) > self.budget / 8 {
                return Err(Error::new(
                    ErrorCode::ResourceExhausted,
                    "restored aggregate values exceed working budget",
                ));
            }
        }
        Ok(result)
    }
    pub(crate) fn audit(
        &mut self,
        mut input: impl FnMut(&[Value], u64) -> Result<()>,
        mut output: impl FnMut(&[Value], u64) -> Result<()>,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        if !self.idle() {
            return Err(Error::validation("aggregate audit needs an idle component"));
        }
        let mut after = None;
        loop {
            cancelled(control)?;
            let page = self.store.scan(&[], after.as_deref(), 1, self.budget / 4)?;
            let Some(entry) = page.entries.into_iter().next() else {
                break;
            };
            after = Some(entry.key.clone());
            match entry.key.first() {
                Some(b'R') => {
                    let row: Row = decode(&entry.value)?;
                    input(&values(&row.row), row.count)?;
                }
                Some(b'G') => {
                    let group: Group = decode(&entry.value)?;
                    if let Some(row) = &group.previous {
                        output(&values(row), 1)?;
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }
    fn row_identity(&self, row: &[Value]) -> Result<Vec<u8>> {
        if self.row_key_version == 1 {
            Ok(text(row))
        } else {
            serde_json::to_vec(&wire(row)).map_err(arrow_error)
        }
    }
    /// Validate v1 before migration, retain its immutable file, and rewrite only
    /// working full-row keys. Group/value SQL equality encodings remain frozen.
    fn migrate_rows(&mut self, control: &dyn ExecutionControl) -> Result<()> {
        let mut after = None;
        loop {
            cancelled(control)?;
            let page = self
                .store
                .scan(b"R", after.as_deref(), 1, self.budget / 4)?;
            let Some(entry) = page.entries.into_iter().next() else {
                break;
            };
            after = Some(entry.key.clone());
            let (_, group, tail) = unpack(&entry.key)?;
            let record: Row = decode(&entry.value)?;
            let row = values(&record.row);
            if tail == text(&row) {
                let exact = serde_json::to_vec(&record.row).map_err(arrow_error)?;
                let key = pack(b'R', group, &exact);
                self.store.put(&key, &entry.value)?;
                self.store.remove(&entry.key)?;
            }
        }
        self.store.finish_batch()
    }
    fn validate(&mut self, control: &dyn ExecutionControl) -> Result<()> {
        let mut after = None;
        let (mut groups, mut rows, mut visible) = (0u64, 0u64, 0u64);
        loop {
            cancelled(control)?;
            let page = self.store.scan(&[], after.as_deref(), 1, self.budget / 4)?;
            let Some(entry) = page.entries.into_iter().next() else {
                break;
            };
            after = Some(entry.key.clone());
            let (ns, g, tail) = unpack(&entry.key)?;
            let header_bytes = self
                .store
                .get(&pack(b'G', g, &[]))?
                .ok_or_else(|| Error::validation("aggregate state has no owning group"))?;
            let header: Group = decode(&header_bytes)?;
            match ns {
                b'G' => {
                    if !tail.is_empty() || header.rows == 0 && !self.spec.groups.is_empty() {
                        return Err(Error::validation("invalid aggregate group header"));
                    }
                    let representative = values(&header.representative);
                    self.checked_row(&representative, &self.spec.input)?;
                    if self.group_key(&representative)? != g {
                        return Err(Error::validation(
                            "aggregate representative disagrees with group key",
                        ));
                    }
                    let mut cursor = None;
                    let mut found = 0u64;
                    loop {
                        cancelled(control)?;
                        let page = self.store.scan(
                            &pack(b'R', g, &[]),
                            cursor.as_deref(),
                            1,
                            self.budget / 4,
                        )?;
                        let Some(e) = page.entries.into_iter().next() else {
                            break;
                        };
                        cursor = Some(e.key);
                        let r: Row = decode(&e.value)?;
                        found = found
                            .checked_add(r.count)
                            .ok_or_else(|| Error::validation("aggregate row count overflow"))?;
                    }
                    if found != header.rows {
                        return Err(Error::validation(
                            "aggregate group count disagrees with row multiplicities",
                        ));
                    }
                    let computed = self.compute_values(g, control)?;
                    let expected = self.output(&header, &computed)?;
                    if header.previous.as_ref().map(|r| values(r)) != expected {
                        return Err(Error::validation(
                            "aggregate cached output disagrees with recomputed state",
                        ));
                    }
                    visible += u64::from(expected.is_some());
                    groups += 1;
                    rows = rows
                        .checked_add(found)
                        .ok_or_else(|| Error::validation("aggregate row count overflow"))?;
                }
                b'R' => {
                    let r: Row = decode(&entry.value)?;
                    let row = values(&r.row);
                    self.checked_row(&row, &self.spec.input)?;
                    if r.count == 0
                        || self.row_identity(&row)? != tail
                        || self.group_key(&row)? != g
                        || self
                            .spec
                            .filter
                            .as_ref()
                            .map(|e| eval(e, &row))
                            .transpose()?
                            .is_some_and(|v| v != Value::Boolean(true))
                    {
                        return Err(Error::validation("invalid aggregate row identity/count"));
                    }
                    for i in 0..self.calls.len() {
                        let value = self.argument(i, &row)?;
                        if value.is_null() {
                            continue;
                        }
                        let mut k = value_prefix(g, i);
                        k.extend(text(std::slice::from_ref(&value)));
                        let bytes = self.store.get(&k)?.ok_or_else(|| {
                            Error::validation("aggregate row is missing its value index")
                        })?;
                        let m: Member = decode(&bytes)?;
                        if m.count < r.count {
                            return Err(Error::validation(
                                "aggregate member count is below row multiplicity",
                            ));
                        }
                    }
                }
                b'V' => {
                    if tail.len() < 2 {
                        return Err(Error::validation("invalid aggregate call index"));
                    }
                    let i = u16::from_be_bytes(tail[..2].try_into().unwrap()) as usize;
                    if i >= self.calls.len() {
                        return Err(Error::validation("aggregate value has no call owner"));
                    }
                    let m: Member = decode(&entry.value)?;
                    let value: Value = m.value.into();
                    if m.count == 0
                        || value.is_null()
                        || text(std::slice::from_ref(&value)) != tail[2..]
                    {
                        return Err(Error::validation("invalid aggregate value identity/count"));
                    }
                    let mut cursor = None;
                    let mut count = 0u64;
                    loop {
                        cancelled(control)?;
                        let page = self.store.scan(
                            &pack(b'R', g, &[]),
                            cursor.as_deref(),
                            1,
                            self.budget / 4,
                        )?;
                        let Some(e) = page.entries.into_iter().next() else {
                            break;
                        };
                        cursor = Some(e.key);
                        let r: Row = decode(&e.value)?;
                        let row = values(&r.row);
                        self.checked_row(&row, &self.spec.input)?;
                        if text(&[self.argument(i, &row)?]) == text(std::slice::from_ref(&value)) {
                            count = count.checked_add(r.count).ok_or_else(|| {
                                Error::validation("aggregate membership count overflow")
                            })?;
                        }
                    }
                    if count != m.count {
                        return Err(Error::validation(
                            "aggregate membership count disagrees with input rows",
                        ));
                    }
                }
                _ => return Err(Error::validation("unknown aggregate state namespace")),
            }
        }
        if groups != self.groups || rows != self.rows || self.emitted < visible {
            return Err(Error::validation(
                "aggregate snapshot counters disagree with state",
            ));
        }
        Ok(())
    }
}

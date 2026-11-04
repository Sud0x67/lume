use crate::scalar::{binary, eval};
use lume_application::*;
use lume_core::*;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

pub use crate::aggregate_expr::aggregate_calls;
#[derive(Clone, Debug)]
struct Accumulator {
    count: i64,
    sum: Value,
    extreme: Value,
    seen: BTreeSet<String>,
    seen_bytes: usize,
}
impl Default for Accumulator {
    fn default() -> Self {
        Self {
            count: 0,
            sum: Value::Null,
            extreme: Value::Null,
            seen: BTreeSet::new(),
            seen_bytes: 0,
        }
    }
}
#[derive(Clone, Debug)]
pub struct Group {
    pub representative: Vec<Value>,
    accumulators: Vec<Accumulator>,
    pub previous: Option<Vec<Value>>,
    pub window_end: Option<i64>,
}
pub struct Aggregator {
    storage: GroupStorage,
    plan: PhysicalPlan,
    entry_limit: usize,
    page_bytes: usize,
    calls: Vec<Expr>,
    pub approximate_bytes: usize,
}
enum GroupStorage {
    Memory(BTreeMap<String, Group>),
    Disk(Box<dyn KeyValueState>),
}
pub struct GroupPage {
    pub keys: Vec<String>,
    pub continuation: Option<Vec<u8>>,
}
impl Aggregator {
    pub fn new(plan: &PhysicalPlan) -> Self {
        let mut calls = vec![];
        for p in &plan.projection {
            aggregate_calls(&p.expr, &mut calls);
        }
        if let Some(e) = &plan.having {
            aggregate_calls(e, &mut calls);
        }
        Self {
            storage: GroupStorage::Memory(BTreeMap::new()),
            plan: plan.clone(),
            entry_limit: 1024 * 1024,
            page_bytes: 1024 * 1024,
            calls,
            approximate_bytes: 0,
        }
    }
    pub fn open(
        plan: &PhysicalPlan,
        config: &SessionConfig,
        working_root: Option<&std::path::Path>,
    ) -> Result<Self> {
        let mut aggregate = Self::new(plan);
        aggregate.entry_limit = (config.memory_limit_bytes / 8).min(1024 * 1024);
        aggregate.page_bytes = (config.memory_limit_bytes / 4).max(1);
        if plan.aggregate && config.state.backend == StateBackend::Disk {
            aggregate.storage = GroupStorage::Disk(Box::new(crate::state::DiskState::open(
                config,
                working_root,
            )?));
            aggregate.approximate_bytes = config.state.cache_bytes + aggregate.entry_limit * 2;
        }
        Ok(aggregate)
    }
    fn group(&mut self, key: &str) -> Result<Option<Group>> {
        match &mut self.storage {
            GroupStorage::Memory(groups) => Ok(groups.get(key).cloned()),
            GroupStorage::Disk(state) => state
                .get(&group_key(key))?
                .map(|bytes| {
                    let wire: GroupWire =
                        serde_json::from_slice(&bytes).map_err(crate::columnar::arrow_error)?;
                    let (saved, group) = decode_group(&self.plan, self.calls.len(), wire)?;
                    if saved != key
                        || group
                            .accumulators
                            .iter()
                            .any(|accumulator| !accumulator.seen.is_empty())
                    {
                        return Err(Error::validation(
                            "disk group key or distinct encoding mismatch",
                        ));
                    }
                    Ok(group)
                })
                .transpose(),
        }
    }
    fn save_group(&mut self, key: &str, group: Group) -> Result<()> {
        match &mut self.storage {
            GroupStorage::Memory(groups) => {
                let size = group_size(key, &group);
                if let Some(old) = groups.insert(key.to_owned(), group) {
                    self.approximate_bytes -= group_size(key, &old);
                }
                self.approximate_bytes += size;
            }
            GroupStorage::Disk(state) => {
                let value = serde_json::to_vec(&encode_group(key, &group))
                    .map_err(crate::columnar::arrow_error)?;
                state.put(&group_key(key), &value)?;
                if let Some(end) = group.window_end {
                    state.put(&timer_key(key, end), &[])?;
                }
            }
        }
        Ok(())
    }
    pub fn add(&mut self, plan: &PhysicalPlan, row: &[Value]) -> Result<String> {
        let keys = plan
            .group_by
            .iter()
            .map(|expression| eval(expression, row))
            .collect::<Result<Vec<_>>>()?;
        let key = row_key(&keys);
        let existing = match &mut self.storage {
            GroupStorage::Memory(groups) => {
                let group = groups.remove(&key);
                if let Some(group) = &group {
                    self.approximate_bytes -= group_size(&key, group);
                }
                group
            }
            GroupStorage::Disk(_) => self.group(&key)?,
        };
        let mut group = existing.unwrap_or_else(|| Group {
            representative: row.to_vec(),
            accumulators: vec![Accumulator::default(); self.calls.len()],
            previous: None,
            window_end: plan.window.as_ref().and_then(|_| {
                match row.get(row.len().saturating_sub(2)) {
                    Some(Value::Timestamp(time)) => Some(*time),
                    _ => None,
                }
            }),
        });
        for (index, call) in self.calls.iter().enumerate() {
            let Expr::Call {
                name,
                args,
                distinct,
            } = call
            else {
                unreachable!()
            };
            let value = if args == &[Expr::Wildcard] {
                Value::Int(1)
            } else {
                eval(&args[0], row)?
            };
            if value.is_null() {
                continue;
            }
            let accumulator = &mut group.accumulators[index];
            if *distinct {
                let value_key = value.key();
                match &mut self.storage {
                    GroupStorage::Memory(_) => {
                        let size = value_key.len() + 48;
                        if !accumulator.seen.insert(value_key) {
                            continue;
                        }
                        accumulator.seen_bytes += size;
                    }
                    GroupStorage::Disk(state) => {
                        let distinct_key = distinct_key(&key, index, &value_key);
                        if state.get(&distinct_key)?.is_some() {
                            continue;
                        }
                        state.put(&distinct_key, &[])?;
                    }
                }
            }
            accumulator.count = accumulator
                .count
                .checked_add(1)
                .ok_or_else(|| Error::validation("COUNT overflow"))?;
            match name.as_str() {
                "SUM" | "AVG" => {
                    accumulator.sum = if accumulator.sum.is_null() {
                        value
                    } else {
                        binary(accumulator.sum.clone(), &BinaryOp::Add, value)?
                    };
                }
                "MIN" | "MAX" => {
                    if accumulator.extreme.is_null()
                        || value.sql_cmp(&accumulator.extreme).is_some_and(|order| {
                            if name == "MIN" {
                                order.is_lt()
                            } else {
                                order.is_gt()
                            }
                        })
                    {
                        accumulator.extreme = value;
                    }
                }
                "COUNT" => {}
                _ => unreachable!(),
            }
        }
        self.save_group(&key, group)?;
        Ok(key)
    }
    pub fn empty_global(&mut self, plan: &PhysicalPlan) -> Result<()> {
        if plan.group_by.is_empty() && self.group("")?.is_none() {
            self.save_group(
                "",
                Group {
                    representative: vec![Value::Null; plan.input_schema.len()],
                    accumulators: vec![Accumulator::default(); self.calls.len()],
                    previous: None,
                    window_end: None,
                },
            )?;
        }
        Ok(())
    }
    pub fn contains_group(&mut self, key: &str) -> Result<bool> {
        Ok(self.group(key)?.is_some())
    }
    pub fn previous(&mut self, key: &str) -> Result<Option<Vec<Value>>> {
        if let GroupStorage::Memory(groups) = &self.storage {
            return Ok(groups.get(key).and_then(|group| group.previous.clone()));
        }
        Ok(self.group(key)?.and_then(|group| group.previous))
    }
    pub fn set_previous(&mut self, key: &str, previous: Option<Vec<Value>>) -> Result<()> {
        if let GroupStorage::Memory(groups) = &mut self.storage {
            let group = groups
                .get_mut(key)
                .ok_or_else(|| Error::new(ErrorCode::Internal, "group not found"))?;
            self.approximate_bytes -= group_size(key, group);
            group.previous = previous;
            self.approximate_bytes += group_size(key, group);
            return Ok(());
        }
        let mut group = self
            .group(key)?
            .ok_or_else(|| Error::new(ErrorCode::Internal, "group not found"))?;
        group.previous = previous;
        self.save_group(key, group)
    }
    pub fn output(&mut self, key: &str, plan: &PhysicalPlan) -> Result<Option<Vec<Value>>> {
        if let GroupStorage::Memory(groups) = &self.storage {
            return self.output_group(
                groups
                    .get(key)
                    .ok_or_else(|| Error::new(ErrorCode::Internal, "group not found"))?,
                plan,
            );
        }
        let group = self
            .group(key)?
            .ok_or_else(|| Error::new(ErrorCode::Internal, "group not found"))?;
        self.output_group(&group, plan)
    }
    fn output_group(&self, group: &Group, plan: &PhysicalPlan) -> Result<Option<Vec<Value>>> {
        if let Some(having) = &plan.having
            && self.evaluate(having, group)? != Value::Boolean(true)
        {
            return Ok(None);
        }
        plan.projection
            .iter()
            .map(|projection| self.evaluate(&projection.expr, group))
            .collect::<Result<Vec<_>>>()
            .map(Some)
    }
    pub fn finish_batch(&mut self) -> Result<()> {
        if let GroupStorage::Disk(state) = &mut self.storage {
            state.finish_batch()?;
        }
        Ok(())
    }
    pub fn stats(&self) -> Result<StateStats> {
        match &self.storage {
            GroupStorage::Memory(groups) => Ok(StateStats {
                entries: groups.len() as u64,
                logical_bytes: self.approximate_bytes as u64,
                cache_bytes: self.approximate_bytes,
                disk_bytes: 0,
            }),
            GroupStorage::Disk(state) => state.stats(),
        }
    }
    pub fn group_page(&mut self, after: Option<&[u8]>) -> Result<GroupPage> {
        match &mut self.storage {
            GroupStorage::Memory(groups) => {
                let after = after
                    .map(std::str::from_utf8)
                    .transpose()
                    .map_err(crate::columnar::arrow_error)?;
                let keys = groups
                    .range::<str, _>((
                        after.map_or(Bound::Unbounded, Bound::Excluded),
                        Bound::Unbounded,
                    ))
                    .take(256)
                    .map(|(key, _)| key.clone())
                    .collect::<Vec<_>>();
                let continuation =
                    (keys.len() == 256).then(|| keys.last().unwrap().as_bytes().to_vec());
                Ok(GroupPage { keys, continuation })
            }
            GroupStorage::Disk(state) => {
                let page = state.scan(b"g\0", after, 256, self.page_bytes)?;
                let keys = page
                    .entries
                    .into_iter()
                    .map(|entry| {
                        String::from_utf8(entry.key[2..].to_vec())
                            .map_err(crate::columnar::arrow_error)
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(GroupPage {
                    keys,
                    continuation: page.continuation,
                })
            }
        }
    }
    pub fn closed_page(&mut self, watermark: i64) -> Result<Vec<String>> {
        match &mut self.storage {
            GroupStorage::Memory(groups) => Ok(groups
                .iter()
                .filter(|(_, group)| {
                    group
                        .window_end
                        .is_some_and(|end| end.saturating_sub(1) <= watermark)
                })
                .take(256)
                .map(|(key, _)| key.clone())
                .collect()),
            GroupStorage::Disk(state) => {
                let page = state.scan(b"t\0", None, 256, self.page_bytes)?;
                let mut keys = vec![];
                for entry in page.entries {
                    if entry.key.len() < 10 {
                        return Err(Error::validation("invalid disk timer key"));
                    }
                    let time = (u64::from_be_bytes(entry.key[2..10].try_into().unwrap())
                        ^ (1_u64 << 63)) as i64;
                    if time > watermark {
                        break;
                    }
                    keys.push(
                        String::from_utf8(entry.key[10..].to_vec())
                            .map_err(crate::columnar::arrow_error)?,
                    );
                }
                Ok(keys)
            }
        }
    }
    fn evaluate(&self, expr: &Expr, group: &Group) -> Result<Value> {
        let resolved = self.resolve(expr, group)?;
        eval(&resolved, &group.representative)
    }
    fn resolve(&self, expr: &Expr, group: &Group) -> Result<Expr> {
        if let Some(i) = self.calls.iter().position(|e| e == expr) {
            let state = &group.accumulators[i];
            let Expr::Call { name, .. } = expr else {
                unreachable!()
            };
            return Ok(Expr::Literal(match name.as_str() {
                "COUNT" => Value::Int(state.count),
                "SUM" => state.sum.clone(),
                "MIN" | "MAX" => state.extreme.clone(),
                "AVG" => {
                    if state.count == 0 {
                        Value::Null
                    } else if let Value::Decimal(..) = state.sum {
                        binary(
                            state.sum.clone(),
                            &BinaryOp::Divide,
                            Value::Decimal(state.count as i128, 0),
                        )?
                    } else {
                        let v = crate::scalar::cast(state.sum.clone(), &LogicalType::Float64)?;
                        binary(v, &BinaryOp::Divide, Value::Float(state.count as f64))?
                    }
                }
                _ => unreachable!(),
            }));
        }
        Ok(match expr {
            Expr::Binary { left, op, right } => Expr::Binary {
                left: Box::new(self.resolve(left, group)?),
                op: op.clone(),
                right: Box::new(self.resolve(right, group)?),
            },
            Expr::Unary { op, expr } => Expr::Unary {
                op: op.clone(),
                expr: Box::new(self.resolve(expr, group)?),
            },
            Expr::Cast { expr, data_type } => Expr::Cast {
                expr: Box::new(self.resolve(expr, group)?),
                data_type: data_type.clone(),
            },
            Expr::IsNull { expr, negated } => Expr::IsNull {
                expr: Box::new(self.resolve(expr, group)?),
                negated: *negated,
            },
            Expr::Between {
                expr,
                low,
                high,
                negated,
            } => Expr::Between {
                expr: Box::new(self.resolve(expr, group)?),
                low: Box::new(self.resolve(low, group)?),
                high: Box::new(self.resolve(high, group)?),
                negated: *negated,
            },
            Expr::InList {
                expr,
                list,
                negated,
            } => Expr::InList {
                expr: Box::new(self.resolve(expr, group)?),
                list: list
                    .iter()
                    .map(|item| self.resolve(item, group))
                    .collect::<Result<_>>()?,
                negated: *negated,
            },
            Expr::Call {
                name,
                args,
                distinct,
            } => Expr::Call {
                name: name.clone(),
                args: args
                    .iter()
                    .map(|e| self.resolve(e, group))
                    .collect::<Result<_>>()?,
                distinct: *distinct,
            },
            Expr::Case {
                branches,
                otherwise,
            } => Expr::Case {
                branches: branches
                    .iter()
                    .map(|(a, b)| Ok((self.resolve(a, group)?, self.resolve(b, group)?)))
                    .collect::<Result<_>>()?,
                otherwise: Box::new(self.resolve(otherwise, group)?),
            },
            _ => expr.clone(),
        })
    }
    pub fn remove(&mut self, key: &str, control: &dyn ExecutionControl) -> Result<()> {
        if let GroupStorage::Memory(groups) = &mut self.storage {
            if let Some(group) = groups.remove(key) {
                self.approximate_bytes -= group_size(key, &group);
            }
            return Ok(());
        }
        let Some(group) = self.group(key)? else {
            return Ok(());
        };
        match &mut self.storage {
            GroupStorage::Memory(_) => unreachable!(),
            GroupStorage::Disk(state) => {
                loop {
                    if control.cancelled() {
                        return Err(Error::new(ErrorCode::Cancelled, "state cleanup cancelled"));
                    }
                    let page = state.scan(&distinct_prefix(key), None, 256, self.page_bytes)?;
                    if page.entries.is_empty() {
                        break;
                    }
                    for entry in page.entries {
                        state.remove(&entry.key)?;
                    }
                    state.finish_batch()?;
                }
                if let Some(end) = group.window_end {
                    state.remove(&timer_key(key, end))?;
                }
                state.remove(&group_key(key))?;
            }
        }
        Ok(())
    }
}
fn group_key(key: &str) -> Vec<u8> {
    [b"g\0".as_slice(), key.as_bytes()].concat()
}
fn distinct_prefix(key: &str) -> Vec<u8> {
    let mut encoded = b"d\0".to_vec();
    encoded.extend_from_slice(&(key.len() as u64).to_be_bytes());
    encoded.extend_from_slice(key.as_bytes());
    encoded
}
fn distinct_key(key: &str, index: usize, value: &str) -> Vec<u8> {
    let mut encoded = distinct_prefix(key);
    encoded.extend_from_slice(&(index as u32).to_be_bytes());
    encoded.extend_from_slice(value.as_bytes());
    encoded
}
fn timer_key(key: &str, end: i64) -> Vec<u8> {
    let mut encoded = b"t\0".to_vec();
    encoded.extend_from_slice(&((end.saturating_sub(1) as u64) ^ (1_u64 << 63)).to_be_bytes());
    encoded.extend_from_slice(key.as_bytes());
    encoded
}
fn group_size(key: &str, group: &Group) -> usize {
    key.len()
        + estimate_row(&group.representative)
        + group.previous.as_ref().map_or(0, |row| estimate_row(row))
        + group
            .accumulators
            .iter()
            .map(|accumulator| {
                128 + accumulator.seen_bytes
                    + [&accumulator.sum, &accumulator.extreme]
                        .iter()
                        .map(|value| match value {
                            Value::String(value) => value.len(),
                            _ => 0,
                        })
                        .sum::<usize>()
            })
            .sum::<usize>()
}

pub fn row_key(row: &[Value]) -> String {
    row.iter()
        .map(|v| {
            let k = v.key();
            format!("{}:{k}", k.len())
        })
        .collect()
}
pub fn estimate_row(row: &[Value]) -> usize {
    row.iter()
        .map(|v| 48 + if let Value::String(v) = v { v.len() } else { 0 })
        .sum()
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccumulatorWire {
    count: i64,
    sum: crate::wire::v1::Value,
    extreme: crate::wire::v1::Value,
    seen: BTreeSet<String>,
}
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GroupWire {
    key: String,
    representative: Vec<crate::wire::v1::Value>,
    accumulators: Vec<AccumulatorWire>,
    previous: Option<Vec<crate::wire::v1::Value>>,
    window_end: Option<i64>,
}
fn encode_group(key: &str, group: &Group) -> GroupWire {
    GroupWire {
        key: key.to_owned(),
        representative: group
            .representative
            .iter()
            .map(crate::wire::v1::Value::from)
            .collect(),
        accumulators: group
            .accumulators
            .iter()
            .map(|accumulator| AccumulatorWire {
                count: accumulator.count,
                sum: (&accumulator.sum).into(),
                extreme: (&accumulator.extreme).into(),
                seen: accumulator.seen.clone(),
            })
            .collect(),
        previous: group
            .previous
            .as_ref()
            .map(|row| row.iter().map(crate::wire::v1::Value::from).collect()),
        window_end: group.window_end,
    }
}
fn decode_group(plan: &PhysicalPlan, calls: usize, wire: GroupWire) -> Result<(String, Group)> {
    if wire.accumulators.len() != calls
        || wire.representative.len() != plan.input_schema.len()
        || wire
            .previous
            .as_ref()
            .is_some_and(|row| row.len() != plan.output_schema.len())
        || wire
            .accumulators
            .iter()
            .any(|accumulator| accumulator.count < 0)
    {
        return Err(Error::validation("checkpoint accumulator schema mismatch"));
    }
    let group = Group {
        representative: wire.representative.into_iter().map(Value::from).collect(),
        accumulators: wire
            .accumulators
            .into_iter()
            .map(|accumulator| Accumulator {
                count: accumulator.count,
                sum: accumulator.sum.into(),
                extreme: accumulator.extreme.into(),
                seen_bytes: accumulator.seen.iter().map(|key| key.len() + 48).sum(),
                seen: accumulator.seen,
            })
            .collect(),
        previous: wire
            .previous
            .map(|row| row.into_iter().map(Value::from).collect()),
        window_end: wire.window_end,
    };
    let keys = plan
        .group_by
        .iter()
        .map(|expression| eval(expression, &group.representative))
        .collect::<Result<Vec<_>>>()?;
    if row_key(&keys) != wire.key {
        return Err(Error::validation("checkpoint group key mismatch"));
    }
    let end = plan.window.as_ref().and_then(|_| {
        match group
            .representative
            .get(group.representative.len().saturating_sub(2))
        {
            Some(Value::Timestamp(end)) => Some(*end),
            _ => None,
        }
    });
    if end != group.window_end || plan.window.is_some() && end.is_none() {
        return Err(Error::validation(
            "checkpoint window timer does not match group",
        ));
    }
    Ok((wire.key, group))
}
impl Aggregator {
    pub fn snapshot(
        &mut self,
        directory: &std::path::Path,
        id: u64,
        control: &dyn ExecutionControl,
    ) -> Result<(Vec<GroupWire>, Option<crate::state::StateSnapshot>)> {
        match &mut self.storage {
            GroupStorage::Memory(groups) => Ok((
                groups
                    .iter()
                    .map(|(key, group)| encode_group(key, group))
                    .collect(),
                None,
            )),
            GroupStorage::Disk(state) => Ok((
                vec![],
                Some(crate::state::export(
                    state.as_mut(),
                    directory,
                    id,
                    self.page_bytes,
                    control,
                )?),
            )),
        }
    }
    pub fn restore_inline(&mut self, states: Vec<GroupWire>) -> Result<()> {
        for wire in states {
            let (key, mut group) = decode_group(&self.plan, self.calls.len(), wire)?;
            if self.group(&key)?.is_some() {
                return Err(Error::validation("checkpoint group key mismatch"));
            }
            if let GroupStorage::Disk(state) = &mut self.storage {
                for (index, accumulator) in group.accumulators.iter_mut().enumerate() {
                    for value in std::mem::take(&mut accumulator.seen) {
                        state.put(&distinct_key(&key, index, &value), &[])?;
                    }
                    accumulator.seen_bytes = 0;
                }
            }
            self.save_group(&key, group)?;
        }
        self.finish_batch()
    }
    pub fn restore_disk(
        &mut self,
        snapshot: &crate::state::StateSnapshot,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        let GroupStorage::Disk(state) = &mut self.storage else {
            return Err(Error::validation(
                "disk snapshot requires the disk state backend",
            ));
        };
        crate::state::import(state.as_mut(), snapshot, self.entry_limit, control)?;
        let mut after = None;
        loop {
            if control.cancelled() {
                return Err(Error::new(
                    ErrorCode::Cancelled,
                    "state validation cancelled",
                ));
            }
            let page = state.scan(&[], after.as_deref(), 256, self.page_bytes)?;
            for entry in page.entries {
                if entry.key.starts_with(b"g\0") {
                    let wire: GroupWire = serde_json::from_slice(&entry.value)
                        .map_err(crate::columnar::arrow_error)?;
                    let (key, group) = decode_group(&self.plan, self.calls.len(), wire)?;
                    if group_key(&key) != entry.key
                        || group
                            .accumulators
                            .iter()
                            .any(|accumulator| !accumulator.seen.is_empty())
                    {
                        return Err(Error::validation("invalid disk group encoding"));
                    }
                    if let Some(end) = group.window_end
                        && state.get(&timer_key(&key, end))?.is_none()
                    {
                        return Err(Error::validation("disk group is missing its timer index"));
                    }
                    for (index, call) in self.calls.iter().enumerate() {
                        if matches!(call, Expr::Call { distinct: true, .. }) {
                            let mut cursor = None;
                            let mut count = 0;
                            loop {
                                if control.cancelled() {
                                    return Err(Error::new(
                                        ErrorCode::Cancelled,
                                        "distinct validation cancelled",
                                    ));
                                }
                                let members = state.scan(
                                    &distinct_key(&key, index, ""),
                                    cursor.as_deref(),
                                    256,
                                    self.page_bytes,
                                )?;
                                count += members.entries.len() as i64;
                                cursor = members.continuation;
                                if cursor.is_none() {
                                    break;
                                }
                            }
                            if count != group.accumulators[index].count {
                                return Err(Error::validation(
                                    "disk DISTINCT membership count mismatch",
                                ));
                            }
                        }
                    }
                } else if entry.key.starts_with(b"t\0") {
                    if entry.key.len() < 10 || !entry.value.is_empty() {
                        return Err(Error::validation("invalid disk timer index"));
                    }
                    let key = std::str::from_utf8(&entry.key[10..])
                        .map_err(crate::columnar::arrow_error)?;
                    let group = state
                        .get(&group_key(key))?
                        .ok_or_else(|| Error::validation("disk timer has no group"))?;
                    let (_, group) = decode_group(
                        &self.plan,
                        self.calls.len(),
                        serde_json::from_slice(&group).map_err(crate::columnar::arrow_error)?,
                    )?;
                    if group
                        .window_end
                        .is_none_or(|end| timer_key(key, end) != entry.key)
                    {
                        return Err(Error::validation("disk timer index disagrees with group"));
                    }
                } else if entry.key.starts_with(b"d\0") {
                    if entry.key.len() < 14 || !entry.value.is_empty() {
                        return Err(Error::validation("invalid disk DISTINCT key"));
                    }
                    let width =
                        usize::try_from(u64::from_be_bytes(entry.key[2..10].try_into().unwrap()))
                            .map_err(crate::columnar::arrow_error)?;
                    let index_start = width
                        .checked_add(10)
                        .ok_or_else(|| Error::validation("disk DISTINCT key length overflow"))?;
                    if index_start > entry.key.len() - 4 {
                        return Err(Error::validation("invalid disk DISTINCT group length"));
                    }
                    let key = std::str::from_utf8(&entry.key[10..index_start])
                        .map_err(crate::columnar::arrow_error)?;
                    let index = u32::from_be_bytes(
                        entry.key[index_start..index_start + 4].try_into().unwrap(),
                    ) as usize;
                    if !matches!(
                        self.calls.get(index),
                        Some(Expr::Call { distinct: true, .. })
                    ) || state.get(&group_key(key))?.is_none()
                        || entry.key.len() == index_start + 4
                    {
                        return Err(Error::validation(
                            "disk DISTINCT key has no matching accumulator",
                        ));
                    }
                    std::str::from_utf8(&entry.key[index_start + 4..])
                        .map_err(crate::columnar::arrow_error)?;
                } else {
                    return Err(Error::validation("unknown disk state namespace"));
                }
            }
            state.finish_batch()?;
            after = page.continuation;
            if after.is_none() {
                break;
            }
        }
        Ok(())
    }
}

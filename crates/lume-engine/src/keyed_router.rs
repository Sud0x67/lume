//! A router owns only raw input state, prefixes and dispatch histories. No
//! stateful fragment is executed here; owner execution can run independently.
use crate::{
    change_graph::{ChangeFlow, PortCut},
    change_ledger::Ledger,
    change_tally::ChangeTally,
    columnar::arrow_error,
    keyed_cut::{DispatchedGroup, KeyedStageSnapshot, RoutedFlow, RouterSnapshot},
    keyed_plan::{KeyedStagePlan, preprocess},
    state_row::validate_row,
};
use lume_application::*;
use lume_core::*;
use std::{collections::BTreeMap, path::Path};
fn error(s: &str) -> Error {
    Error::validation(s)
}
fn check(c: &dyn ExecutionControl) -> Result<()> {
    if c.cancelled() {
        Err(Error::new(ErrorCode::Cancelled, "keyed router cancelled"))
    } else {
        Ok(())
    }
}
pub struct KeyedRouter {
    plan: KeyedStagePlan,
    ledger: Ledger,
    ports: Vec<PortCut>,
    received: Vec<ChangeFlow>,
    filtered: Vec<ChangeFlow>,
    dispatched: BTreeMap<u16, Vec<ChangeFlow>>,
    sent: Vec<RoutedFlow>,
    failed: bool,
}
impl KeyedRouter {
    pub fn open(
        plan: KeyedStagePlan,
        working: &Path,
        saved: Option<&KeyedStageSnapshot>,
        control: &dyn ExecutionControl,
    ) -> Result<Self> {
        check(control)?;
        if let Some(s) = saved {
            plan.validate_image(s)?;
        }
        let ledger = Ledger::open(
            &plan.config,
            plan.ledger_budget,
            Some(working),
            saved.map(|s| &s.ledger),
            control,
        )?;
        let count = plan.spec.original.ports.len();
        let owners = usize::from(plan.spec.layout.parallelism);
        let mut r = Self {
            plan,
            ledger,
            ports: saved.map_or_else(|| vec![PortCut::default(); count], |s| s.ports.clone()),
            received: saved.map_or_else(
                || vec![ChangeFlow::default(); count],
                |s| s.received.clone(),
            ),
            filtered: saved.map_or_else(
                || vec![ChangeFlow::default(); count],
                |s| s.filtered.clone(),
            ),
            dispatched: saved.map_or_else(BTreeMap::new, |s| {
                s.groups
                    .iter()
                    .map(|g| (g.key_group, g.routed.clone()))
                    .collect()
            }),
            sent: vec![RoutedFlow::default(); owners],
            failed: false,
        };
        r.audit(control)?;
        Ok(r)
    }
    pub fn plan(&self) -> &KeyedStagePlan {
        &self.plan
    }
    pub fn stats(&self) -> Result<StateStats> {
        self.ledger.stats()
    }
    pub fn complete(&self) -> bool {
        !self.failed && self.ports.iter().all(|p| p.ended)
    }
    pub fn port_cuts(&self) -> &[PortCut] {
        &self.ports
    }
    pub fn sent(&self) -> &[RoutedFlow] {
        &self.sent
    }
    pub fn route(
        &mut self,
        port: usize,
        sequence: u64,
        change: Change,
        control: &dyn ExecutionControl,
    ) -> Result<Option<KeyedInput>> {
        if self.failed {
            return Err(error("router must restore after failure"));
        }
        let result = self.begin(port, sequence, change, control);
        if result.is_err() {
            self.failed = true;
        }
        result
    }
    fn begin(
        &mut self,
        port: usize,
        sequence: u64,
        change: Change,
        control: &dyn ExecutionControl,
    ) -> Result<Option<KeyedInput>> {
        check(control)?;
        let p = self
            .ports
            .get(port)
            .ok_or_else(|| error("unknown router input"))?;
        if p.ended
            || p.sequence.checked_add(1) != Some(sequence)
            || self.plan.spec.original.ports[port].mode == ChangelogMode::Append
                && change.op != RowOp::Insert
        {
            return Err(error("router sequence/mode/EOF violation"));
        }
        let node = self.plan.spec.original.ports[port].node;
        validate_row(&change.row, &self.plan.spec.original.nodes[node].schema)?;
        let normalized = self.ledger.push(port, &change, control)?;
        self.received[port].observe(&change)?;
        self.ports[port].tally.observe(&normalized)?;
        self.ports[port].sequence = sequence;
        if let Some((group, input, row)) = preprocess(
            &self.plan.spec,
            port,
            &normalized.row,
            self.plan.config.memory_limit_bytes / 4,
        )? {
            let owner = usize::from(self.plan.spec.layout.owner(group)?);
            let flows = self
                .dispatched
                .entry(group)
                .or_insert_with(|| vec![ChangeFlow::default(); self.plan.spec.program.ports.len()]);
            let change = Change {
                op: normalized.op,
                row,
            };
            let record = KeyedInput {
                sequence: self.sent[owner]
                    .count
                    .checked_add(1)
                    .ok_or_else(|| error("router stream overflow"))?,
                group,
                source_port: port,
                group_sequence: flows[input]
                    .count
                    .checked_add(1)
                    .ok_or_else(|| error("router group overflow"))?,
                change,
            };
            flows[input].observe(&record.change)?;
            self.sent[owner].input(&record)?;
            Ok(Some(record))
        } else {
            self.filtered[port].observe(&normalized)?;
            Ok(None)
        }
    }
    pub fn end(
        &mut self,
        port: usize,
        sequence: u64,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        check(control)?;
        if self.failed {
            return Err(error("router has failed"));
        }
        let p = self
            .ports
            .get_mut(port)
            .ok_or_else(|| error("unknown router EOF input"))?;
        if p.ended || p.sequence != sequence {
            return Err(error("router EOF duplicated or has wrong cursor"));
        }
        p.ended = true;
        Ok(())
    }
    fn audit(&mut self, control: &dyn ExecutionControl) -> Result<()> {
        let mut raw = vec![ChangeTally::default(); self.ports.len()];
        let plan = &self.plan;
        self.ledger.scan(
            |port, row, count| {
                let p = plan
                    .spec
                    .original
                    .ports
                    .get(port)
                    .ok_or_else(|| error("unknown router ledger port"))?;
                validate_row(row, &plan.spec.original.nodes[p.node].schema)?;
                raw[port].record(true, row, count)
            },
            control,
        )?;
        for (p, t) in self.ports.iter().zip(raw) {
            if !p.tally.same_live(&t)? {
                return Err(error("router ledger differs from input cut"));
            }
        }
        Ok(())
    }
    pub fn snapshot(
        &mut self,
        path: &Path,
        id: u64,
        control: &dyn ExecutionControl,
    ) -> Result<RouterSnapshot> {
        check(control)?;
        if self.failed {
            return Err(error("failed router cannot prepare"));
        }
        self.audit(control)?;
        std::fs::create_dir_all(path).map_err(arrow_error)?;
        let ledger = self.ledger.snapshot(path, id, control)?;
        Ok(RouterSnapshot {
            version: 1,
            profile: "keyed_router".into(),
            spec_sha256: self.plan.identity.clone(),
            parallelism: self.plan.spec.layout.parallelism,
            ports: self.ports.clone(),
            received: self.received.clone(),
            filtered: self.filtered.clone(),
            ledger,
            dispatched: self
                .dispatched
                .iter()
                .map(|(g, f)| DispatchedGroup {
                    group: *g,
                    inputs: f.clone(),
                })
                .collect(),
            sent: self.sent.clone(),
        })
    }
}

//! Attempt-aware merge receipts. Logical per-group output cursors survive
//! reassignment; owner-stream cursors restart with each new transport attempt.
use crate::{
    change_graph::ChangeFlow,
    keyed_cut::{KeyedStageSnapshot, MergeSnapshot, OwnerSnapshot, RoutedFlow, RouterSnapshot},
    keyed_plan::KeyedStagePlan,
    state_row::validate_row,
};
use lume_core::*;
use std::collections::BTreeMap;
fn error(s: &str) -> Error {
    Error::validation(s)
}
pub struct KeyedOutputMerge {
    plan: KeyedStagePlan,
    received: Vec<RoutedFlow>,
    positions: BTreeMap<u16, u64>,
    output: ChangeFlow,
}
impl KeyedOutputMerge {
    pub fn snapshot(&self) -> MergeSnapshot {
        MergeSnapshot {
            version: 1,
            profile: "keyed_merge".into(),
            spec_sha256: self.plan.identity.clone(),
            parallelism: self.plan.spec.layout.parallelism,
            received: self.received.clone(),
            positions: self.positions.clone(),
            output: self.output.clone(),
        }
    }
    /// Imports an independently prepared merger receipt. This is a cut audit,
    /// not a resumable transport attempt; restore execution with `new` instead.
    pub fn assemble_prepared(
        plan: KeyedStagePlan,
        router: &RouterSnapshot,
        owners: &[OwnerSnapshot],
        merge: &MergeSnapshot,
    ) -> Result<KeyedStageSnapshot> {
        if merge.version != 1
            || merge.profile != "keyed_merge"
            || merge.spec_sha256 != plan.identity
            || merge.parallelism != plan.spec.layout.parallelism
            || merge.received.len() != usize::from(merge.parallelism)
        {
            return Err(error("foreign merger preparation"));
        }
        Self {
            plan,
            received: merge.received.clone(),
            positions: merge.positions.clone(),
            output: merge.output.clone(),
        }
        .assemble(router, owners)
    }
    pub fn new(plan: KeyedStagePlan, saved: Option<&KeyedStageSnapshot>) -> Result<Self> {
        if let Some(s) = saved {
            plan.validate_image(s)?;
        }
        Ok(Self {
            received: vec![RoutedFlow::default(); usize::from(plan.spec.layout.parallelism)],
            positions: saved.map_or_else(BTreeMap::new, |s| {
                s.groups
                    .iter()
                    .map(|g| (g.key_group, g.state.emitted))
                    .collect()
            }),
            output: saved.map_or_else(ChangeFlow::default, |s| s.output.clone()),
            plan,
        })
    }
    pub fn received(&self) -> &[RoutedFlow] {
        &self.received
    }
    pub fn output_flow(&self) -> &ChangeFlow {
        &self.output
    }
    pub fn accept(&mut self, owner: u16, record: &KeyedOutput) -> Result<()> {
        if self.plan.spec.layout.owner(record.group)? != owner
            || self
                .positions
                .get(&record.group)
                .copied()
                .unwrap_or(0)
                .checked_add(1)
                != Some(record.group_sequence)
        {
            return Err(error(
                "owner output group, ownership or logical sequence mismatch",
            ));
        }
        validate_row(&record.change.row, self.plan.output_schema())?;
        let mut flow = self
            .received
            .get(usize::from(owner))
            .cloned()
            .ok_or_else(|| error("unknown output owner"))?;
        flow.output(record)?;
        let mut total = self.output.clone();
        total.observe(&record.change)?;
        self.received[usize::from(owner)] = flow;
        self.positions.insert(record.group, record.group_sequence);
        self.output = total;
        Ok(())
    }
    /// Assembles received task preparations. Importing this image through the
    /// ordinary keyed stage validator also performs the full cross-state audit.
    pub fn assemble(
        &self,
        router: &RouterSnapshot,
        owners: &[OwnerSnapshot],
    ) -> Result<KeyedStageSnapshot> {
        let p = self.plan.spec.layout.parallelism;
        if router.version != 1
            || router.profile != "keyed_router"
            || router.spec_sha256 != self.plan.identity
            || router.parallelism != p
            || router.sent.len() != usize::from(p)
            || owners.len() != usize::from(p)
        {
            return Err(error("router/owner preparation set mismatch"));
        }
        let mut groups = BTreeMap::new();
        for (owner, s) in owners.iter().enumerate() {
            if s.version != 1
                || s.profile != "keyed_owner"
                || s.spec_sha256 != self.plan.identity
                || s.owner != owner as u16
                || s.parallelism != p
                || s.logical_eof != router.ports.iter().map(|p| p.ended).collect::<Vec<_>>()
                || s.received != router.sent[owner]
                || s.output != self.received[owner]
            {
                return Err(error("owner input/output receipts or EOF do not match"));
            }
            for g in &s.groups {
                if self.plan.spec.layout.owner(g.key_group)? != s.owner
                    || g.owner != s.owner
                    || groups.insert(g.key_group, g.clone()).is_some()
                {
                    return Err(error(
                        "prepared group missing, duplicated or on wrong owner",
                    ));
                }
                if self.positions.get(&g.key_group).copied().unwrap_or(0) != g.state.emitted {
                    return Err(error("owner prepared output is not fully received"));
                }
            }
        }
        if router.dispatched.len() != groups.len()
            || router
                .dispatched
                .windows(2)
                .any(|w| w[0].group >= w[1].group)
            || router
                .dispatched
                .iter()
                .any(|d| groups.get(&d.group).is_none_or(|g| g.routed != d.inputs))
            || self.positions.keys().any(|g| !groups.contains_key(g))
        {
            return Err(error("routed group history does not match prepared state"));
        }
        let point = KeyedStageSnapshot {
            version: 1,
            profile: "keyed_change_stage".into(),
            spec_sha256: self.plan.identity.clone(),
            routing_version: self.plan.spec.layout.version,
            max_parallelism: self.plan.spec.layout.groups,
            parallelism: p,
            stage_id: self.plan.stage,
            ports: router.ports.clone(),
            received: router.received.clone(),
            filtered: router.filtered.clone(),
            output: self.output.clone(),
            ledger: router.ledger.clone(),
            groups: groups.into_values().collect(),
        };
        self.plan.validate_image(&point)?;
        Ok(point)
    }
}

//! One independently executable state owner. Its state and memory consist only
//! of the groups assigned to this owner; it never opens the router's ledger.
use crate::{
    change_graph::{ChangeFlow, ChangeProgramRuntime},
    keyed_cut::{KeyedProgramCut, KeyedStageSnapshot, OwnerSnapshot, RoutedFlow},
    keyed_plan::KeyedStagePlan,
};
use lume_application::*;
use lume_core::*;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};
fn error(s: &str) -> Error {
    Error::validation(s)
}
fn check(c: &dyn ExecutionControl) -> Result<()> {
    if c.cancelled() {
        Err(Error::new(ErrorCode::Cancelled, "keyed owner cancelled"))
    } else {
        Ok(())
    }
}
struct Group {
    program: ChangeProgramRuntime,
    routed: Vec<ChangeFlow>,
}
pub struct KeyedOwner {
    plan: KeyedStagePlan,
    owner: u16,
    working: PathBuf,
    groups: BTreeMap<u16, Group>,
    logical_eof: Vec<bool>,
    received: RoutedFlow,
    output: RoutedFlow,
    active: Option<u16>,
    failed: bool,
}
impl KeyedOwner {
    pub fn open(
        plan: KeyedStagePlan,
        owner: u16,
        working: &Path,
        saved: Option<&KeyedStageSnapshot>,
        control: &dyn ExecutionControl,
    ) -> Result<Self> {
        check(control)?;
        plan.spec.layout.range(owner)?;
        if let Some(s) = saved {
            plan.validate_image(s)?;
        }
        let eof = saved.map_or_else(
            || vec![false; plan.spec.routes.len()],
            |s| s.ports.iter().map(|p| p.ended).collect(),
        );
        let mut r = Self {
            plan,
            owner,
            working: working.into(),
            groups: BTreeMap::new(),
            logical_eof: eof,
            received: RoutedFlow::default(),
            output: RoutedFlow::default(),
            active: None,
            failed: false,
        };
        if let Some(s) = saved {
            for g in &s.groups {
                if r.plan.spec.layout.owner(g.key_group)? != owner {
                    continue;
                }
                let mut program = r.open_group(g.key_group, Some(&g.state), control)?;
                if g.state
                    .ports
                    .iter()
                    .enumerate()
                    .any(|(input, p)| p.ended != r.ended(input))
                {
                    return Err(error("owner restored EOF differs from logical inputs"));
                }
                let plan = &r.plan;
                program.visit_inputs(
                    |input, row, _| {
                        let port = plan
                            .spec
                            .routes
                            .iter()
                            .position(|r| r.input == input)
                            .ok_or_else(|| error("unknown owner state input"))?;
                        if plan.group_for(port, row)? != g.key_group {
                            return Err(error("restored state belongs to another group"));
                        }
                        Ok(())
                    },
                    control,
                )?;
                r.groups.insert(
                    g.key_group,
                    Group {
                        program,
                        routed: g.routed.clone(),
                    },
                );
            }
        }
        Ok(r)
    }
    pub fn plan(&self) -> &KeyedStagePlan {
        &self.plan
    }
    pub fn stats(&self) -> Result<StateStats> {
        let mut result = StateStats::default();
        for g in self.groups.values() {
            let s = g.program.stats()?;
            result.entries = result.entries.saturating_add(s.entries);
            result.logical_bytes = result.logical_bytes.saturating_add(s.logical_bytes);
            result.disk_bytes = result.disk_bytes.saturating_add(s.disk_bytes);
            result.cache_bytes = result.cache_bytes.saturating_add(s.cache_bytes);
        }
        Ok(result)
    }
    pub fn owner(&self) -> u16 {
        self.owner
    }
    pub fn received(&self) -> &RoutedFlow {
        &self.received
    }
    pub fn output(&self) -> &RoutedFlow {
        &self.output
    }
    pub fn logical_eof(&self) -> &[bool] {
        &self.logical_eof
    }
    pub fn idle(&self) -> bool {
        !self.failed && self.active.is_none() && self.groups.values().all(|g| g.program.idle())
    }
    pub fn complete(&self) -> bool {
        self.idle()
            && self.logical_eof.iter().all(|e| *e)
            && self.groups.values().all(|g| g.program.complete())
    }
    fn ended(&self, input: usize) -> bool {
        self.plan
            .spec
            .routes
            .iter()
            .zip(&self.logical_eof)
            .filter(|(r, _)| r.input == input)
            .all(|(_, e)| *e)
    }
    fn open_group(
        &self,
        group: u16,
        saved: Option<&crate::change_graph::ChangeGraphSnapshot>,
        control: &dyn ExecutionControl,
    ) -> Result<ChangeProgramRuntime> {
        if self.plan.spec.layout.owner(group)? != self.owner {
            return Err(error("group belongs to another owner"));
        }
        ChangeProgramRuntime::open_keyed(
            self.plan.spec.program.clone(),
            &self.plan.group_config,
            &self.working.join(format!("group-{group}")),
            saved,
            control,
            (&self.plan.identity, group),
        )
    }
    pub fn push(&mut self, r: KeyedInput, control: &dyn ExecutionControl) -> Result<()> {
        if !self.idle() {
            return Err(error("owner has pending or failed work"));
        }
        let result = self.begin(r, control);
        if result.is_err() {
            self.failed = true;
        }
        result
    }
    fn begin(&mut self, r: KeyedInput, control: &dyn ExecutionControl) -> Result<()> {
        check(control)?;
        let route = self
            .plan
            .spec
            .routes
            .get(r.source_port)
            .ok_or_else(|| error("unknown routed source"))?;
        let input = route.input;
        if self.logical_eof[r.source_port]
            || self.plan.spec.layout.owner(r.group)? != self.owner
            || self.plan.group_for(r.source_port, &r.change.row)? != r.group
            || self.plan.spec.original.ports[r.source_port].mode == ChangelogMode::Append
                && r.change.op != RowOp::Insert
            || self.received.count.checked_add(1) != Some(r.sequence)
        {
            return Err(error("owner route, stream or EOF mismatch"));
        }
        if !self.groups.contains_key(&r.group) {
            if r.group_sequence != 1 {
                return Err(error("new group skips logical input"));
            }
            let mut program = self.open_group(r.group, None, control)?;
            for p in 0..self.plan.spec.program.ports.len() {
                if self.ended(p) {
                    program.end(p, 0)?;
                }
            }
            self.groups.insert(
                r.group,
                Group {
                    program,
                    routed: vec![ChangeFlow::default(); self.plan.spec.program.ports.len()],
                },
            );
        }
        let g = self.groups.get_mut(&r.group).unwrap();
        if g.routed[input].count.checked_add(1) != Some(r.group_sequence) {
            return Err(error("owner group sequence gap/replay"));
        }
        g.program
            .push(input, r.group_sequence, r.change.clone(), control)?;
        g.routed[input].observe(&r.change)?;
        self.received.input(&r)?;
        self.active = Some(r.group);
        Ok(())
    }
    pub fn next(&mut self, control: &dyn ExecutionControl) -> Result<Option<KeyedOutput>> {
        if self.failed {
            return Err(error("owner must restore after failure"));
        }
        check(control)?;
        let Some(group) = self.active else {
            return Ok(None);
        };
        let result = (|| {
            let g = self.groups.get_mut(&group).unwrap();
            let change = g.program.next(control)?;
            if g.program.idle() {
                self.active = None;
            }
            if let Some(change) = change {
                let record = KeyedOutput {
                    sequence: self
                        .output
                        .count
                        .checked_add(1)
                        .ok_or_else(|| error("owner output overflow"))?,
                    group,
                    group_sequence: g.program.emitted(),
                    change,
                };
                self.output.output(&record)?;
                Ok(Some(record))
            } else {
                Ok(None)
            }
        })();
        if result.is_err() {
            self.failed = true;
        }
        result
    }
    pub fn end_source(&mut self, source: usize, control: &dyn ExecutionControl) -> Result<()> {
        if !self.idle() {
            return Err(error("owner EOF has pending work"));
        }
        check(control)?;
        let e = self
            .logical_eof
            .get_mut(source)
            .ok_or_else(|| error("unknown owner EOF source"))?;
        if *e {
            return Err(error("owner logical EOF duplicated"));
        }
        *e = true;
        for input in 0..self.plan.spec.program.ports.len() {
            if self.ended(input) {
                for g in self.groups.values_mut() {
                    g.program.end(input, g.routed[input].count)?;
                }
            }
        }
        Ok(())
    }
    pub fn snapshot(
        &mut self,
        path: &Path,
        id: u64,
        control: &dyn ExecutionControl,
    ) -> Result<OwnerSnapshot> {
        if !self.idle() {
            return Err(error("owner snapshot is not at a boundary"));
        }
        check(control)?;
        let mut groups = vec![];
        for (group, g) in &mut self.groups {
            groups.push(KeyedProgramCut {
                key_group: *group,
                owner: self.owner,
                state: g
                    .program
                    .snapshot(&path.join(format!("group-{group}")), id, control)?,
                routed: g.routed.clone(),
            });
        }
        Ok(OwnerSnapshot {
            version: 1,
            profile: "keyed_owner".into(),
            spec_sha256: self.plan.identity.clone(),
            parallelism: self.plan.spec.layout.parallelism,
            owner: self.owner,
            logical_eof: self.logical_eof.clone(),
            received: self.received.clone(),
            output: self.output.clone(),
            groups,
        })
    }
    pub fn materialized_rows(
        &mut self,
        emit: &mut dyn FnMut(&[Value], u64) -> Result<()>,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        if !self.idle() {
            return Err(error("owner materialization has pending work"));
        }
        for g in self.groups.values_mut() {
            g.program.materialized_rows(emit, control)?;
        }
        Ok(())
    }
}

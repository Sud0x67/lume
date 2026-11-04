//! Key-group state fragments and portable rescale cuts. This is an execution
//! component, not a Worker/SQL job checkpoint or distributed deployment claim.
use crate::keyed_plan::{ended, preprocess};
use crate::{
    change_graph::{ChangeFlow, ChangeGraphSnapshot, ChangeProgramRuntime, PortCut},
    change_ledger::Ledger,
    change_tally::ChangeTally,
    columnar::arrow_error,
    scalar::eval,
    state_row::validate_row,
};
use lume_application::*;
use lume_core::*;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

pub use crate::keyed_cut::{KeyedProgramCut, KeyedStageSnapshot};
struct Group {
    program: ChangeProgramRuntime,
    routed: Vec<ChangeFlow>,
}
pub struct KeyedStageRuntime {
    spec: KeyedChangeStage,
    identity: String,
    stage: usize,
    config: SessionConfig,
    group_config: SessionConfig,
    working: PathBuf,
    ledger: Ledger,
    ports: Vec<PortCut>,
    received: Vec<ChangeFlow>,
    filtered: Vec<ChangeFlow>,
    output: ChangeFlow,
    groups: BTreeMap<u16, Group>,
    active: Option<u16>,
    failed: bool,
}
fn check(control: &dyn ExecutionControl) -> Result<()> {
    if control.cancelled() {
        Err(Error::new(ErrorCode::Cancelled, "keyed stage cancelled"))
    } else {
        Ok(())
    }
}
fn error(message: &str) -> Error {
    Error::validation(message)
}
impl KeyedStageRuntime {
    pub fn open(
        graph: &ChangeGraph,
        stage: usize,
        layout: KeyGroupLayout,
        config: &SessionConfig,
        working: &Path,
        saved: Option<&KeyedStageSnapshot>,
        control: &dyn ExecutionControl,
    ) -> Result<Self> {
        check(control)?;
        let planned = crate::keyed_plan::KeyedStagePlan::new(graph, stage, layout, config)?;
        let spec = planned.spec;
        let identity = planned.identity;
        let ledger_budget = planned.ledger_budget;
        let group_config = planned.group_config;
        let instances = if spec.keyed {
            usize::from(spec.layout.groups)
        } else {
            1
        };
        if let Some(s) = saved {
            let prior = KeyGroupLayout {
                version: s.routing_version,
                groups: s.max_parallelism,
                parallelism: s.parallelism,
            };
            prior.validate()?;
            if s.version != 1
                || s.profile != "keyed_change_stage"
                || s.spec_sha256 != identity
                || s.max_parallelism != spec.layout.groups
                || s.stage_id != stage
                || s.ports.len() != spec.original.ports.len()
                || s.received.len() != s.ports.len()
                || s.filtered.len() != s.ports.len()
                || s.filtered
                    .iter()
                    .zip(&s.received)
                    .any(|(f, r)| f.count > r.count || f.count == 0 && f.sha256 != [0; 32])
                || s.groups.len() > instances
                || (!spec.keyed && s.parallelism != 1)
                || s.received.iter().zip(&s.ports).any(|(f, p)| {
                    f.count != p.sequence
                        || p.tally.total().ok() != Some(p.sequence)
                        || f.count == 0 && f.sha256 != [0; 32]
                })
                || s.groups
                    .windows(2)
                    .any(|g| g[0].key_group >= g[1].key_group)
                || s.groups.iter().any(|g| {
                    prior.owner(g.key_group).ok() != Some(g.owner)
                        || !spec.keyed && g.key_group != 0
                })
                || s.output.count == 0 && s.output.sha256 != [0; 32]
            {
                return Err(error(
                    "keyed stage snapshot profile, routing, identity or ownership mismatch",
                ));
            }
        }
        let ledger = Ledger::open(
            config,
            ledger_budget,
            Some(&working.join("router")),
            saved.map(|s| &s.ledger),
            control,
        )?;
        let count = spec.original.ports.len();
        let mut result = Self {
            spec,
            identity,
            stage,
            config: config.clone(),
            group_config,
            working: working.into(),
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
            output: saved.map_or_else(ChangeFlow::default, |s| s.output.clone()),
            groups: BTreeMap::new(),
            active: None,
            failed: false,
        };
        if let Some(s) = saved {
            let mut output_count = 0u64;
            for g in &s.groups {
                check(control)?;
                if g.state.version != 3
                    || g.state.flows.as_ref().map(|f| &f.inputs) != Some(&g.routed)
                    || g.routed.len() != result.spec.program.ports.len()
                {
                    return Err(error(
                        "keyed program routing history is missing or inconsistent",
                    ));
                }
                for (input, port) in g.state.ports.iter().enumerate() {
                    if port.ended != ended(&result.spec, &result.ports, input) {
                        return Err(error("keyed program EOF disagrees with router"));
                    }
                }
                let program = result.open_group(g.key_group, Some(&g.state), control)?;
                output_count = output_count
                    .checked_add(g.state.emitted)
                    .ok_or_else(|| error("keyed output count overflow"))?;
                result.groups.insert(
                    g.key_group,
                    Group {
                        program,
                        routed: g.routed.clone(),
                    },
                );
            }
            if output_count != s.output.count {
                return Err(error("keyed output cursor disagrees with fragment outputs"));
            }
            result.audit(control)?;
        }
        Ok(result)
    }
    pub fn plan(&self) -> &KeyedChangeStage {
        &self.spec
    }
    pub fn idle(&self) -> bool {
        !self.failed && self.active.is_none() && self.groups.values().all(|g| g.program.idle())
    }
    pub fn complete(&self) -> bool {
        self.idle()
            && self.ports.iter().all(|p| p.ended)
            && self.groups.values().all(|g| g.program.complete())
    }
    pub fn port_cuts(&self) -> &[PortCut] {
        &self.ports
    }
    pub fn stats(&self) -> Result<StateStats> {
        let mut result = self.ledger.stats()?;
        for g in self.groups.values() {
            let s = g.program.stats()?;
            result.entries = result.entries.saturating_add(s.entries);
            result.logical_bytes = result.logical_bytes.saturating_add(s.logical_bytes);
            result.disk_bytes = result.disk_bytes.saturating_add(s.disk_bytes);
            result.cache_bytes = result.cache_bytes.saturating_add(s.cache_bytes);
        }
        Ok(result)
    }
    pub fn emitted(&self) -> u64 {
        self.output.count
    }
    pub fn received(&self) -> &[ChangeFlow] {
        &self.received
    }
    pub fn output_flow(&self) -> &ChangeFlow {
        &self.output
    }
    pub fn output_tally(&self) -> Result<ChangeTally> {
        let mut tally = ChangeTally::default();
        for group in self.groups.values() {
            tally.merge(group.program.output_tally())?;
        }
        Ok(tally)
    }
    pub fn group_owners(&self) -> Result<Vec<(u16, u16)>> {
        self.groups
            .keys()
            .map(|g| Ok((*g, self.spec.layout.owner(*g)?)))
            .collect()
    }
    fn open_group(
        &self,
        group: u16,
        saved: Option<&ChangeGraphSnapshot>,
        control: &dyn ExecutionControl,
    ) -> Result<ChangeProgramRuntime> {
        self.spec.layout.owner(group)?;
        ChangeProgramRuntime::open_keyed(
            self.spec.program.clone(),
            &self.group_config,
            &self.working.join(format!("key-group-{group}")),
            saved,
            control,
            (&self.identity, group),
        )
    }
    fn ensure_group(&mut self, group: u16, control: &dyn ExecutionControl) -> Result<()> {
        if !self.groups.contains_key(&group) {
            let mut program = self.open_group(group, None, control)?;
            for input in 0..self.spec.program.ports.len() {
                if ended(&self.spec, &self.ports, input) {
                    program.end(input, 0)?;
                }
            }
            self.groups.insert(
                group,
                Group {
                    program,
                    routed: vec![ChangeFlow::default(); self.spec.program.ports.len()],
                },
            );
        }
        Ok(())
    }
    pub fn push(
        &mut self,
        port: usize,
        sequence: u64,
        change: Change,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        if !self.idle() {
            return Err(error("keyed stage has pending or failed work"));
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
    ) -> Result<()> {
        check(control)?;
        let p = self
            .ports
            .get(port)
            .ok_or_else(|| error("unknown keyed input"))?;
        if p.ended
            || p.sequence.checked_add(1) != Some(sequence)
            || self.spec.original.ports[port].mode == ChangelogMode::Append
                && change.op != RowOp::Insert
        {
            return Err(error("keyed input sequence, mode or EOF violation"));
        }
        let node = self.spec.original.ports[port].node;
        validate_row(&change.row, &self.spec.original.nodes[node].schema)?;
        self.received[port].observe(&change)?;
        let normalized = self.ledger.push(port, &change, control)?;
        self.ports[port].sequence = sequence;
        self.ports[port].tally.observe(&normalized)?;
        if let Some((group, input, row)) = preprocess(
            &self.spec,
            port,
            &normalized.row,
            self.config.memory_limit_bytes / 4,
        )? {
            self.ensure_group(group, control)?;
            let g = self.groups.get_mut(&group).unwrap();
            let routed = Change {
                op: normalized.op,
                row,
            };
            let next = g.routed[input]
                .count
                .checked_add(1)
                .ok_or_else(|| error("keyed route sequence overflow"))?;
            g.routed[input].observe(&routed)?;
            g.program.push(input, next, routed, control)?;
            self.active = Some(group);
        } else {
            self.filtered[port].observe(&normalized)?;
        }
        Ok(())
    }
    pub fn next(&mut self, control: &dyn ExecutionControl) -> Result<Option<Change>> {
        if self.failed {
            return Err(error("keyed stage must restore after failure"));
        }
        let Some(group) = self.active else {
            check(control)?;
            return Ok(None);
        };
        let result = (|| {
            let g = self.groups.get_mut(&group).unwrap();
            let output = g.program.next(control)?;
            if g.program.idle() {
                self.active = None;
            }
            if let Some(c) = &output {
                self.output.observe(c)?;
            }
            Ok(output)
        })();
        if result.is_err() {
            self.failed = true;
        }
        result
    }
    pub fn end(
        &mut self,
        port: usize,
        sequence: u64,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        if !self.idle() {
            return Err(error("keyed EOF requires a drained stage"));
        }
        check(control)?;
        let p = self
            .ports
            .get_mut(port)
            .ok_or_else(|| error("unknown keyed EOF input"))?;
        if p.sequence != sequence {
            return Err(error("keyed EOF cursor mismatch"));
        }
        p.ended = true;
        for input in 0..self.spec.program.ports.len() {
            if ended(&self.spec, &self.ports, input) {
                for g in self.groups.values_mut() {
                    g.program.end(input, g.routed[input].count)?;
                }
            }
        }
        Ok(())
    }
    fn audit(&mut self, control: &dyn ExecutionControl) -> Result<()> {
        let count = |flows: &[ChangeFlow]| {
            flows.iter().try_fold(0u64, |n, f| {
                n.checked_add(f.count)
                    .ok_or_else(|| error("keyed flow total overflow"))
            })
        };
        let routed = self.groups.values().try_fold(0u64, |n, g| {
            n.checked_add(count(&g.routed)?)
                .ok_or_else(|| error("keyed route total overflow"))
        })?;
        if routed.checked_add(count(&self.filtered)?) != Some(count(&self.received)?) {
            return Err(error(
                "keyed routing/filtered history does not conserve input",
            ));
        }
        let mut raw = vec![ChangeTally::default(); self.ports.len()];
        let mut expected: BTreeMap<(u16, usize), ChangeTally> = BTreeMap::new();
        let spec = &self.spec;
        let budget = self.config.memory_limit_bytes / 4;
        self.ledger.scan(
            |port, row, count| {
                let input = spec
                    .original
                    .ports
                    .get(port)
                    .ok_or_else(|| error("router ledger has unknown input"))?;
                validate_row(row, &spec.original.nodes[input.node].schema)?;
                raw[port].record(true, row, count)?;
                if let Some((group, input, row)) = preprocess(spec, port, row, budget)? {
                    expected
                        .entry((group, input))
                        .or_default()
                        .record(true, &row, count)?;
                }
                Ok(())
            },
            control,
        )?;
        for (raw, port) in raw.iter().zip(&self.ports) {
            if !raw.same_live(&port.tally)? {
                return Err(error("router input multiset differs from saved cut"));
            }
        }
        for (group, g) in &mut self.groups {
            let mut actual = vec![ChangeTally::default(); spec.program.ports.len()];
            g.program.visit_inputs(
                |port, row, count| {
                    let route = spec
                        .routes
                        .iter()
                        .find(|r| r.input == port)
                        .ok_or_else(|| error("fragment ledger has unknown input"))?;
                    let routed = if spec.keyed {
                        spec.layout.key_group(
                            &route
                                .keys
                                .iter()
                                .map(|e| eval(e, row))
                                .collect::<Result<Vec<_>>>()?,
                        )?
                    } else {
                        0
                    };
                    if routed != *group {
                        return Err(error("state belongs to a different key group"));
                    }
                    actual[port].record(true, row, count)
                },
                control,
            )?;
            for (input, actual) in actual.iter().enumerate() {
                if !actual.same_live(&expected.remove(&(*group, input)).unwrap_or_default())? {
                    return Err(error("routed multiset differs from fragment state"));
                }
            }
        }
        if expected.values().any(|t| t.live().ok() != Some(0)) {
            return Err(error("router cut is missing live key groups"));
        }
        Ok(())
    }
    pub fn snapshot(
        &mut self,
        directory: &Path,
        id: u64,
        control: &dyn ExecutionControl,
    ) -> Result<KeyedStageSnapshot> {
        if !self.idle() {
            return Err(error("keyed snapshot requires a complete boundary"));
        }
        check(control)?;
        self.audit(control)?;
        let mut groups = vec![];
        for (group, g) in &mut self.groups {
            groups.push(KeyedProgramCut {
                key_group: *group,
                owner: self.spec.layout.owner(*group)?,
                state: g.program.snapshot(
                    &directory.join(format!("group-{group}")),
                    id,
                    control,
                )?,
                routed: g.routed.clone(),
            });
        }
        let path = directory.join("router");
        std::fs::create_dir_all(&path).map_err(arrow_error)?;
        let ledger = self.ledger.snapshot(&path, id, control)?;
        Ok(KeyedStageSnapshot {
            version: 1,
            profile: "keyed_change_stage".into(),
            spec_sha256: self.identity.clone(),
            routing_version: self.spec.layout.version,
            max_parallelism: self.spec.layout.groups,
            parallelism: self.spec.layout.parallelism,
            stage_id: self.stage,
            ports: self.ports.clone(),
            received: self.received.clone(),
            filtered: self.filtered.clone(),
            output: self.output.clone(),
            ledger,
            groups,
        })
    }
    pub fn materialized_rows(
        &mut self,
        emit: &mut dyn FnMut(&[Value], u64) -> Result<()>,
        control: &dyn ExecutionControl,
    ) -> Result<()> {
        if !self.idle() {
            return Err(error("keyed materialization requires a complete boundary"));
        }
        for group in self.groups.values_mut() {
            group.program.materialized_rows(emit, control)?;
        }
        Ok(())
    }
}

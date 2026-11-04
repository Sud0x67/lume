//! Canonical shared planning and budgets for routers and state owners.
use crate::{
    change_graph::{self, ChangeProgramRuntime, PortCut},
    columnar::arrow_error,
    scalar::eval,
    state_row::validate_row,
};
use lume_application::*;
use lume_core::*;
use sha2::{Digest, Sha256};
fn error(message: &str) -> Error {
    Error::validation(message)
}
#[derive(Clone)]
pub struct KeyedStagePlan {
    pub(crate) spec: KeyedChangeStage,
    pub(crate) identity: String,
    pub(crate) stage: usize,
    pub(crate) config: SessionConfig,
    pub(crate) group_config: SessionConfig,
    pub(crate) ledger_budget: usize,
}
impl KeyedStagePlan {
    pub(crate) fn validate_image(&self, s: &crate::keyed_cut::KeyedStageSnapshot) -> Result<()> {
        let old = KeyGroupLayout {
            version: s.routing_version,
            groups: s.max_parallelism,
            parallelism: s.parallelism,
        };
        old.validate()?;
        if s.version != 1
            || s.profile != "keyed_change_stage"
            || s.spec_sha256 != self.identity
            || s.stage_id != self.stage
            || s.max_parallelism != self.spec.layout.groups
            || !self.spec.keyed && s.parallelism != 1
            || s.ports.len() != self.spec.original.ports.len()
            || s.received.len() != s.ports.len()
            || s.filtered.len() != s.ports.len()
            || s.groups.len()
                > if self.spec.keyed {
                    usize::from(old.groups)
                } else {
                    1
                }
            || s.groups
                .windows(2)
                .any(|g| g[0].key_group >= g[1].key_group)
            || s.groups.iter().any(|g| {
                old.owner(g.key_group).ok() != Some(g.owner)
                    || !self.spec.keyed && g.key_group != 0
                    || g.state.version != 3
                    || g.state.ports.len() != self.spec.program.ports.len()
                    || g.routed.len() != self.spec.program.ports.len()
                    || g.state.flows.as_ref().map(|f| &f.inputs) != Some(&g.routed)
            })
        {
            return Err(error(
                "owner/router image identity, routing or topology mismatch",
            ));
        }
        let mut incoming = 0u64;
        let mut routed = 0u64;
        let mut filtered = 0u64;
        let mut output = 0u64;
        for (p, (f, drop)) in s.ports.iter().zip(s.received.iter().zip(&s.filtered)) {
            if p.sequence != f.count
                || p.tally.total()? != f.count
                || drop.count > f.count
                || f.count == 0 && f.sha256 != [0; 32]
                || drop.count == 0 && drop.sha256 != [0; 32]
            {
                return Err(error("router input cut is inconsistent"));
            }
            incoming = incoming
                .checked_add(f.count)
                .ok_or_else(|| error("router history overflow"))?;
            filtered = filtered
                .checked_add(drop.count)
                .ok_or_else(|| error("router history overflow"))?;
        }
        for g in &s.groups {
            for f in &g.routed {
                routed = routed
                    .checked_add(f.count)
                    .ok_or_else(|| error("routed history overflow"))?;
            }
            output = output
                .checked_add(g.state.emitted)
                .ok_or_else(|| error("owner output overflow"))?;
        }
        if routed.checked_add(filtered) != Some(incoming)
            || output != s.output.count
            || output == 0 && s.output.sha256 != [0; 32]
        {
            return Err(error(
                "router/owner image histories do not conserve changes",
            ));
        }
        Ok(())
    }
    pub fn new(
        graph: &ChangeGraph,
        stage: usize,
        layout: KeyGroupLayout,
        config: &SessionConfig,
    ) -> Result<Self> {
        let stages = ChangeStages::compile(graph)?;
        let original = stages
            .stages
            .get(stage)
            .ok_or_else(|| error("unknown keyed stage"))?;
        let spec = KeyedChangeStage::compile(original, layout)?;
        ChangeProgramRuntime::validate_types(&spec.original)?;
        ChangeProgramRuntime::validate_types(&spec.program)?;
        let identity = format!(
            "{:x}",
            Sha256::digest(
                serde_json::to_vec(&(
                    1u32,
                    "keyed_change_stage",
                    change_graph::graph_fingerprint(graph)?,
                    stage,
                    spec.layout.version,
                    spec.layout.groups,
                    spec.keyed,
                ))
                .map_err(arrow_error)?
            )
        );
        let instances = if spec.keyed {
            usize::from(spec.layout.groups)
        } else {
            1
        };
        let ledger_budget = config.memory_limit_bytes / 8;
        let group_budget = (config.memory_limit_bytes - ledger_budget) / instances;
        let components = 1 + spec
            .program
            .nodes
            .iter()
            .filter(|n| matches!(n.op, ChangeOp::Join { .. } | ChangeOp::Aggregate { .. }))
            .count();
        if ledger_budget < 262144 || group_budget / (components * 2) < 262144 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "key-group programs and router exceed stage memory budget",
            ));
        }

        let mut group_config = config.clone();
        group_config.memory_limit_bytes = group_budget;
        group_config.state.cache_bytes = group_config.state.cache_bytes.min(group_budget / 8);
        Ok(Self {
            spec,
            identity,
            stage,
            config: config.clone(),
            group_config,
            ledger_budget,
        })
    }
    pub fn spec(&self) -> &KeyedChangeStage {
        &self.spec
    }
    pub fn identity(&self) -> &str {
        &self.identity
    }
    pub fn stage_id(&self) -> usize {
        self.stage
    }
    pub fn owner_memory_budget(&self, owner: u16) -> Result<usize> {
        let range = self.spec.layout.range(owner)?;
        let groups = if self.spec.keyed {
            usize::from(range.last - range.first + 1)
        } else {
            1
        };
        groups
            .checked_mul(self.group_config.memory_limit_bytes)
            .ok_or_else(|| error("owner memory reservation overflow"))
    }
    pub fn input_schema(&self, source_port: usize) -> Result<&Schema> {
        let r = self
            .spec
            .routes
            .get(source_port)
            .ok_or_else(|| error("unknown keyed source port"))?;
        Ok(&self.spec.program.nodes[self.spec.program.ports[r.input].node].schema)
    }
    pub fn output_schema(&self) -> &Schema {
        &self.spec.program.nodes[self.spec.program.root].schema
    }
    pub fn group_for(&self, source_port: usize, row: &[Value]) -> Result<u16> {
        validate_row(row, self.input_schema(source_port)?)?;
        if !self.spec.keyed {
            return Ok(0);
        }
        self.spec.layout.key_group(
            &self.spec.routes[source_port]
                .keys
                .iter()
                .map(|e| eval(e, row))
                .collect::<Result<Vec<_>>>()?,
        )
    }
}
pub(crate) fn preprocess(
    spec: &KeyedChangeStage,
    port: usize,
    row: &[Value],
    budget: usize,
) -> Result<Option<(u16, usize, Vec<Value>)>> {
    let route = spec
        .routes
        .get(port)
        .ok_or_else(|| error("unknown keyed stage input"))?;
    let mut row = row.to_vec();
    for transform in &route.transforms {
        let Some(mapped) = change_graph::map_row(transform, &row, budget)? else {
            return Ok(None);
        };
        row = mapped;
    }
    let input = &spec.program.ports[route.input];
    validate_row(&row, &spec.program.nodes[input.node].schema)?;
    let group = if spec.keyed {
        let keys = route
            .keys
            .iter()
            .map(|e| eval(e, &row))
            .collect::<Result<Vec<_>>>()?;
        spec.layout.key_group(&keys)?
    } else {
        0
    };
    Ok(Some((group, route.input, row)))
}
pub(crate) fn ended(spec: &KeyedChangeStage, ports: &[PortCut], input: usize) -> bool {
    spec.routes
        .iter()
        .zip(ports)
        .filter(|(r, _)| r.input == input)
        .all(|(_, p)| p.ended)
}

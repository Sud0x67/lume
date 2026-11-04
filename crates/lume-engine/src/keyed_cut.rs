//! Portable keyed state DTOs, independent of task/transport lifecycles.
use crate::{
    change_graph::{ChangeFlow, ChangeGraphSnapshot, PortCut},
    state,
};
use crate::{columnar::arrow_error, wire::v1};
use lume_core::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Exact records on one attempt-local ordered owner stream, including routing
/// metadata. Plain row hashes cannot detect a changed input/group tag.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutedFlow {
    pub count: u64,
    pub sha256: [u8; 32],
}
impl RoutedFlow {
    fn observe(
        &mut self,
        sequence: u64,
        tag: &str,
        group: u16,
        port: Option<usize>,
        position: u64,
        change: &Change,
    ) -> Result<()> {
        let next = self
            .count
            .checked_add(1)
            .ok_or_else(|| Error::validation("owner stream sequence overflow"))?;
        if sequence != next {
            return Err(Error::validation("owner stream sequence gap/replay"));
        }
        let op = match change.op {
            RowOp::Insert => 0,
            RowOp::UpdateBefore => 1,
            RowOp::UpdateAfter => 2,
            RowOp::Delete => 3,
        };
        let bytes = serde_json::to_vec(&(
            1u32,
            tag,
            sequence,
            self.sha256,
            group,
            port,
            position,
            op,
            change.row.iter().map(v1::Value::from).collect::<Vec<_>>(),
        ))
        .map_err(arrow_error)?;
        self.sha256 = Sha256::digest(bytes).into();
        self.count = next;
        Ok(())
    }
    pub fn input(&mut self, r: &KeyedInput) -> Result<()> {
        self.observe(
            r.sequence,
            "keyed_owner_input",
            r.group,
            Some(r.source_port),
            r.group_sequence,
            &r.change,
        )
    }
    pub fn output(&mut self, r: &KeyedOutput) -> Result<()> {
        self.observe(
            r.sequence,
            "keyed_owner_output",
            r.group,
            None,
            r.group_sequence,
            &r.change,
        )
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DispatchedGroup {
    pub group: u16,
    pub inputs: Vec<ChangeFlow>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouterSnapshot {
    pub version: u32,
    pub profile: String,
    pub spec_sha256: String,
    pub parallelism: u16,
    pub ports: Vec<PortCut>,
    pub received: Vec<ChangeFlow>,
    pub filtered: Vec<ChangeFlow>,
    pub ledger: state::StateSnapshot,
    pub dispatched: Vec<DispatchedGroup>,
    pub sent: Vec<RoutedFlow>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OwnerSnapshot {
    pub version: u32,
    pub profile: String,
    pub spec_sha256: String,
    pub parallelism: u16,
    pub owner: u16,
    pub logical_eof: Vec<bool>,
    pub received: RoutedFlow,
    pub output: RoutedFlow,
    pub groups: Vec<KeyedProgramCut>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MergeSnapshot {
    pub version: u32,
    pub profile: String,
    pub spec_sha256: String,
    pub parallelism: u16,
    pub received: Vec<RoutedFlow>,
    pub positions: std::collections::BTreeMap<u16, u64>,
    pub output: ChangeFlow,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyedProgramCut {
    pub key_group: u16,
    pub owner: u16,
    pub state: ChangeGraphSnapshot,
    pub routed: Vec<ChangeFlow>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyedStageSnapshot {
    pub version: u32,
    pub profile: String,
    pub spec_sha256: String,
    pub routing_version: u32,
    pub max_parallelism: u16,
    pub parallelism: u16,
    pub stage_id: usize,
    pub ports: Vec<PortCut>,
    pub received: Vec<ChangeFlow>,
    pub filtered: Vec<ChangeFlow>,
    pub output: ChangeFlow,
    pub ledger: state::StateSnapshot,
    pub groups: Vec<KeyedProgramCut>,
}

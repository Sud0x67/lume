//! v21 multi-Source data/control envelopes. Existing v2/v3/v20 stay frozen.
use crate::{
    channel::{Binding, Packet},
    protocol::{v3, v7, v17},
};
use lume_application::{SnapshotCommand, SnapshotKind};
use lume_core::*;
use lume_engine::source::SourceState;
use serde::{Deserialize, Serialize};

pub const VERSION: u32 = 21;
/// The same framing with complete Kafka partition histories. Legacy raw21
/// continues to reject Kafka metadata; capability negotiation is explicit.
pub const PARTITIONED_RAW_VERSION: u32 = 33;
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Barrier {
    pub epoch: u64,
    pub snapshot: v3::Snapshot,
}
impl Barrier {
    pub fn new(epoch: u64, command: &SnapshotCommand) -> Result<Self> {
        let value = Self {
            epoch,
            snapshot: command.into(),
        };
        value.mark()?;
        Ok(value)
    }
    pub fn mark(&self) -> Result<InputBarrier> {
        let command = self.snapshot.decode()?;
        if self.epoch == 0
            || command
                .correlation_id
                .as_ref()
                .is_some_and(|s| s.is_empty() || s.len() > 256)
        {
            return Err(Error::validation("invalid global input Barrier identity"));
        }
        Ok(InputBarrier {
            epoch: self.epoch,
            purpose: match command.kind {
                SnapshotKind::Checkpoint => BarrierPurpose::Checkpoint,
                SnapshotKind::Savepoint => BarrierPurpose::Savepoint,
                SnapshotKind::Stop => BarrierPurpose::Stop,
                SnapshotKind::Final => {
                    return Err(Error::validation("Final is not a Source Barrier"));
                }
            },
            correlation_id: command.correlation_id,
        })
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Packet21 {
    pub version: u32,
    pub packet: Packet,
    pub barrier: Option<Barrier>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteSource {
    pub leaf: u16,
    pub binding: Binding,
    pub producer_url: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "role", rename_all = "snake_case", deny_unknown_fields)]
pub enum Stage {
    Source { leaf: u16, binding: Binding },
    Compute { inputs: Vec<RemoteSource> },
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Deployment {
    pub version: u32,
    pub base: v17::Base,
    pub stage: Stage,
    pub options: Option<v7::Options>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Initialize {
    pub binding: Binding,
    pub selected: Option<SourceState>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestBarrier {
    pub binding: Binding,
    pub barrier: Barrier,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceReply {
    pub version: u32,
    pub ended: bool,
    pub epoch: u64,
}

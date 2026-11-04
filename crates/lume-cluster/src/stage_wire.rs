//! Worker29 staged execution identity and task admission. Data21/28 and global
//! decision v1 remain separate version domains.
use crate::channel::Binding;
use lume_application::{SnapshotCommand, SnapshotKind};
use lume_core::*;
use lume_engine::change_stages_checkpoint::{Participant, Round, Spec};
use serde::{Deserialize, Serialize};
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Placement {
    pub coordinator_id: String,
    pub participants: Vec<Participant>,
}
impl Placement {
    pub fn validate(&self, spec: &Spec) -> Result<()> {
        Round::new(
            1,
            &SnapshotCommand {
                kind: SnapshotKind::Checkpoint,
                correlation_id: None,
            },
            self.coordinator_id.clone(),
            self.participants.clone(),
        )
        .fingerprint(spec)?;
        Ok(())
    }
    pub fn matches(&self, round: &Round) -> bool {
        self.coordinator_id == round.coordinator_id && self.participants == round.participants
    }
    pub fn binding(&self, spec: &Spec, producer: usize, consumer: usize) -> Result<Binding> {
        self.validate(spec)?;
        let p = self
            .participants
            .get(producer)
            .ok_or_else(|| Error::validation("unknown stage producer"))?;
        let c = self
            .participants
            .get(consumer)
            .ok_or_else(|| Error::validation("unknown stage consumer"))?;
        Ok(Binding {
            job_id: spec.job_id.clone(),
            edge_id: format!("change-{producer}-{consumer}"),
            coordinator_id: self.coordinator_id.clone(),
            producer_instance: p.worker_instance.clone(),
            producer_attempt: p.attempt_id.clone(),
            consumer_instance: c.worker_instance.clone(),
            consumer_attempt: c.attempt_id.clone(),
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreparedCompute {
    pub epoch: u64,
    pub stage: lume_engine::change_stages_checkpoint::StagePrepared,
    pub sources: Vec<lume_engine::change_stages_checkpoint::SourcePrepared>,
}
pub const VERSION: u32 = 29;
pub fn capabilities() -> serde_json::Value {
    serde_json::json!({"version":VERSION,"staged_sql_changes":true,"owner_heartbeat":true,"plan_wire_versions":[9],"snapshot_profile":"sql_change_stages","snapshot_version":1,"program_snapshot_version":2,"raw_data_protocol":21,"change_data_protocol":28,"release_receipt_version":1,"initial_epoch":1,"source_initial_floor":1,"execution_scope":"raw_sources_multiple_change_computes"})
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Deployment {
    pub version: u32,
    pub spec: Spec,
    pub placement: Placement,
    pub task_id: usize,
    pub endpoints: Vec<String>,
    pub directory: String,
    pub restore_from: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StatusRequest {
    pub identity: crate::protocol::Identity,
    pub ack: u64,
    pub cancel: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoundRequest {
    pub identity: crate::protocol::Identity,
    pub round: Round,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleaseRequest {
    pub identity: crate::protocol::Identity,
    pub location: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Status {
    pub version: u32,
    pub ready: bool,
    pub ended: bool,
    pub prepared: Option<PreparedCompute>,
    pub report: crate::protocol::Receipt,
    #[serde(default)]
    pub channel: Option<crate::channel::ChannelStats>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ack {
    pub version: u32,
    pub epoch: u64,
}
impl Deployment {
    pub fn stage(&self) -> Result<Option<ChangeStage>> {
        let graph = self.spec.graph()?;
        let stages = ChangeStages::compile(&graph)?;
        if self.task_id < graph.ports.len() {
            Ok(None)
        } else {
            stages
                .stages
                .get(self.task_id - graph.ports.len())
                .cloned()
                .map(Some)
                .ok_or_else(|| Error::validation("unknown staged task id"))
        }
    }
    pub fn output(&self) -> Result<Option<Binding>> {
        let graph = self.spec.graph()?;
        let stages = ChangeStages::compile(&graph)?;
        let origin = if self.task_id < graph.ports.len() {
            ChangeStageInput::Source(self.task_id)
        } else {
            ChangeStageInput::Stage(self.task_id - graph.ports.len())
        };
        let consumer = stages.stages.iter().find(|s| s.inputs.contains(&origin));
        consumer
            .map(|s| {
                self.placement
                    .binding(&self.spec, self.task_id, graph.ports.len() + s.id)
            })
            .transpose()
    }
    pub fn incoming_reservation(&self) -> Result<u64> {
        Ok(self.stage()?.map_or(0, |s| s.inputs.len() as u64) * crate::channel::RESERVATION)
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Heartbeat {
    pub identity: crate::protocol::Identity,
    pub attempts: Vec<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HeartbeatAck {
    pub version: u32,
    pub renewed: usize,
}

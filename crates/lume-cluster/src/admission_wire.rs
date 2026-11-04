//! Native admission30. Worker-issued attempts fence delayed deployment; data,
//! Plan9 and the global SQL cut retain their independent versions.
use crate::{protocol, stage_wire};
use serde::{Deserialize, Serialize};
pub const VERSION: u32 = 30;
pub const CAPACITY: usize = 512;
pub const VALIDATION_BYTES: u64 = 64 * 1024 * 1024;
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Prepare {
    pub version: u32,
    pub identity: protocol::Identity,
    pub request_id: String,
    pub job_id: String,
    pub task_id: usize,
    pub spec_sha256: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ticket {
    pub version: u32,
    pub attempt_id: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Deployment {
    pub version: u32,
    pub task: stage_wire::Deployment,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Status {
    pub version: u32,
    pub validating: bool,
    pub task: stage_wire::Status,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Retirement {
    pub version: u32,
    pub fenced: bool,
    pub done: bool,
    pub validating: bool,
}
pub fn capabilities() -> serde_json::Value {
    serde_json::json!({"version":30,"admission_fencing":true,"worker_issued_attempts":true,"async_validation":true,"validation_reservation_bytes":VALIDATION_BYTES,"ticket_capacity":CAPACITY,"ticket_lease_ms":protocol::LEASE_MS,"task_status_version":29,"plan_wire_versions":[9],"raw_data_protocol":21,"change_data_protocol":28,"snapshot_profile":"sql_change_stages","snapshot_version":1})
}

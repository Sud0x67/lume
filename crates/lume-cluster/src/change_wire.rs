//! Whole-plan changing SQL admission. Native snapshots remain independent of CPF.
use crate::protocol::v17;
use lume_engine::{checkpoint::StateConfigWire, wire::v1 as plan};
use serde::{Deserialize, Serialize};

pub const VERSION: u32 = 25;
pub fn capabilities() -> serde_json::Value {
    serde_json::json!({
        "version": VERSION,
        "sql_change_tasks": true,
        "plan_wire_versions": [9],
        "snapshot_profile": "sql_change_task",
        "snapshot_version": 2,
        "control_protocol": 3,
        "execution_scope": "whole_plan",
        "recovery_plan_wire_versions": [1,2,3,4,5,6,7,8,9]
    })
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Deployment {
    pub version: u32,
    pub base: v17::Base,
}

/// The descriptor endpoint also reads previously supported SQL snapshots.
/// Only deployment is restricted to Plan9; older admission routes stay frozen.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Descriptor {
    pub version: u32,
    pub plan: lume_engine::plan_wire::Plan,
    pub config: plan::SessionConfig,
    pub state: StateConfigWire,
    pub sql: String,
}

pub fn durable_capabilities() -> serde_json::Value {
    serde_json::json!({
        "version": 26, "durable_sql_change_tasks": true,
        "plan_wire_versions": [9], "snapshot_profile": "sql_change_task", "snapshot_version": 2,
        "control_protocol": 3, "recovery_protocol": 25, "lifecycle_options_version": 1,
        "pinned_sources": true, "initial_zero_cut": true, "reconcile_only": true,
        "stop_before_input": true, "snapshot_attempt_acks": true
    })
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DurableDeployment {
    pub version: u32,
    pub base: v17::Base,
    pub options: crate::protocol::v7::Options,
}

/// Raw append Source tasks feed one changing Compute. RowOps stay inside Compute.
pub fn network_capabilities() -> serde_json::Value {
    serde_json::json!({"version":27,"source_compute_changes":true,"plan_wire_versions":[9],
        "snapshot_profile":"sql_change_task","snapshot_version":2,"data_protocol":21,
        "control_protocol":21,"recovery_protocol":25,"lifecycle_options_version":1,
        "max_sources":64,"frame_limit":262144,"capacity_bytes":2097152,
        "pinned_sources":true,"initial_zero_cut":true,"stop_before_input":true,
        "snapshot_attempt_acks":true,"execution_scope":"raw_sources_one_change_compute"})
}

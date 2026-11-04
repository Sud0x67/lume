//! Plan7/CPF10 admission capability. Multi-Source data/control remains v21;
//! whole-plan execution uses the existing correlated control protocol.
use crate::protocol::{v7, v17};
use serde::{Deserialize, Serialize};
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Deployment<S> {
    pub version: u32,
    pub base: v17::Base,
    pub stage: Option<S>,
    pub options: Option<v7::Options>,
}

/// Bounded Plan7 DAG admission. Kept separate from the v22 streaming/whole
/// envelope so an older time-capable Worker cannot silently run a whole plan.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BatchDeployment {
    pub version: u32,
    pub profile: u32,
    pub base: v17::Base,
    pub parallelism: u16,
    pub layout: v17::Layout,
    pub parallel_distinct: bool,
    pub action: lume_engine::rel_stage::Action,
}

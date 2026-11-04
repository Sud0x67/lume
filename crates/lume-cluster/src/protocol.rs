//! Native Worker RPC v1, distinct from public API and checkpoint envelopes.
use lume_application::*;
use lume_core::*;
use lume_engine::{checkpoint::StateConfigWire, wire::v1 as plan};
use serde::{Deserialize, Serialize};

pub const VERSION: u32 = 1;
pub const QUEUE_BYTES: usize = 2 * 1024 * 1024;
pub const REPORT_RESERVATION: u64 = (4 * QUEUE_BYTES) as u64;
pub const LEASE_MS: u64 = 5000;
/// Durable-job deployment envelopes. Execution/control still use v1/v3; no
/// changes to their frozen DTOs or v4 Checkpoint payloads.
pub mod v7 {
    use super::*;
    #[derive(Clone, Debug, Default, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Options {
        pub pin_source: bool,
        pub initial_checkpoint: bool,
        pub reconcile_only: bool,
        pub stop_before_input: Option<v3::Snapshot>,
    }
    impl Options {
        pub fn decode(&self) -> Result<lume_engine::ExecutionOptions> {
            let stop = self
                .stop_before_input
                .as_ref()
                .map(v3::Snapshot::decode)
                .transpose()?;
            if stop.as_ref().is_some_and(|s| s.kind != SnapshotKind::Stop) {
                return Err(Error::validation("pre-input command must be Stop"));
            }
            Ok(lume_engine::ExecutionOptions {
                pin_source: self.pin_source,
                initial_checkpoint: self.initial_checkpoint,
                reconcile_only: self.reconcile_only,
                stop_before_input: stop,
            })
        }
    }
    #[derive(Clone, Debug, Serialize)]
    #[serde(tag = "layout", rename_all = "snake_case", deny_unknown_fields)]
    pub enum Deployment<S> {
        Whole {
            base: Box<super::Deployment>,
            options: Options,
        },
        Pipeline {
            stage: S,
            options: Options,
        },
    }
    // Deserialize the envelope as a struct: Serde's internally tagged enum
    // buffering cannot represent i128 Decimal literals in the frozen base plan.
    // The JSON representation remains identical to the existing v7 contract.
    impl<'de, S: Deserialize<'de>> Deserialize<'de> for Deployment<S> {
        fn deserialize<D: serde::Deserializer<'de>>(
            deserializer: D,
        ) -> std::result::Result<Self, D::Error> {
            fn present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
                d: D,
            ) -> std::result::Result<Option<T>, D::Error> {
                T::deserialize(d).map(Some)
            }
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields, bound(deserialize = "S:Deserialize<'de>"))]
            struct Wire<S> {
                layout: String,
                #[serde(default, deserialize_with = "present")]
                base: Option<Box<super::Deployment>>,
                #[serde(default, deserialize_with = "present")]
                stage: Option<S>,
                options: Options,
            }
            let wire = Wire::deserialize(deserializer)?;
            match (wire.layout.as_str(), wire.base, wire.stage) {
                ("whole", Some(base), None) => Ok(Self::Whole {
                    base,
                    options: wire.options,
                }),
                ("pipeline", None, Some(stage)) => Ok(Self::Pipeline {
                    stage,
                    options: wire.options,
                }),
                _ => Err(serde::de::Error::custom(
                    "invalid v7 deployment layout or fields",
                )),
            }
        }
    }
}
/// UNION-capable whole plans and port-typed tasks, with explicit layout.
pub mod v17 {
    use super::*;
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum Layout {
        Hash,
        Broadcast,
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Deployment {
        pub version: u32,
        pub profile: u32,
        pub base: Base,
        pub parallelism: u16,
        pub layout: Layout,
        pub action: lume_engine::rel_stage::Action,
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Base {
        pub worker_instance: String,
        pub coordinator_id: String,
        pub attempt_id: String,
        pub job_id: String,
        pub plan: lume_engine::plan_wire::Plan,
        pub config: plan::SessionConfig,
        pub state: StateConfigWire,
        pub checkpoint_root: Option<String>,
        pub restore_from: Option<String>,
        pub sql: String,
        pub checkpoint_retain: usize,
    }
    impl Base {
        pub fn from_base(base: &super::Deployment, plan: lume_engine::plan_wire::Plan) -> Self {
            Self {
                worker_instance: base.worker_instance.clone(),
                coordinator_id: base.coordinator_id.clone(),
                attempt_id: base.attempt_id.clone(),
                job_id: base.job_id.clone(),
                plan,
                config: base.config.clone(),
                state: base.state.clone(),
                checkpoint_root: base.checkpoint_root.clone(),
                restore_from: base.restore_from.clone(),
                sql: base.sql.clone(),
                checkpoint_retain: base.checkpoint_retain,
            }
        }
        pub fn decode(self) -> Result<(super::Deployment, PhysicalPlan)> {
            let kernel = match &self.plan {
                lume_engine::plan_wire::Plan::V2(p) => p.kernel.clone(),
                lume_engine::plan_wire::Plan::V3(p) => p.kernel.clone(),
                lume_engine::plan_wire::Plan::V4(p) => p.kernel.plan.kernel().clone(),
                _ => return Err(Error::validation("v17 requires an explicit composite plan")),
            };
            let plan = self.plan.decode()?;
            if !plan.distinct {
                return Err(Error::validation("v17 requires root DISTINCT"));
            }
            // The legacy-shaped value is an internal admission/control carrier,
            // never the wire representation or the plan executed by the kernel.
            Ok((
                super::Deployment {
                    version: VERSION,
                    worker_instance: self.worker_instance,
                    coordinator_id: self.coordinator_id,
                    attempt_id: self.attempt_id,
                    job_id: self.job_id,
                    plan: kernel,
                    config: self.config,
                    state: self.state,
                    checkpoint_root: self.checkpoint_root,
                    restore_from: self.restore_from,
                    sql: self.sql,
                    checkpoint_retain: self.checkpoint_retain,
                },
                plan,
            ))
        }
    }
}
pub mod v16 {
    use super::*;
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum Layout {
        Hash,
        Broadcast,
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Deployment {
        pub version: u32,
        pub base: Base,
        pub parallelism: u16,
        pub layout: Layout,
        pub action: Option<lume_engine::rel_stage::Action>,
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Base {
        pub worker_instance: String,
        pub coordinator_id: String,
        pub attempt_id: String,
        pub job_id: String,
        pub plan: lume_engine::plan_wire::Plan,
        pub config: plan::SessionConfig,
        pub state: StateConfigWire,
        pub checkpoint_root: Option<String>,
        pub restore_from: Option<String>,
        pub sql: String,
        pub checkpoint_retain: usize,
    }
    impl Base {
        pub fn from_base(base: &super::Deployment, plan: lume_engine::plan_wire::Plan) -> Self {
            Self {
                worker_instance: base.worker_instance.clone(),
                coordinator_id: base.coordinator_id.clone(),
                attempt_id: base.attempt_id.clone(),
                job_id: base.job_id.clone(),
                plan,
                config: base.config.clone(),
                state: base.state.clone(),
                checkpoint_root: base.checkpoint_root.clone(),
                restore_from: base.restore_from.clone(),
                sql: base.sql.clone(),
                checkpoint_retain: base.checkpoint_retain,
            }
        }
        pub fn decode(self) -> Result<(super::Deployment, PhysicalPlan)> {
            let kernel = match &self.plan {
                lume_engine::plan_wire::Plan::V4(p) => p.kernel.plan.kernel().clone(),
                _ => {
                    return Err(Error::validation(
                        "v16 deployment requires an explicit v4 shared plan",
                    ));
                }
            };
            let plan = self.plan.decode()?;
            // The legacy-shaped value is an internal admission/control carrier,
            // never the wire representation or the plan executed by the kernel.
            Ok((
                super::Deployment {
                    version: VERSION,
                    worker_instance: self.worker_instance,
                    coordinator_id: self.coordinator_id,
                    attempt_id: self.attempt_id,
                    job_id: self.job_id,
                    plan: kernel,
                    config: self.config,
                    state: self.state,
                    checkpoint_root: self.checkpoint_root,
                    restore_from: self.restore_from,
                    sql: self.sql,
                    checkpoint_retain: self.checkpoint_retain,
                },
                plan,
            ))
        }
    }
}
pub mod v15 {
    use super::*;
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum Layout {
        Hash,
        Broadcast,
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Deployment {
        pub version: u32,
        pub base: Base,
        pub parallelism: u16,
        pub layout: Layout,
        pub action: Option<lume_engine::rel_stage::Action>,
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Base {
        pub worker_instance: String,
        pub coordinator_id: String,
        pub attempt_id: String,
        pub job_id: String,
        pub plan: lume_engine::plan_wire::Plan,
        pub config: plan::SessionConfig,
        pub state: StateConfigWire,
        pub checkpoint_root: Option<String>,
        pub restore_from: Option<String>,
        pub sql: String,
        pub checkpoint_retain: usize,
    }
    impl Base {
        pub fn from_base(base: &super::Deployment, plan: lume_engine::plan_wire::Plan) -> Self {
            Self {
                worker_instance: base.worker_instance.clone(),
                coordinator_id: base.coordinator_id.clone(),
                attempt_id: base.attempt_id.clone(),
                job_id: base.job_id.clone(),
                plan,
                config: base.config.clone(),
                state: base.state.clone(),
                checkpoint_root: base.checkpoint_root.clone(),
                restore_from: base.restore_from.clone(),
                sql: base.sql.clone(),
                checkpoint_retain: base.checkpoint_retain,
            }
        }
        pub fn decode(self) -> Result<(super::Deployment, PhysicalPlan)> {
            let kernel = match &self.plan {
                lume_engine::plan_wire::Plan::V3(p) => p.kernel.clone(),
                _ => {
                    return Err(Error::validation(
                        "v15 deployment requires an explicit v3 UNION plan",
                    ));
                }
            };
            let plan = self.plan.decode()?;
            // The legacy-shaped value is an internal admission/control carrier,
            // never the wire representation or the plan executed by the kernel.
            Ok((
                super::Deployment {
                    version: VERSION,
                    worker_instance: self.worker_instance,
                    coordinator_id: self.coordinator_id,
                    attempt_id: self.attempt_id,
                    job_id: self.job_id,
                    plan: kernel,
                    config: self.config,
                    state: self.state,
                    checkpoint_root: self.checkpoint_root,
                    restore_from: self.restore_from,
                    sql: self.sql,
                    checkpoint_retain: self.checkpoint_retain,
                },
                plan,
            ))
        }
    }
}
pub mod v14 {
    use super::*;
    #[derive(Clone, Copy, Debug, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum Layout {
        Broadcast,
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Deployment {
        pub version: u32,
        pub base: v11::Deployment,
        pub parallelism: u16,
        pub layout: Layout,
        pub action: lume_engine::rel_stage::Action,
    }
}
pub mod v13 {
    use super::*;
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Deployment {
        pub version: u32,
        pub base: v11::Deployment,
        pub parallelism: u16,
        pub action: lume_engine::rel_stage::Action,
    }
}
pub mod v12 {
    use super::*;
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Deployment {
        pub version: u32,
        pub base: v11::Deployment,
        pub action: lume_engine::rel_stage::Action,
    }
}
/// Whole bounded relational plans. The full v2 plan is explicit on the wire;
/// no v1 Source is substituted for a composite input. Control/events stay frozen.
pub mod v11 {
    use super::*;
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Deployment {
        pub version: u32,
        pub worker_instance: String,
        pub coordinator_id: String,
        pub attempt_id: String,
        pub job_id: String,
        pub plan: lume_engine::plan_wire::Plan,
        pub config: plan::SessionConfig,
        pub state: StateConfigWire,
        pub checkpoint_root: Option<String>,
        pub restore_from: Option<String>,
        pub sql: String,
        pub checkpoint_retain: usize,
    }
    impl Deployment {
        pub fn from_base(base: &super::Deployment, plan: lume_engine::plan_wire::Plan) -> Self {
            Self {
                version: 11,
                worker_instance: base.worker_instance.clone(),
                coordinator_id: base.coordinator_id.clone(),
                attempt_id: base.attempt_id.clone(),
                job_id: base.job_id.clone(),
                plan,
                config: base.config.clone(),
                state: base.state.clone(),
                checkpoint_root: base.checkpoint_root.clone(),
                restore_from: base.restore_from.clone(),
                sql: base.sql.clone(),
                checkpoint_retain: base.checkpoint_retain,
            }
        }
        pub fn decode(self) -> Result<(super::Deployment, PhysicalPlan)> {
            if self.version != 11 {
                return Err(Error::unsupported("unknown relational deployment version"));
            }
            let kernel = match &self.plan {
                lume_engine::plan_wire::Plan::V2(p) => p.kernel.clone(),
                _ => {
                    return Err(Error::validation(
                        "v11 deployment requires an explicit v2 relational plan",
                    ));
                }
            };
            let plan = self.plan.decode()?;
            // The legacy-shaped value is an internal admission/control carrier,
            // never the wire representation or the plan executed by the kernel.
            Ok((
                super::Deployment {
                    version: VERSION,
                    worker_instance: self.worker_instance,
                    coordinator_id: self.coordinator_id,
                    attempt_id: self.attempt_id,
                    job_id: self.job_id,
                    plan: kernel,
                    config: self.config,
                    state: self.state,
                    checkpoint_root: self.checkpoint_root,
                    restore_from: self.restore_from,
                    sql: self.sql,
                    checkpoint_retain: self.checkpoint_retain,
                },
                plan,
            ))
        }
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Join {
        pub path: String,
        pub kind: String,
        pub phase: String,
        pub algorithm: String,
        pub left_rows: u64,
        pub right_rows: u64,
        pub output_rows: u64,
        pub partitions: u16,
        pub spill_bytes: u64,
        pub peak_build_bytes: usize,
    }
    impl From<&JoinProgress> for Join {
        fn from(p: &JoinProgress) -> Self {
            Self {
                path: p.path.clone(),
                kind: p.kind.clone(),
                phase: p.phase.clone(),
                algorithm: p.algorithm.clone(),
                left_rows: p.left_rows,
                right_rows: p.right_rows,
                output_rows: p.output_rows,
                partitions: p.partitions,
                spill_bytes: p.spill_bytes,
                peak_build_bytes: p.peak_build_bytes,
            }
        }
    }
    impl From<Join> for JoinProgress {
        fn from(p: Join) -> Self {
            Self {
                path: p.path,
                kind: p.kind,
                phase: p.phase,
                algorithm: p.algorithm,
                left_rows: p.left_rows,
                right_rows: p.right_rows,
                output_rows: p.output_rows,
                partitions: p.partitions,
                spill_bytes: p.spill_bytes,
                peak_build_bytes: p.peak_build_bytes,
            }
        }
    }
    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Resources {
        pub version: u32,
        pub joins: Vec<Join>,
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Descriptor {
        pub version: u32,
        pub plan: lume_engine::plan_wire::Plan,
        pub config: plan::SessionConfig,
        pub state: StateConfigWire,
        pub sql: String,
    }
}
/// Hash partitioned batch deployment; frozen v5 remains Forward-only.
pub mod v8 {
    use super::*;
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Hash {
        pub version: u32,
        pub partitions: u16,
        pub keys: Vec<usize>,
    }
    impl From<&HashPartitioning> for Hash {
        fn from(p: &HashPartitioning) -> Self {
            Self {
                version: p.version,
                partitions: p.partitions,
                keys: p.keys.clone(),
            }
        }
    }
    impl Hash {
        pub fn decode(&self, schema: &Schema) -> Result<HashPartitioning> {
            let p = HashPartitioning {
                version: self.version,
                partitions: self.partitions,
                keys: self.keys.clone(),
            };
            p.validate(schema)?;
            Ok(p)
        }
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Deployment {
        pub version: u32,
        pub base: super::Deployment,
        pub stage: v5::Stage,
        pub hash: Hash,
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Partition {
        pub partition: u16,
        pub rows: u64,
        pub bytes: u64,
        pub frames: u64,
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Progress {
        pub phase: String,
        pub hash: Hash,
        pub partitions: Vec<Partition>,
    }
    impl From<&HashShuffleProgress> for Progress {
        fn from(p: &HashShuffleProgress) -> Self {
            Self {
                phase: p.phase.clone(),
                hash: (&p.routing).into(),
                partitions: p
                    .partitions
                    .iter()
                    .map(|p| Partition {
                        partition: p.partition,
                        rows: p.rows,
                        bytes: p.bytes,
                        frames: p.frames,
                    })
                    .collect(),
            }
        }
    }
    impl Progress {
        pub fn decode(self) -> Result<HashShuffleProgress> {
            if self.partitions.len() != usize::from(self.hash.partitions)
                || !(2..=32).contains(&self.hash.partitions)
                || self.hash.version != 1
                || self
                    .partitions
                    .iter()
                    .enumerate()
                    .any(|(i, p)| usize::from(p.partition) != i)
            {
                return Err(Error::validation("invalid hash shuffle progress"));
            }
            Ok(HashShuffleProgress {
                phase: self.phase,
                routing: HashPartitioning {
                    version: self.hash.version,
                    partitions: self.hash.partitions,
                    keys: self.hash.keys,
                },
                partitions: self
                    .partitions
                    .into_iter()
                    .map(|p| PartitionProgress {
                        partition: p.partition,
                        rows: p.rows,
                        bytes: p.bytes,
                        frames: p.frames,
                    })
                    .collect(),
            })
        }
    }
    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Resources {
        pub version: u32,
        pub hash_shuffle: Option<Progress>,
    }
}
/// Materialized partition tasks and a single final publication stage.
/// SQL job parallelism is distinct from the frozen v1 single-task base config.
pub mod v10 {
    use super::*;
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
    pub enum Stage {
        Produce { hash: v8::Hash },
        Compute { spec: v9::Spec },
        RestoreFinal,
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Deployment {
        pub version: u32,
        pub base: super::Deployment,
        pub parallelism: u16,
        pub stage: Stage,
    }
}
pub mod v9 {
    use super::*;
    pub use lume_engine::batch_compute::ShardRef;
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
    pub enum Stage {
        Partition { partition: u16 },
        Finalize { results: Vec<ShardRef> },
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Spec {
        pub version: u32,
        pub producer: String,
        pub hash: v8::Hash,
        pub stage: Stage,
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Deployment {
        pub version: u32,
        pub base: super::Deployment,
        pub spec: Spec,
    }
}
/// Retirement changes cancellation intent, without renewing a lease or ACKing
/// reports. `done` means the execution thread has exited its kernel.
pub mod v6 {
    use super::*;
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Retirement {
        pub version: u32,
        pub done: bool,
    }
}
/// Blocking-stage deployment is independent of frozen streaming stage DTOs.
pub mod v5 {
    use super::*;
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(tag = "role", rename_all = "snake_case", deny_unknown_fields)]
    pub enum Stage {
        Produce,
        Consume { producer: String },
        RestoreFinal,
    }
    impl Stage {
        pub fn role(&self) -> TaskRole {
            if matches!(self, Self::Produce) {
                TaskRole::Source
            } else {
                TaskRole::Compute
            }
        }
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Deployment {
        pub version: u32,
        pub base: super::Deployment,
        pub stage: Stage,
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Shuffle {
        pub phase: String,
        pub rows: u64,
        pub frames: u64,
        pub bytes: u64,
    }
    impl From<&ShuffleProgress> for Shuffle {
        fn from(p: &ShuffleProgress) -> Self {
            Self {
                phase: p.phase.clone(),
                rows: p.rows,
                frames: p.frames,
                bytes: p.bytes,
            }
        }
    }
    impl From<Shuffle> for ShuffleProgress {
        fn from(p: Shuffle) -> Self {
            Self {
                phase: p.phase,
                rows: p.rows,
                frames: p.frames,
                bytes: p.bytes,
            }
        }
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Resources {
        pub version: u32,
        pub sort: Option<v4::Sort>,
        pub shuffle: Option<Shuffle>,
    }
}
/// Optional diagnostics query. Execution/control stays on its frozen v1/v3 wire.
pub mod v4 {
    use super::*;
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Sort {
        pub phase: String,
        pub input_rows: u64,
        pub output_rows: u64,
        pub buffer_budget_bytes: u64,
        pub peak_buffer_bytes: u64,
        pub spill_bytes: u64,
        pub spill_runs: u64,
        pub merge_passes: u64,
        pub active_spill_bytes: u64,
    }
    impl From<&SortProgress> for Sort {
        fn from(s: &SortProgress) -> Self {
            Self {
                phase: s.phase.clone(),
                input_rows: s.input_rows,
                output_rows: s.output_rows,
                buffer_budget_bytes: s.buffer_budget_bytes,
                peak_buffer_bytes: s.peak_buffer_bytes,
                spill_bytes: s.spill_bytes,
                spill_runs: s.spill_runs,
                merge_passes: s.merge_passes,
                active_spill_bytes: s.active_spill_bytes,
            }
        }
    }
    impl From<Sort> for SortProgress {
        fn from(s: Sort) -> Self {
            Self {
                phase: s.phase,
                input_rows: s.input_rows,
                output_rows: s.output_rows,
                buffer_budget_bytes: s.buffer_budget_bytes,
                peak_buffer_bytes: s.peak_buffer_bytes,
                spill_bytes: s.spill_bytes,
                spill_runs: s.spill_runs,
                merge_passes: s.merge_passes,
                active_spill_bytes: s.active_spill_bytes,
            }
        }
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Resources {
        pub version: u32,
        pub sort: Option<Sort>,
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Deployment {
    pub version: u32,
    pub worker_instance: String,
    pub coordinator_id: String,
    pub attempt_id: String,
    pub job_id: String,
    pub plan: plan::PhysicalPlan,
    pub config: plan::SessionConfig,
    pub state: StateConfigWire,
    pub checkpoint_root: Option<String>,
    pub restore_from: Option<String>,
    pub sql: String,
    pub checkpoint_retain: usize,
}
impl Deployment {
    pub fn config(&self) -> Result<SessionConfig> {
        let mut config: SessionConfig = self.config.clone().into();
        config.state = self.state.decode()?;
        if config.parallelism != 1 || config.memory_limit_bytes == 0 {
            return Err(Error::validation(
                "Worker v1 requires parallelism 1 and positive memory",
            ));
        }
        if self.checkpoint_retain == 0 || self.checkpoint_retain > 1000 {
            return Err(Error::validation("invalid checkpoint retention"));
        }
        Ok(config)
    }
    pub fn context(&self) -> ExecutionContext {
        ExecutionContext {
            job_id: self.job_id.clone(),
            checkpoint_root: self.checkpoint_root.clone(),
            restore_from: self.restore_from.clone(),
            sql: self.sql.clone(),
            retention: CheckpointRetention {
                periodic: std::num::NonZeroUsize::new(self.checkpoint_retain)
                    .expect("validated retention"),
            },
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Info {
    pub version: u32,
    pub instance_id: String,
    pub process_id: u32,
    pub slots: usize,
    pub active_tasks: usize,
    pub memory_bytes: u64,
    pub reserved_bytes: u64,
    pub admitted_tasks: usize,
    pub queued_event_bytes: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Identity {
    pub worker_instance: String,
    pub coordinator_id: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Exchange {
    pub identity: Identity,
    pub ack: u64,
    pub cancel: bool,
    pub command: Option<Command>,
    pub callback_error: Option<(u64, Failure)>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Command {
    pub id: u64,
    pub kind: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub info: Info,
    pub command_ack: u64,
    pub events: Vec<Frame>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Frame {
    pub sequence: u64,
    pub event: Event,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(
    tag = "type",
    content = "payload",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Event {
    Started,
    Changes(Vec<(u8, Vec<plan::Value>)>),
    Metrics(Stats),
    Checkpoint(Point),
    Cleanup(Cleanup),
    Attempt(Attempt),
    Decided(Point),
    ExternalReady(Point),
    Committed(Point),
    Restored {
        rows: Vec<Vec<plan::Value>>,
        metrics: Stats,
    },
    Finished(Output),
    Failed(Failure),
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Failure {
    pub code: String,
    pub message: String,
}
impl From<&Error> for Failure {
    fn from(e: &Error) -> Self {
        Self {
            code: format!("{:?}", e.code),
            message: e.message.clone(),
        }
    }
}
impl From<Failure> for Error {
    fn from(e: Failure) -> Self {
        let code = match e.code.as_str() {
            "Conflict" => ErrorCode::Conflict,
            "NotFound" => ErrorCode::NotFound,
            "Syntax" => ErrorCode::Syntax,
            "Validation" => ErrorCode::Validation,
            "UnsupportedFeature" => ErrorCode::UnsupportedFeature,
            "ResourceExhausted" => ErrorCode::ResourceExhausted,
            "Cancelled" => ErrorCode::Cancelled,
            "Io" => ErrorCode::Io,
            _ => ErrorCode::Internal,
        };
        Error::new(code, e.message)
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Stats {
    input_rows: u64,
    output_rows: u64,
    late_rows: u64,
    batches: u64,
    state_bytes: usize,
    state_logical_bytes: u64,
    state_disk_bytes: u64,
    watermark: Option<i64>,
}
impl From<&Metrics> for Stats {
    fn from(m: &Metrics) -> Self {
        Self {
            input_rows: m.input_rows,
            output_rows: m.output_rows,
            late_rows: m.late_rows,
            batches: m.batches,
            state_bytes: m.state_bytes,
            state_logical_bytes: m.state_logical_bytes,
            state_disk_bytes: m.state_disk_bytes,
            watermark: m.watermark,
        }
    }
}
impl From<Stats> for Metrics {
    fn from(m: Stats) -> Self {
        Self {
            input_rows: m.input_rows,
            output_rows: m.output_rows,
            late_rows: m.late_rows,
            batches: m.batches,
            state_bytes: m.state_bytes,
            state_logical_bytes: m.state_logical_bytes,
            state_disk_bytes: m.state_disk_bytes,
            watermark: m.watermark,
        }
    }
}
pub fn rows(rows: &[Vec<Value>]) -> Vec<Vec<plan::Value>> {
    rows.iter()
        .map(|r| r.iter().map(Into::into).collect())
        .collect()
}
pub fn decode_rows(rows: Vec<Vec<plan::Value>>) -> Vec<Vec<Value>> {
    rows.into_iter()
        .map(|r| r.into_iter().map(Into::into).collect())
        .collect()
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Output {
    stopped: bool,
    schema: plan::Schema,
    rows: Vec<Vec<plan::Value>>,
    metrics: Stats,
    output_files: Vec<String>,
    preview_truncated: bool,
}
impl From<&ExecutionResult> for Output {
    fn from(r: &ExecutionResult) -> Self {
        Self {
            stopped: r.stopped,
            schema: r.schema.iter().map(Into::into).collect(),
            rows: rows(&r.rows),
            metrics: (&r.metrics).into(),
            output_files: r.output_files.clone(),
            preview_truncated: r.preview_truncated,
        }
    }
}
impl From<Output> for ExecutionResult {
    fn from(r: Output) -> Self {
        Self {
            stopped: r.stopped,
            schema: r.schema.into_iter().map(Into::into).collect(),
            rows: decode_rows(r.rows),
            metrics: r.metrics.into(),
            output_files: r.output_files,
            preview_truncated: r.preview_truncated,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Point {
    id: u64,
    location: String,
    kind: String,
    source_offset: u64,
    source_partitions: Vec<Partition>,
    bytes: u64,
    metadata_bytes: u64,
    state_bytes: u64,
    sink_bytes: u64,
    created_at: u64,
    is_latest: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Partition {
    source: String,
    partition: i32,
    next_offset: i64,
    stop_offset: Option<i64>,
}
pub fn kind(k: SnapshotKind) -> String {
    format!("{k:?}").to_lowercase()
}
pub fn decode_kind(k: &str) -> Result<SnapshotKind> {
    match k {
        "checkpoint" => Ok(SnapshotKind::Checkpoint),
        "savepoint" => Ok(SnapshotKind::Savepoint),
        "stop" => Ok(SnapshotKind::Stop),
        "final" => Ok(SnapshotKind::Final),
        _ => Err(Error::validation("unknown snapshot kind")),
    }
}
impl From<&CheckpointInfo> for Point {
    fn from(p: &CheckpointInfo) -> Self {
        Self {
            id: p.id,
            location: p.location.clone(),
            kind: kind(p.kind),
            source_offset: p.source_offset,
            source_partitions: p
                .source_partitions
                .iter()
                .map(|s| Partition {
                    source: s.source.clone(),
                    partition: s.partition,
                    next_offset: s.next_offset,
                    stop_offset: s.stop_offset,
                })
                .collect(),
            bytes: p.bytes,
            metadata_bytes: p.metadata_bytes,
            state_bytes: p.state_bytes,
            sink_bytes: p.sink_bytes,
            created_at: p.created_at,
            is_latest: p.is_latest,
        }
    }
}
impl Point {
    pub fn decode(self) -> Result<CheckpointInfo> {
        Ok(CheckpointInfo {
            id: self.id,
            location: self.location,
            kind: decode_kind(&self.kind)?,
            source_offset: self.source_offset,
            source_partitions: self
                .source_partitions
                .into_iter()
                .map(|s| SourcePartitionOffset {
                    source: s.source,
                    partition: s.partition,
                    next_offset: s.next_offset,
                    stop_offset: s.stop_offset,
                })
                .collect(),
            bytes: self.bytes,
            metadata_bytes: self.metadata_bytes,
            state_bytes: self.state_bytes,
            sink_bytes: self.sink_bytes,
            created_at: self.created_at,
            is_latest: self.is_latest,
        })
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cleanup {
    removed_locations: Vec<String>,
    unlinked_bytes: u64,
    unlinked_files: u64,
    error: Option<Failure>,
}
impl From<&CheckpointCleanup> for Cleanup {
    fn from(c: &CheckpointCleanup) -> Self {
        Self {
            removed_locations: c.removed_locations.clone(),
            unlinked_bytes: c.unlinked_bytes,
            unlinked_files: c.unlinked_files,
            error: c.error.as_ref().map(Into::into),
        }
    }
}
impl From<Cleanup> for CheckpointCleanup {
    fn from(c: Cleanup) -> Self {
        Self {
            removed_locations: c.removed_locations,
            unlinked_bytes: c.unlinked_bytes,
            unlinked_files: c.unlinked_files,
            error: c.error.map(Into::into),
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Attempt {
    id: u64,
    kind: String,
    phase: String,
    started_at: u64,
    finished_at: Option<u64>,
    location: Option<String>,
    error: Option<Failure>,
}
impl From<&SnapshotAttempt> for Attempt {
    fn from(a: &SnapshotAttempt) -> Self {
        Self {
            id: a.id,
            kind: kind(a.kind),
            phase: format!("{:?}", a.phase),
            started_at: a.started_at,
            finished_at: a.finished_at,
            location: a.location.clone(),
            error: a.error.as_ref().map(Into::into),
        }
    }
}
impl Attempt {
    pub fn preparing(&self) -> bool {
        self.phase == "Preparing"
    }
    pub fn decode(self) -> Result<SnapshotAttempt> {
        Ok(SnapshotAttempt {
            id: self.id,
            kind: decode_kind(&self.kind)?,
            phase: match self.phase.as_str() {
                "Preparing" => SnapshotAttemptPhase::Preparing,
                "CommitDecided" => SnapshotAttemptPhase::CommitDecided,
                "Completed" => SnapshotAttemptPhase::Completed,
                "Failed" => SnapshotAttemptPhase::Failed,
                "RecoveryRequired" => SnapshotAttemptPhase::RecoveryRequired,
                _ => return Err(Error::validation("unknown snapshot phase")),
            },
            started_at: self.started_at,
            finished_at: self.finished_at,
            location: self.location,
            error: self.error.map(Into::into),
        })
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DescriptorRequest {
    pub worker_instance: String,
    pub location: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Descriptor {
    pub plan: plan::PhysicalPlan,
    pub config: plan::SessionConfig,
    pub state: StateConfigWire,
    pub sql: String,
}

/// New control envelope; frozen v1 Commands/Events remain unchanged.
pub mod v3 {
    use super::*;
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Receipt<C> {
        pub receipt: super::Receipt,
        pub channel: Option<C>,
        pub correlations: Vec<(u64, Snapshot)>,
    }
    #[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
    #[serde(deny_unknown_fields)]
    pub struct Snapshot {
        pub kind: String,
        pub correlation_id: Option<String>,
    }
    impl From<&SnapshotCommand> for Snapshot {
        fn from(command: &SnapshotCommand) -> Self {
            Self {
                kind: crate::protocol::kind(command.kind),
                correlation_id: command.correlation_id.clone(),
            }
        }
    }
    impl Snapshot {
        pub fn decode(&self) -> Result<SnapshotCommand> {
            Ok(SnapshotCommand {
                kind: decode_kind(&self.kind)?,
                correlation_id: self.correlation_id.clone(),
            })
        }
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Command {
        pub id: u64,
        pub snapshot: Snapshot,
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Control {
        pub request: Exchange,
        pub command: Option<Command>,
    }
}

/// Independent maintenance RPC. Existing task, control and checkpoint DTOs stay frozen.
pub mod v18 {
    use super::*;
    #[derive(Clone, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Dispose {
        pub version: u32,
        pub identity: Identity,
        pub location: String,
        pub key: String,
    }
    #[derive(Clone, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Disposed {
        pub version: u32,
        pub key: String,
        pub location: String,
        pub checkpoint_id: u64,
        pub completed_at: u64,
        pub reclaimed_files: u64,
        pub reclaimed_bytes: u64,
        pub retained_files: Vec<String>,
    }
    impl From<SavepointDisposal> for Disposed {
        fn from(r: SavepointDisposal) -> Self {
            Self {
                version: 18,
                key: r.key,
                location: r.location,
                checkpoint_id: r.checkpoint_id,
                completed_at: r.completed_at,
                reclaimed_files: r.reclaimed_files,
                reclaimed_bytes: r.reclaimed_bytes,
                retained_files: r.retained_files,
            }
        }
    }
    impl Disposed {
        pub fn decode(self) -> Result<SavepointDisposal> {
            if self.version != 18 {
                return Err(Error::validation(
                    "unknown savepoint disposal response version",
                ));
            }
            Ok(SavepointDisposal {
                key: self.key,
                location: self.location,
                checkpoint_id: self.checkpoint_id,
                completed_at: self.completed_at,
                reclaimed_files: self.reclaimed_files,
                reclaimed_bytes: self.reclaimed_bytes,
                retained_files: self.retained_files,
            })
        }
    }
}

/// Extended window plans. Control, data frames and batch artifact contracts stay
/// at their own established versions; only admission carries the new plan.
pub mod v19 {
    use super::*;
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Deployment<S> {
        pub version: u32,
        pub base: v17::Base,
        pub pipeline: Option<S>,
        pub options: Option<v7::Options>,
        pub batch: Option<Batch>,
        pub parallelism: u16,
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case", deny_unknown_fields)]
    pub enum Batch {
        Legacy {
            stage: v5::Stage,
            hash: Option<v8::Hash>,
        },
        Partitioned {
            spec: v9::Spec,
        },
    }
}
impl v17::Base {
    pub(crate) fn carrier(&self) -> Deployment {
        Deployment {
            version: VERSION,
            worker_instance: self.worker_instance.clone(),
            coordinator_id: self.coordinator_id.clone(),
            attempt_id: self.attempt_id.clone(),
            job_id: self.job_id.clone(),
            plan: self.plan.kernel().clone(),
            config: self.config.clone(),
            state: self.state.clone(),
            checkpoint_root: self.checkpoint_root.clone(),
            restore_from: self.restore_from.clone(),
            sql: self.sql.clone(),
            checkpoint_retain: self.checkpoint_retain,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lume_sql::FlinkSqlFrontend;
    #[test]
    fn parallel_distinct_v17_preserves_all_composite_plans_and_old_versions_reject_the_profile() {
        for sql in [
            "SELECT DISTINCT CAST(1234567890123456789012345678901234.56 AS DECIMAL(38,2)) AS d FROM (VALUES (1),(1)) t(k)",
            "SELECT CAST(1234567890123456789012345678901234.56 AS DECIMAL(38,2)) AS d UNION SELECT CAST(0 AS DECIMAL(38,2))",
            "WITH c(d) AS (VALUES (CAST(1234567890123456789012345678901234.56 AS DECIMAL(38,2)))) SELECT DISTINCT a.d FROM c a JOIN c b ON a.d=b.d",
        ] {
            let mut session = Session::default();
            session.config.mode = ExecutionMode::Batch;
            session.config.parallelism = 4;
            let Prepared::Plan(plan) = session
                .prepare(FlinkSqlFrontend.parse(sql).unwrap().remove(0))
                .unwrap()
            else {
                panic!("plan")
            };
            let encoded = lume_engine::plan_wire::Plan::encode(&plan).unwrap();
            let carrier = match &encoded {
                lume_engine::plan_wire::Plan::V2(p) => p.kernel.clone(),
                lume_engine::plan_wire::Plan::V3(p) => p.kernel.clone(),
                lume_engine::plan_wire::Plan::V4(p) => p.kernel.plan.kernel().clone(),
                _ => panic!("composite"),
            };
            let base = Deployment {
                version: 1,
                worker_instance: "worker".into(),
                coordinator_id: "owner".into(),
                attempt_id: "attempt".into(),
                job_id: "job".into(),
                plan: carrier,
                config: (&session.config).into(),
                state: (&session.config.state).into(),
                checkpoint_root: Some("/tmp/distinct".into()),
                restore_from: None,
                sql: sql.into(),
                checkpoint_retain: 3,
            };
            let request = v17::Deployment {
                version: 17,
                profile: 6,
                base: v17::Base::from_base(&base, encoded),
                parallelism: 4,
                layout: v17::Layout::Hash,
                action: lume_engine::rel_stage::Action::Prepare,
            };
            let bytes = serde_json::to_vec(&request).unwrap();
            let decoded: v17::Deployment = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(serde_json::to_vec(&decoded).unwrap(), bytes);
            assert_eq!(decoded.base.decode().unwrap().1, plan);
            let text = String::from_utf8(bytes).unwrap();
            assert!(
                serde_json::from_str::<v13::Deployment>(&text.replacen(
                    "\"version\":17",
                    "\"version\":13",
                    1
                ))
                .is_err()
            );
            assert!(
                serde_json::from_str::<v14::Deployment>(&text.replacen(
                    "\"version\":17",
                    "\"version\":14",
                    1
                ))
                .is_err()
            );
            assert!(
                serde_json::from_str::<v15::Deployment>(&text.replacen(
                    "\"version\":17",
                    "\"version\":15",
                    1
                ))
                .is_err()
            );
            assert!(
                serde_json::from_str::<v16::Deployment>(&text.replacen(
                    "\"version\":17",
                    "\"version\":16",
                    1
                ))
                .is_err()
            );
        }
    }
    #[test]
    fn shared_v16_keeps_registry_and_legacy_v15_rejects_its_plan() {
        let mut session = Session::default();
        session.config.mode = ExecutionMode::Batch;
        let Prepared::Plan(plan) = session
            .prepare(
                FlinkSqlFrontend
                    .parse(
                        "WITH c(n) AS (VALUES (1),(2)) SELECT n FROM c UNION ALL SELECT n FROM c",
                    )
                    .unwrap()
                    .remove(0),
            )
            .unwrap()
        else {
            panic!("plan")
        };
        let encoded = lume_engine::plan_wire::Plan::encode(&plan).unwrap();
        let lume_engine::plan_wire::Plan::V4(p) = &encoded else {
            panic!("v4")
        };
        let base = Deployment {
            version: 1,
            worker_instance: "worker".into(),
            coordinator_id: "owner".into(),
            attempt_id: "attempt".into(),
            job_id: "job".into(),
            plan: p.kernel.plan.kernel().clone(),
            config: (&session.config).into(),
            state: (&session.config.state).into(),
            checkpoint_root: Some("/tmp/shared".into()),
            restore_from: None,
            sql: "shared".into(),
            checkpoint_retain: 3,
        };
        assert!(
            v15::Base::from_base(&base, encoded.clone())
                .decode()
                .is_err()
        );
        for action in [None, Some(lume_engine::rel_stage::Action::Prepare)] {
            let request = v16::Deployment {
                version: 16,
                base: v16::Base::from_base(&base, encoded.clone()),
                parallelism: 1,
                layout: v16::Layout::Hash,
                action,
            };
            let bytes = serde_json::to_vec(&request).unwrap();
            let decoded: v16::Deployment = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(bytes, serde_json::to_vec(&decoded).unwrap());
            assert_eq!(decoded.base.decode().unwrap().1, plan);
        }
    }
    #[test]
    fn union_v15_roundtrips_wide_literals_and_v11_cannot_decode_v3() {
        let mut session = Session::default();
        session.config.mode = ExecutionMode::Batch;
        let Prepared::Plan(plan)=session.prepare(FlinkSqlFrontend.parse("SELECT CAST(12345678901234567890.12 AS DECIMAL(38,2)) AS d UNION ALL SELECT CAST(1.23 AS DECIMAL(38,2))").unwrap().remove(0)).unwrap() else {panic!("plan")};
        let encoded = lume_engine::plan_wire::Plan::encode(&plan).unwrap();
        let lume_engine::plan_wire::Plan::V3(p) = &encoded else {
            panic!("v3")
        };
        let base = Deployment {
            version: 1,
            worker_instance: "worker".into(),
            coordinator_id: "owner".into(),
            attempt_id: "attempt".into(),
            job_id: "job".into(),
            plan: p.kernel.clone(),
            config: (&session.config).into(),
            state: (&session.config.state).into(),
            checkpoint_root: Some("/tmp/union".into()),
            restore_from: None,
            sql: "union".into(),
            checkpoint_retain: 3,
        };
        assert!(
            v11::Deployment::from_base(&base, encoded.clone())
                .decode()
                .is_err()
        );
        for action in [None, Some(lume_engine::rel_stage::Action::Prepare)] {
            let request = v15::Deployment {
                version: 15,
                base: v15::Base::from_base(&base, encoded.clone()),
                parallelism: 1,
                layout: v15::Layout::Hash,
                action,
            };
            let bytes = serde_json::to_vec(&request).unwrap();
            let decoded: v15::Deployment = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(bytes, serde_json::to_vec(&decoded).unwrap());
            assert_eq!(decoded.base.decode().unwrap().1, plan);
            assert!(serde_json::from_slice::<v14::Deployment>(&bytes).is_err());
        }
    }
    #[test]
    fn relational_v11_roundtrips_wide_literals_and_cannot_be_read_as_v1() {
        let mut session = Session::default();
        session.config.mode = ExecutionMode::Batch;
        let Prepared::Plan(plan)=session.prepare(FlinkSqlFrontend.parse("SELECT a.k,CAST(12345678901234567890.12 AS DECIMAL(38,2)) AS d,b.v FROM (VALUES (1),(2)) AS a(k) LEFT JOIN (VALUES (1,'x')) AS b(k,v) ON a.k=b.k").unwrap().remove(0)).unwrap() else {panic!("plan")};
        let encoded = lume_engine::plan_wire::Plan::encode(&plan).unwrap();
        let lume_engine::plan_wire::Plan::V2(v2) = &encoded else {
            panic!("v2")
        };
        let base = Deployment {
            version: 1,
            worker_instance: "worker".into(),
            coordinator_id: "owner".into(),
            attempt_id: "attempt".into(),
            job_id: "job".into(),
            plan: v2.kernel.clone(),
            config: (&session.config).into(),
            state: (&session.config.state).into(),
            checkpoint_root: Some("/tmp/rel".into()),
            restore_from: None,
            sql: "join".into(),
            checkpoint_retain: 3,
        };
        let request = v11::Deployment::from_base(&base, encoded.clone());
        let bytes = serde_json::to_vec(&request).unwrap();
        let decoded: v11::Deployment = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(bytes, serde_json::to_vec(&decoded).unwrap());
        assert_eq!(decoded.decode().unwrap().1, plan);
        assert!(serde_json::from_slice::<Deployment>(&bytes).is_err());
        let staged = v12::Deployment {
            version: 12,
            base: request.clone(),
            action: lume_engine::rel_stage::Action::Prepare,
        };
        let staged_bytes = serde_json::to_vec(&staged).unwrap();
        let decoded: v12::Deployment = serde_json::from_slice(&staged_bytes).unwrap();
        assert_eq!(decoded.base.decode().unwrap().1, plan);
        assert!(serde_json::from_slice::<v11::Deployment>(&staged_bytes).is_err());
        let parallel = v13::Deployment {
            version: 13,
            base: request.clone(),
            parallelism: 4,
            action: lume_engine::rel_stage::Action::Prepare,
        };
        let parallel_bytes = serde_json::to_vec(&parallel).unwrap();
        let decoded: v13::Deployment = serde_json::from_slice(&parallel_bytes).unwrap();
        assert_eq!(decoded.parallelism, 4);
        assert_eq!(decoded.base.config.parallelism, 1);
        assert_eq!(decoded.base.decode().unwrap().1, plan);
        assert!(serde_json::from_slice::<v12::Deployment>(&parallel_bytes).is_err());
        let broadcast = v14::Deployment {
            version: 14,
            base: request.clone(),
            parallelism: 4,
            layout: v14::Layout::Broadcast,
            action: lume_engine::rel_stage::Action::Prepare,
        };
        let broadcast_bytes = serde_json::to_vec(&broadcast).unwrap();
        let decoded: v14::Deployment = serde_json::from_slice(&broadcast_bytes).unwrap();
        assert_eq!(decoded.base.config.parallelism, 1);
        assert_eq!(decoded.base.decode().unwrap().1, plan);
        assert!(serde_json::from_slice::<v13::Deployment>(&broadcast_bytes).is_err());
        let mut legacy = request.clone();
        legacy.plan = lume_engine::plan_wire::Plan::V1(Box::new(base.plan));
        assert!(legacy.decode().is_err());
        let mut future = request;
        future.version = 12;
        assert!(future.decode().is_err());
        let descriptor = v11::Descriptor {
            version: 11,
            plan: encoded,
            config: (&session.config).into(),
            state: (&session.config.state).into(),
            sql: "join".into(),
        };
        let bytes = serde_json::to_vec(&descriptor).unwrap();
        let decoded: v11::Descriptor = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(decoded.plan.decode().unwrap(), plan);
        assert!(serde_json::from_slice::<Descriptor>(&bytes).is_err());
    }
    #[test]
    fn relational_wire_rejects_predicate_and_projection_type_mismatches() {
        let mut session = Session::default();
        session.config.mode = ExecutionMode::Batch;
        let Prepared::Plan(plan) = session
            .prepare(
                FlinkSqlFrontend
                    .parse(
                        "SELECT a.k FROM (VALUES (1)) AS a(k) JOIN (VALUES (1)) AS b(k) ON a.k=b.k",
                    )
                    .unwrap()
                    .remove(0),
            )
            .unwrap()
        else {
            panic!("plan")
        };
        let encoded = lume_engine::plan_wire::Plan::encode(&plan).unwrap();
        let lume_engine::plan_wire::Plan::V2(mut p) = encoded else {
            panic!("v2")
        };
        let mut wrong = p.clone();
        wrong.kernel.output_schema[0].data_type = plan::LogicalType::Utf8;
        assert!(lume_engine::plan_wire::Plan::V2(wrong).decode().is_err());
        let lume_engine::plan_wire::v2::Kind::Join { condition, .. } = &mut p.input.kind else {
            panic!("join")
        };
        *condition = Some((&Expr::Literal(Value::Int(1))).into());
        assert!(lume_engine::plan_wire::Plan::V2(p).decode().is_err());
    }
    #[test]
    fn sql_parallel_v10_keeps_single_kernel_base_and_wide_literal_contract() {
        let mut session = Session::default();
        session.config.mode = ExecutionMode::Batch;
        let Prepared::Plan(plan)=session.prepare(FlinkSqlFrontend.parse("SELECT k,CAST(12345678901234567890.12 AS DECIMAL(38,2)) AS d FROM (VALUES (1)) AS t(k)").unwrap().remove(0)).unwrap()else{panic!("plan")};
        let base = Deployment {
            version: 1,
            worker_instance: "worker".into(),
            coordinator_id: "owner".into(),
            attempt_id: "attempt".into(),
            job_id: "job".into(),
            plan: (&plan).try_into().unwrap(),
            config: (&session.config).into(),
            state: (&session.config.state).into(),
            checkpoint_root: Some("/tmp/checkpoints".into()),
            restore_from: None,
            sql: "query".into(),
            checkpoint_retain: 3,
        };
        let hash = v8::Hash {
            version: 1,
            partitions: 3,
            keys: vec![0],
        };
        for stage in [
            v10::Stage::Produce { hash: hash.clone() },
            v10::Stage::Compute {
                spec: v9::Spec {
                    version: 1,
                    producer: "source".into(),
                    hash: hash.clone(),
                    stage: v9::Stage::Partition { partition: 1 },
                },
            },
            v10::Stage::RestoreFinal,
        ] {
            let request = v10::Deployment {
                version: 10,
                base: base.clone(),
                parallelism: 3,
                stage,
            };
            let bytes = serde_json::to_vec(&request).unwrap();
            let decoded: v10::Deployment = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(serde_json::to_vec(&decoded).unwrap(), bytes);
            assert_eq!(decoded.base.config().unwrap().parallelism, 1);
            assert_eq!(decoded.parallelism, 3);
        }
        let mut invalid = base;
        invalid.config.parallelism = 3;
        assert!(invalid.config().is_err());
    }
    #[test]
    fn v7_preserves_wide_decimal_plan_literals_and_rejects_mixed_layout_fields() {
        let mut session = Session::default();
        let Prepared::Plan(plan) = session
            .prepare(
                FlinkSqlFrontend
                    .parse("SELECT CAST(12345678901234567890.12 AS DECIMAL(38,2))")
                    .unwrap()
                    .remove(0),
            )
            .unwrap()
        else {
            panic!("plan")
        };
        let base = Deployment {
            version: 1,
            worker_instance: "worker".into(),
            coordinator_id: "owner".into(),
            attempt_id: "attempt".into(),
            job_id: "job".into(),
            plan: (&plan).try_into().unwrap(),
            config: (&session.config).into(),
            state: (&session.config.state).into(),
            checkpoint_root: None,
            restore_from: None,
            sql: "query".into(),
            checkpoint_retain: 3,
        };
        for message in [
            v7::Deployment::<Deployment>::Whole {
                base: Box::new(base.clone()),
                options: Default::default(),
            },
            v7::Deployment::Pipeline {
                stage: base.clone(),
                options: Default::default(),
            },
        ] {
            let bytes = serde_json::to_vec(&message).unwrap();
            let decoded: v7::Deployment<Deployment> = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(bytes, serde_json::to_vec(&decoded).unwrap());
        }
        let message = v7::Deployment::<Deployment>::Whole {
            base: Box::new(base),
            options: Default::default(),
        };
        let mut invalid = serde_json::to_value(message).unwrap();
        invalid["stage"] = serde_json::Value::Null;
        assert!(serde_json::from_value::<v7::Deployment<Deployment>>(invalid.clone()).is_err());
        invalid["stage"] = invalid["base"].clone();
        assert!(serde_json::from_value::<v7::Deployment<Deployment>>(invalid).is_err());
    }
}

/// Whole-task streaming relational admission; no network multi-input layout.
pub mod v20 {
    use super::*;
    #[derive(Clone, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Deployment {
        pub version: u32,
        pub base: v17::Base,
        pub options: Option<v7::Options>,
    }
}

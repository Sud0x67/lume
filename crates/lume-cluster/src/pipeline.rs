//! Two-stage Source -> Arrow Exchange -> Compute deployment. This adapter never
//! replans SQL or transports data batches through the Coordinator.
use crate::{
    channel::{self, Binding, Stage, StageDeployment, StageReceipt},
    client::{RemoteRuntime, normalize},
    protocol::*,
    stage_handle::Handle,
};
use lume_application::*;
use lume_core::*;
use serde::Deserialize;
use std::{
    sync::atomic::Ordering,
    time::{Duration, Instant},
};
pub struct PipelineRuntime {
    pub(crate) pool: RemoteRuntime,
    version: u32,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Capabilities {
    version: u32,
    frame_limit: usize,
    capacity_bytes: u64,
}
impl PipelineRuntime {
    pub fn connect(urls: Vec<String>, owner: String) -> Result<Self> {
        Self::connect_version(urls, owner, 3)
    }
    pub fn connect_version(urls: Vec<String>, owner: String, version: u32) -> Result<Self> {
        if !matches!(version, 2 | 3) {
            return Err(Error::validation("pipeline version must be 2 or 3"));
        }
        let pool = RemoteRuntime::connect(urls, owner)?;
        if pool.endpoints.len() < 2 {
            return Err(Error::validation(
                "pipeline placement requires two distinct Worker instances",
            ));
        }
        for index in 0..pool.endpoints.len() {
            let caps: Capabilities = pool.http.get(
                pool.url(index, "/info")
                    .replace("/rpc/v1/", &format!("/rpc/v{version}/")),
            )?;
            if caps.version != version
                || caps.frame_limit != channel::FRAME_LIMIT
                || caps.capacity_bytes != channel::CAPACITY
            {
                return Err(Error::unsupported(
                    "Worker data channel capabilities mismatch",
                ));
            }
        }
        Ok(Self { pool, version })
    }
    fn run(
        &self,
        plan: &PhysicalPlan,
        config: &SessionConfig,
        context: &ExecutionContext,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        self.run_options(plan, config, context, control, observer, None)
    }
    pub(crate) fn run_durable(
        &self,
        plan: &PhysicalPlan,
        config: &SessionConfig,
        context: &ExecutionContext,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
        options: v7::Options,
    ) -> Result<ExecutionResult> {
        if options.reconcile_only {
            return self
                .pool
                .run_durable(plan, config, context, control, observer, options);
        }
        self.run_options(plan, config, context, control, observer, Some(options))
    }
    fn run_options(
        &self,
        plan: &PhysicalPlan,
        config: &SessionConfig,
        context: &ExecutionContext,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
        options: Option<v7::Options>,
    ) -> Result<ExecutionResult> {
        self.validate_execution(plan, config)?;
        if plan.is_streaming_changes()
            && context.restore_from.as_ref().is_some_and(|p| {
                lume_engine::change_task_checkpoint::read(p).is_ok_and(|d| d.kind == "final")
            })
        {
            return self.pool.run_durable(
                plan,
                config,
                context,
                control,
                observer,
                v7::Options {
                    pin_source: false,
                    initial_checkpoint: false,
                    reconcile_only: true,
                    stop_before_input: None,
                },
            );
        }
        if plan.is_streaming_relational() || plan.is_streaming_changes() {
            return crate::multi_runtime::run(
                &self.pool, plan, config, context, control, observer, options,
            );
        }
        if self.version == 2 && context.restore_from.is_some() {
            return Err(Error::unsupported(
                "restore this pipeline's terminal snapshot using a whole-plan runtime",
            ));
        }
        let (plan, config, mut context) = normalize(plan, config, context)?;
        if context.job_id.is_empty() {
            context.job_id = format!(
                "pipeline-{}-{}",
                self.pool.coordinator_id,
                self.pool.sequence.fetch_add(1, Ordering::Relaxed)
            );
        }
        let start = self.pool.next.fetch_add(1, Ordering::Relaxed) % self.pool.endpoints.len();
        let indices = (0..self.pool.endpoints.len())
            .map(|offset| (start + offset) % self.pool.endpoints.len())
            .filter(|index| {
                let e = self.pool.endpoints[*index].lock().unwrap();
                e.state == "running" && crate::client::supports_plan(&e, &plan)
            })
            .take(2)
            .collect::<Vec<_>>();
        if indices.len() != 2 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "two reachable Workers are required for Source/Compute placement",
            ));
        }
        let source_index = indices[0];
        let compute_index = indices[1];
        let source_info = self.pool.endpoints[source_index]
            .lock()
            .unwrap()
            .info
            .clone();
        let compute_info = self.pool.endpoints[compute_index]
            .lock()
            .unwrap()
            .info
            .clone();
        let graph = ExecutionGraph::source_compute(&plan)?;
        let attempt = self.pool.sequence.fetch_add(1, Ordering::Relaxed);
        let binding = Binding {
            job_id: context.job_id.clone(),
            edge_id: graph.exchanges[0].id.clone(),
            coordinator_id: self.pool.coordinator_id.clone(),
            producer_instance: source_info.instance_id.clone(),
            producer_attempt: format!(
                "{}-{}-source-a{attempt}",
                context.job_id, self.pool.coordinator_id
            ),
            consumer_instance: compute_info.instance_id.clone(),
            consumer_attempt: format!(
                "{}-{}-compute-a{attempt}",
                context.job_id, self.pool.coordinator_id
            ),
        };
        let base = Deployment {
            version: VERSION,
            worker_instance: String::new(),
            coordinator_id: self.pool.coordinator_id.clone(),
            attempt_id: String::new(),
            job_id: context.job_id.clone(),
            plan: lume_engine::plan_wire::Plan::encode(&plan)?
                .kernel()
                .clone(),
            config: (&config).into(),
            state: (&config.state).into(),
            checkpoint_root: context.checkpoint_root.clone(),
            restore_from: context.restore_from.clone(),
            sql: context.sql.clone(),
            checkpoint_retain: context.retention.periodic.get(),
        };
        let source = StageDeployment {
            version: self.version,
            base: Deployment {
                worker_instance: source_info.instance_id,
                attempt_id: binding.producer_attempt.clone(),
                ..base.clone()
            },
            stage: Stage::Source {
                binding: binding.clone(),
            },
        };
        let compute = StageDeployment {
            version: self.version,
            base: Deployment {
                worker_instance: compute_info.instance_id,
                attempt_id: binding.consumer_attempt.clone(),
                ..base
            },
            stage: Stage::Compute {
                binding,
                producer_url: self.pool.endpoints[source_index]
                    .lock()
                    .unwrap()
                    .url
                    .clone(),
            },
        };
        let extended = plan
            .contains_cumulate()
            .then(|| lume_engine::plan_wire::Plan::encode(&plan))
            .transpose()?;
        let mut stages = [
            Handle::new(source_index, source, extended.clone()),
            Handle::new(compute_index, compute, extended),
        ];
        let mut failure = None;
        for index in 0..2 {
            let endpoint = self.pool.endpoints[stages[index].index]
                .lock()
                .unwrap()
                .url
                .clone();
            let deployment = observer
                .deployment_requested(&DeploymentIntent {
                    endpoint,
                    worker_instance: stages[index].deployment.base.worker_instance.clone(),
                    coordinator_id: self.pool.coordinator_id.clone(),
                    attempt_id: stages[index].deployment.base.attempt_id.clone(),
                })
                .and_then(|_| {
                    self.deploy(
                        &stages[index],
                        if index == 1 { Some(&stages[0]) } else { None },
                        control,
                        options.as_ref(),
                    )
                });
            match deployment {
                Ok(()) => stages[index].possible = true,
                Err(error) => {
                    stages[index].possible = error.code == ErrorCode::Io;
                    failure = Some(error);
                    break;
                }
            }
        }
        let mut command_id = 0;
        let mut began = false;
        let mut cleanup = None;
        let mut success = None;
        loop {
            if self.version == 3
                && stages[0].command.is_none()
                && !control.cancelled()
                && let Some(command) = control.snapshot_command()
            {
                command_id += 1;
                stages[0].command = Some(v3::Command {
                    id: command_id,
                    snapshot: (&command).into(),
                });
            }
            let cancelling = failure.is_some() || control.cancelled();
            for (index, stage) in stages.iter_mut().enumerate() {
                if !stage.possible {
                    continue;
                }
                let cancel = cancelling || (index == 0 && success.is_some());
                if let Err(error) = stage.pump(&self.pool, cancel, observer) {
                    if failure.is_none() {
                        failure = Some(error.clone());
                    }
                    stage.done = Some(Err(error));
                    stage.possible = false;
                }
            }
            if stages.iter().all(|s| s.started) && !began {
                observer.started();
                began = true;
            }
            if let Some(Ok(result)) = &stages[1].done {
                success = Some(result.clone());
            }
            if success.is_none() {
                for stage in &stages {
                    if let Some(Err(error)) = &stage.done
                        && failure.is_none()
                    {
                        failure = Some(error.clone());
                    }
                }
            }
            if failure.is_some() || success.is_some() || control.cancelled() {
                cleanup.get_or_insert_with(Instant::now);
            }
            if stages.iter().all(|s| !s.possible || s.done.is_some()) {
                // One final cumulative ACK retires reports; terminal facts do not
                // depend on successfully delivering this memory-cleanup ACK.
                for (index, stage) in stages.iter_mut().enumerate() {
                    if stage.possible {
                        let _ = stage.pump(&self.pool, index == 0, observer);
                    }
                }
                if let Some(result) = success {
                    return Ok(result);
                }
                let mut error = failure.unwrap_or_else(|| {
                    Error::new(ErrorCode::Cancelled, "pipeline cancelled before completion")
                });
                // A downstream reader can report the producer's stale identity
                // before that producer's control exchange sees the new process.
                // Classify only a verified changed incarnation as Worker loss.
                for stage in &stages {
                    error = self.pool.classify_attempt_error(
                        stage.index,
                        &stage.deployment.base.worker_instance,
                        error,
                    );
                }
                return Err(error);
            }
            if cleanup.is_some_and(|start| start.elapsed() > Duration::from_millis(LEASE_MS + 2000))
            {
                if let Some(result) = success {
                    return Ok(result);
                }
                return Err(Error::new(
                    ErrorCode::Io,
                    format!(
                        "pipeline termination was not confirmed after lease expiry; inspect attempts and durable decisions; previous result: {}",
                        failure.map_or_else(
                            || "cancellation requested".into(),
                            |error| error.to_string()
                        )
                    ),
                ));
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    fn deploy(
        &self,
        stage: &Handle,
        keepalive: Option<&Handle>,
        control: &dyn ExecutionControl,
        options: Option<&v7::Options>,
    ) -> Result<()> {
        let until = Instant::now() + Duration::from_millis(LEASE_MS + 1000);
        loop {
            if control.cancelled() {
                return Err(Error::new(
                    ErrorCode::Cancelled,
                    "pipeline cancelled during deployment",
                ));
            }
            if let Some(source) = keepalive {
                if self.version == 3 {
                    let _ = self.pool.http.call::<channel::Receipt3>(
                        source.url(&self.pool, "exchange"),
                        Some(&v3::Control {
                            request: source.request(false),
                            command: None,
                        }),
                    );
                } else {
                    let _ = self.pool.http.call::<StageReceipt>(
                        source.url(&self.pool, "exchange"),
                        Some(&source.request(false)),
                    );
                }
            }
            let admitted = if let Some(plan) = &stage.extended_plan {
                let options = options.map(|o| {
                    if stage.source() {
                        o.clone()
                    } else {
                        v7::Options::default()
                    }
                });
                self.pool.http.call::<Info>(
                    self.pool
                        .url(stage.index, "/tasks/deploy")
                        .replace("/rpc/v1/", "/rpc/v19/"),
                    Some(&v19::Deployment {
                        version: 19,
                        base: v17::Base::from_base(&stage.deployment.base, plan.clone()),
                        pipeline: Some(stage.deployment.stage.clone()),
                        options,
                        batch: None,
                        parallelism: 1,
                    }),
                )
            } else if let Some(options) = options {
                let options = if stage.source() {
                    options.clone()
                } else {
                    v7::Options::default()
                };
                self.pool.http.call::<Info>(
                    self.pool
                        .url(stage.index, "/tasks/deploy")
                        .replace("/rpc/v1/", "/rpc/v7/"),
                    Some(&v7::Deployment::Pipeline {
                        stage: stage.deployment.clone(),
                        options,
                    }),
                )
            } else {
                self.pool.http.call::<Info>(
                    self.pool
                        .url(stage.index, "/tasks/deploy")
                        .replace("/rpc/v1/", &format!("/rpc/v{}/", self.version)),
                    Some(&stage.deployment),
                )
            };
            match admitted {
                Ok(info) => {
                    self.pool.update(stage.index, info)?;
                    return Ok(());
                }
                Err(error) if error.code == ErrorCode::Io && Instant::now() < until => {
                    std::thread::sleep(Duration::from_millis(50))
                }
                Err(error) => {
                    return Err(self.pool.classify_attempt_error(
                        stage.index,
                        &stage.deployment.base.worker_instance,
                        error,
                    ));
                }
            }
        }
    }
}
impl ExecutionRuntime for PipelineRuntime {
    fn checkpoint_lineage(&self, location: &str, roots: &[String]) -> Result<String> {
        self.pool.checkpoint_lineage(location, roots)
    }
    fn dispose_savepoint(&self, location: &str, key: &str) -> Result<SavepointDisposal> {
        self.pool.dispose_savepoint(location, key)
    }
    fn disposed_savepoints(&self, context: &ExecutionContext) -> Result<Vec<String>> {
        self.pool.disposed_savepoints(context)
    }

    fn explain_execution(
        &self,
        p: &PhysicalPlan,
        c: &SessionConfig,
    ) -> Result<ExecutionExplanation> {
        self.validate_execution(p, c)?;
        ExecutionExplanation::pipeline(p, c)
    }

    fn supports_automatic_restart(&self) -> bool {
        self.version == 3
    }
    fn restart_checkpoint(
        &self,
        context: &ExecutionContext,
        control: &dyn ExecutionControl,
    ) -> Result<String> {
        self.pool.restart_cut(context, control)
    }
    fn checkpoint_scope(&self) -> &'static str {
        if self.version == 3 {
            "source_compute_aligned"
        } else {
            "terminal_commit_only"
        }
    }
    fn correlates_snapshots(&self) -> bool {
        self.version == 3
    }
    fn supports_snapshots(&self) -> bool {
        self.version == 3
    }
    fn execution_layout(&self) -> &'static str {
        "source_compute"
    }
    fn reports_deployment(&self) -> bool {
        true
    }
    fn workers(&self) -> Vec<WorkerView> {
        self.pool.workers()
    }
    fn validate_execution(&self, plan: &PhysicalPlan, config: &SessionConfig) -> Result<()> {
        if plan.is_streaming_relational() || plan.is_streaming_changes() {
            if self.version != 3 {
                return Err(Error::unsupported(
                    "multi-Source streaming requires the modern pipeline layout",
                ));
            }
            return crate::multi_runtime::validate(&self.pool, plan, config);
        }
        if matches!(plan.source, SourcePlan::Relational(_)) {
            return Err(Error::unsupported(
                "this deployment layout requires a relational plan protocol before running JOIN",
            ));
        }

        if config.parallelism != 1 {
            return Err(Error::unsupported(
                "Forward streaming layout supports parallelism 1; multi-partition streaming is not implemented",
            ));
        }
        self.pool.require_computed(plan, 2)?;
        if self.version == 2 && plan.contains_cumulate() {
            return Err(Error::unsupported(
                "CUMULATE pipeline requires the v3 layout",
            ));
        }
        if self.version == 2 && config.checkpoint_interval_ms.is_some() {
            return Err(Error::unsupported(
                "pipeline periodic snapshots require distributed Barriers; use whole-plan deployment for current recovery support",
            ));
        }
        if config.memory_limit_bytes < 2 * 1024 * 1024 {
            return Err(Error::validation(
                "pipeline task memory must be at least 2 MiB",
            ));
        }
        Ok(())
    }
    fn recovery_descriptor(&self, location: &str) -> Result<RecoveryDescriptor> {
        if self.version == 3 {
            let descriptor = self.pool.recovery_descriptor(location)?;
            self.validate_execution(&descriptor.plan, &descriptor.config)?;
            Ok(descriptor)
        } else {
            Err(Error::unsupported(
                "v2 pipelines cannot restore nonterminal state",
            ))
        }
    }
    fn execute(
        &self,
        p: &PhysicalPlan,
        c: &SessionConfig,
        k: &dyn ExecutionControl,
        o: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        self.run(p, c, &ExecutionContext::default(), k, o)
    }
    fn execute_with_context(
        &self,
        p: &PhysicalPlan,
        c: &SessionConfig,
        x: &ExecutionContext,
        k: &dyn ExecutionControl,
        o: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        self.run(p, c, x, k, o)
    }
}

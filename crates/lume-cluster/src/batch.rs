//! Blocking-stage deployment adapter. Core owns stage ordering and retry rules;
//! the adapter performs explicit side effects and reports actual placements.
use crate::{
    batch_store::BatchStore,
    client::{RemoteRuntime, normalize},
    protocol::v5,
};
use lume_application::*;
use lume_core::*;
use lume_engine::{checkpoint, shuffle};
use std::{
    path::{Path, PathBuf},
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};
#[derive(Clone, Copy)]
struct StageSpec<'a> {
    plan: &'a PhysicalPlan,
    config: &'a SessionConfig,
    context: &'a ExecutionContext,
}
pub struct BatchRuntime {
    pool: RemoteRuntime,
    retries: u16,
    store: Option<Arc<BatchStore>>,
    hash_config: Option<(u16, Vec<String>)>,
    parallelism: u16,
    rel_store: Option<Arc<crate::rel_store::RelStore>>,
    join_layout: RelBatchLayout,
}
impl BatchRuntime {
    pub fn connect(urls: Vec<String>, owner: String, retries: u16) -> Result<Self> {
        if retries > 100 {
            return Err(Error::validation("at most 100 batch retries"));
        }
        let pool = RemoteRuntime::connect(urls, owner)?;
        if pool.endpoints.iter().any(|e| !e.lock().unwrap().batch) {
            return Err(Error::unsupported("blocking layout needs v5 Workers"));
        }
        Ok(Self {
            pool,
            retries,
            store: None,
            hash_config: None,
            parallelism: 1,
            rel_store: None,
            join_layout: RelBatchLayout::Hash,
        })
    }
    pub fn connect_durable(
        urls: Vec<String>,
        owner: String,
        retries: u16,
        root: &Path,
    ) -> Result<Self> {
        let store = Arc::new(BatchStore::open(root)?);
        let mut runtime = Self::connect(urls, owner, retries)?;
        for endpoint in runtime.pool.endpoints.iter() {
            let url = endpoint.lock().unwrap().url.clone();
            let info = runtime
                .pool
                .http
                .get::<serde_json::Value>(format!("{url}/rpc/v6/info"))?;
            if info["version"] != 6 || info["batch_retirement"] != true {
                return Err(Error::unsupported(
                    "durable batch Coordinator requires v6 retirement support",
                ));
            }
        }
        runtime.store = Some(store);
        runtime.rel_store = Some(Arc::new(crate::rel_store::RelStore::open(root)?));
        Ok(runtime)
    }
    pub fn with_broadcast(mut self, enabled: bool) -> Self {
        self.join_layout = if enabled {
            RelBatchLayout::Broadcast
        } else {
            RelBatchLayout::Hash
        };
        self
    }
    fn relation_layout(
        &self,
        p: &PhysicalPlan,
        c: &SessionConfig,
        restore: bool,
    ) -> RelBatchLayout {
        if p.distinct
            && c.parallelism > 1
            && (!restore
                || self
                    .pool
                    .endpoints
                    .iter()
                    .any(|e| e.lock().unwrap().rel_distinct))
        {
            self.join_layout.with_parallel_distinct()
        } else {
            self.join_layout
        }
    }
    fn validate_relation(
        &self,
        plan: &PhysicalPlan,
        config: &SessionConfig,
        layout: RelBatchLayout,
    ) -> Result<()> {
        lume_engine::rel_stage::validate_layout(plan, config, layout)?;
        if self.rel_store.is_none()
            || self.hash_config.is_some()
            || self.parallelism != 1
            || config.checkpoint_interval_ms.is_some()
        {
            return Err(Error::unsupported(
                "relational DAG requires durable unpartitioned batch layout without periodic checkpoints",
            ));
        }
        if !self.pool.endpoints.iter().any(|e| {
            let e = e.lock().unwrap();
            (if plan.window.is_some() {
                e.relational_time_batch
            } else if layout.parallel_distinct() {
                e.rel_distinct
            } else if plan.contains_shared() {
                e.rel_shared
            } else if plan.contains_union() {
                e.rel_union
            } else if layout.is_broadcast() {
                e.rel_broadcast
            } else if config.parallelism == 1 {
                e.rel_stages
            } else {
                e.rel_parallel
            }) && crate::client::supports_plan(&e, plan)
        }) {
            return Err(Error::unsupported(
                "relational DAG requires v12/v13 (Hash), v14 (Broadcast), v15 (UNION), v16 (shared), v17 (parallel DISTINCT), or v23 (relation windows) Workers with the required Source capabilities",
            ));
        }
        Ok(())
    }
    fn admit_relation(
        &self,
        p: &PhysicalPlan,
        c: &SessionConfig,
        x: &ExecutionContext,
        created: u64,
        layout: RelBatchLayout,
    ) -> Result<()> {
        let store = self
            .rel_store
            .as_ref()
            .ok_or_else(|| Error::unsupported("relational DAG needs durable storage"))?;
        if layout == RelBatchLayout::Hash {
            store.admit(p, c, x, created, &self.pool.coordinator_id, self.retries)
        } else {
            store.admit_layout(
                p,
                c,
                x,
                created,
                &self.pool.coordinator_id,
                (self.retries, layout),
            )
        }
    }
    pub fn with_hash_partitions(mut self, count: u16, keys: Vec<String>) -> Result<Self> {
        if count == 1 && keys.is_empty() {
            return Ok(self);
        }
        if !(2..=32).contains(&count) || keys.is_empty() {
            return Err(Error::validation(
                "hash batch requires 2..32 partitions and source column names",
            ));
        }
        if !self
            .pool
            .endpoints
            .iter()
            .any(|e| e.lock().unwrap().hash_batch)
        {
            return Err(Error::unsupported(
                "hash batch requires at least one v8 Worker",
            ));
        }
        self.hash_config = Some((count, keys));
        Ok(self)
    }
    pub fn with_parallelism(mut self, count: u16) -> Result<Self> {
        if !(1..=32).contains(&count)
            || (count > 1 && (self.hash_config.is_none() || self.store.is_none()))
        {
            return Err(Error::validation(
                "parallel batch requires a durable hash layout and 1..32 parallelism",
            ));
        }
        if count > 1
            && !self
                .pool
                .endpoints
                .iter()
                .any(|e| e.lock().unwrap().partition_compute)
        {
            return Err(Error::unsupported(
                "parallel batch needs v9 materialization Workers",
            ));
        }
        self.parallelism = count;
        Ok(self)
    }
    fn configured_hash(&self, plan: &PhysicalPlan) -> Result<Option<HashPartitioning>> {
        let Some((count, names)) = &self.hash_config else {
            return Ok(None);
        };
        let schema = shuffle::source_schema(plan);
        let keys = names
            .iter()
            .map(|name| {
                schema
                    .iter()
                    .position(|field| field.name.eq_ignore_ascii_case(name))
                    .ok_or_else(|| {
                        Error::validation(format!("hash Source column '{name}' does not exist"))
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        let hash = HashPartitioning {
            partitions: *count,
            keys,
            version: 1,
        };
        hash.validate(&schema)?;
        Ok(Some(hash))
    }
    fn admission_policy(
        &self,
        plan: &PhysicalPlan,
        config: &SessionConfig,
    ) -> Result<(Option<HashPartitioning>, u16)> {
        if config.parallelism == 0 {
            return Err(Error::validation("parallelism must be positive"));
        }
        if config.parallelism > 32 {
            return Err(Error::unsupported(
                "batch parallelism supports at most 32 tasks",
            ));
        }
        if config.parallelism > 1 {
            let parallelism = config.parallelism as u16;
            let hash = self
                .configured_hash(plan)?
                .map_or_else(|| automatic_batch_hash(plan, parallelism), Ok)?;
            if self.store.is_none() {
                return Err(Error::unsupported(
                    "SQL parallel batch requires durable stage storage",
                ));
            }
            Ok((Some(hash), parallelism))
        } else {
            Ok((self.configured_hash(plan)?, self.parallelism))
        }
    }
    fn hash(
        &self,
        plan: &PhysicalPlan,
        context: &ExecutionContext,
    ) -> Result<Option<HashPartitioning>> {
        if let Some(store) = &self.store
            && store.get(&context.job_id).is_some()
        {
            return Ok(store.hash(&context.job_id));
        }
        self.configured_hash(plan)
    }
    fn available(
        &self,
        root: &Path,
        producer: &str,
        spec: StageSpec<'_>,
        control: &dyn ExecutionControl,
    ) -> bool {
        match self.hash(spec.plan, spec.context) {
            Ok(Some(hash)) => lume_engine::partitioned_shuffle::validate_files(
                root,
                &spec.context.job_id,
                producer,
                spec.plan,
                spec.config,
                &hash,
                control,
            )
            .is_ok(),
            Ok(None) => shuffle::ShuffleInput::open(
                root,
                &spec.context.job_id,
                producer,
                spec.plan,
                spec.config,
                control,
            )
            .is_ok(),
            Err(_) => false,
        }
    }
    fn persist(
        &self,
        context: &ExecutionContext,
        schedule: &BatchSchedule,
        producer: Option<&str>,
    ) -> Result<()> {
        if let Some(store) = &self.store {
            store.update(&context.job_id, |g| {
                g.scheduled(schedule, producer);
                Ok(())
            })?;
        }
        Ok(())
    }
    fn retire(&self, context: &ExecutionContext) -> Result<()> {
        let Some(graph) = self.store.as_ref().and_then(|s| s.get(&context.job_id)) else {
            return Ok(());
        };
        // One lease grace period for the graph, rather than one per attempt.
        let deadline = Instant::now() + Duration::from_millis(crate::protocol::LEASE_MS + 2000);
        let mut pending = graph.intents;
        while !pending.is_empty() {
            pending.retain(|intent| {
                let response = self.pool.http.call::<crate::protocol::v6::Retirement>(
                    format!("{}/rpc/v6/tasks/{}/retire", intent.endpoint, intent.attempt),
                    Some(&intent.identity),
                );
                match response {
                    Ok(r) if r.version == 6 && r.done => false,
                    Err(e) if e.code == ErrorCode::NotFound => false,
                    Err(e) if e.code == ErrorCode::Conflict => !self
                        .pool
                        .http
                        .get::<crate::protocol::Info>(format!("{}/rpc/v1/info", intent.endpoint))
                        .is_ok_and(|info| info.instance_id != intent.identity.worker_instance),
                    _ => true,
                }
            });
            if pending.is_empty() {
                break;
            }
            if Instant::now() >= deadline {
                // Unreachable or paused workers cannot extend the old lease.
                // Every kernel rechecks expiration AFTER acquiring writer.lock.
                // settle() still refuses recovery while an old writer holds it.
                break;
            }
            std::thread::sleep(Duration::from_millis(30));
        }
        Ok(())
    }
    fn stage(
        &self,
        stage: v5::Stage,
        spec: StageSpec<'_>,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
        progress: &mut BatchStageProgress,
    ) -> Result<ExecutionResult> {
        let StageSpec {
            plan,
            config,
            context,
        } = spec;
        let deadline = Instant::now() + Duration::from_secs(8);
        loop {
            if control.cancelled() {
                return Err(Error::new(
                    ErrorCode::Cancelled,
                    "batch scheduling cancelled",
                ));
            }
            progress.phase = "deploying".into();
            observer.batch_stage(progress);
            let mut tap = StageObserver {
                inner: observer,
                progress,
                source: matches!(stage, v5::Stage::Produce),
                store: self.store.as_deref(),
                http: &self.pool.http,
                job: &context.job_id,
                stage: stage.clone(),
            };
            let result = self.pool.run_stage(
                plan,
                config,
                context,
                control,
                &mut tap,
                (
                    stage.clone(),
                    if matches!(stage, v5::Stage::RestoreFinal) {
                        None
                    } else {
                        self.hash(plan, context)?
                    },
                ),
            );
            match result {
                Err(error)
                    if error.code == ErrorCode::ResourceExhausted
                        && tap.progress.attempt.is_none()
                        && Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(50));
                }
                result => return result,
            }
        }
    }
    fn run(
        &self,
        plan: &PhysicalPlan,
        config: &SessionConfig,
        context: &ExecutionContext,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        if matches!(plan.source, SourcePlan::Relational(_)) {
            let store = self
                .rel_store
                .as_ref()
                .ok_or_else(|| Error::unsupported("relational DAG needs durable storage"))?;
            let existing = store.get(&context.job_id);
            let layout = existing.as_ref().map_or_else(
                || self.relation_layout(plan, config, context.restore_from.is_some()),
                |r| r.layout(),
            );
            self.validate_relation(plan, config, layout)?;
            if existing.is_none() {
                self.admit_relation(plan, config, context, checkpoint::now(), layout)?;
            }
            return crate::rel_runtime::Execution {
                pool: &self.pool,
                store,
                job: &context.job_id,
                layout,
            }
            .run(control, observer);
        }
        let (mut plan, mut config, mut context) = normalize(plan, config, context)?;
        let graph = self.store.as_ref().and_then(|s| s.get(&context.job_id));
        if self.store.is_some() && graph.is_none() {
            return Err(Error::validation(
                "batch execution was not durably admitted",
            ));
        }
        if let Some(graph) = &graph {
            plan = graph.plan.clone().decode()?;
            config = graph.config()?;
            context = graph.context();
        }
        if self.store.is_none() {
            self.validate_execution(&plan, &config)?;
        }
        self.pool.require_computed(&plan, 1)?;
        BatchSchedule::new(&plan, self.retries)?;
        if let Some(hash) = self.hash(&plan, &context)? {
            hash.validate(&shuffle::source_schema(&plan))?;
            self.pool.require_hash(&plan)?;
        }
        if graph
            .as_ref()
            .is_some_and(|g| g.owner != self.pool.coordinator_id)
        {
            self.retire(&context)?;
            if let Some(store) = &self.store {
                store.update(&context.job_id, |g| {
                    g.owner = self.pool.coordinator_id.clone();
                    g.recoveries = g
                        .recoveries
                        .checked_add(1)
                        .ok_or_else(|| Error::validation("Coordinator recovery count exhausted"))?;
                    Ok(())
                })?;
            }
        }
        if graph.as_ref().is_some_and(|g| g.cancelled) {
            let directory =
                Path::new(context.checkpoint_root.as_deref().unwrap()).join(&context.job_id);
            // A durable commit decision wins a concurrent Cancel. Reconcile it
            // without reading Source; otherwise cancellation suppresses rescheduling.
            if let Some(location) = self.settle(&context, &NeverCancelled)? {
                let mut restore = context.clone();
                restore.restore_from = Some(location);
                let mut p = progress(1, 0);
                let result = self.stage(
                    v5::Stage::RestoreFinal,
                    StageSpec {
                        plan: &plan,
                        config: &config,
                        context: &restore,
                    },
                    &NeverCancelled,
                    observer,
                    &mut p,
                );
                if result.is_ok() {
                    release_shuffle(&directory, observer);
                }
                return result;
            }
            release_shuffle(&directory, observer);
            return Err(Error::new(
                ErrorCode::Cancelled,
                "durable cancellation survived Coordinator restart",
            ));
        }
        if context.job_id.is_empty() {
            context.job_id = format!(
                "batch-{}-{}",
                self.pool.coordinator_id,
                self.pool.sequence.fetch_add(1, Ordering::Relaxed)
            );
        }
        if let Some(location) = &context.restore_from {
            if !checkpoint::read(location)?.terminal {
                return Err(Error::unsupported(
                    "blocking batch restores Final decisions only",
                ));
            }
            let mut progress = progress(1, 0);
            let result = self.stage(
                v5::Stage::RestoreFinal,
                StageSpec {
                    plan: &plan,
                    config: &config,
                    context: &context,
                },
                control,
                observer,
                &mut progress,
            );
            progress.phase = if result.is_ok() {
                "completed"
            } else {
                "failed"
            }
            .into();
            observer.batch_stage(&progress);
            if result.is_ok()
                && let Some(directory) = Path::new(location).parent()
            {
                release_shuffle(directory, observer);
            }
            return result;
        }
        let directory = PathBuf::from(
            context
                .checkpoint_root
                .as_ref()
                .ok_or_else(|| Error::validation("blocking stages require a checkpoint root"))?,
        )
        .join(&context.job_id);
        let root = directory.join("shuffle");
        let mut schedule = if let Some(graph) = &graph {
            graph.schedule()?
        } else {
            BatchSchedule::new(&plan, self.retries)?
        };
        let mut producer = graph.as_ref().and_then(|g| g.producer.clone());
        if graph
            .as_ref()
            .is_some_and(|g| g.owner != self.pool.coordinator_id)
        {
            // The durable decision takes precedence over stage reports, including
            // reports lost just before Coordinator death.
            if let Some(location) = self.settle(&context, control)? {
                let mut restore = context.clone();
                restore.restore_from = Some(location);
                let mut p = progress(1, schedule.generation);
                let result = self.stage(
                    v5::Stage::RestoreFinal,
                    StageSpec {
                        plan: &plan,
                        config: &config,
                        context: &restore,
                    },
                    control,
                    observer,
                    &mut p,
                );
                p.phase = if result.is_ok() {
                    "completed"
                } else {
                    "failed"
                }
                .into();
                observer.batch_stage(&p);
                if result.is_ok() {
                    release_shuffle(&directory, observer);
                }
                return result;
            }
            if matches!(
                schedule.phase,
                BatchPhase::Producing | BatchPhase::Consuming
            ) {
                let available = producer.as_deref().is_some_and(|id| {
                    self.available(
                        &root,
                        id,
                        StageSpec {
                            plan: &plan,
                            config: &config,
                            context: &context,
                        },
                        control,
                    )
                });
                let retry = schedule.retry(available);
                self.persist(&context, &schedule, producer.as_deref())?;
                retry?;
            }
            if let Some(store) = &self.store {
                store.update(&context.job_id, |g| {
                    g.owner = self.pool.coordinator_id.clone();
                    Ok(())
                })?;
            }
        }
        let mut source = progress(0, 0);
        let mut compute = progress(1, 0);
        observer.batch_stage(&source);
        observer.batch_stage(&compute);
        if let Some(producer) = producer.as_deref()
            && let Some(hash) = self.hash(&plan, &context)?
            && let Ok(set) = lume_engine::partitioned_shuffle::inspect(
                &root,
                &context.job_id,
                producer,
                &plan,
                &config,
                &hash,
            )
        {
            source = progress(0, schedule.generation);
            source.phase = "sealed".into();
            source.rows = set.rows();
            source.bytes = set.bytes();
            source.partition = Some(
                lume_engine::partitioned_shuffle::manifest(&root, producer)
                    .to_string_lossy()
                    .into_owned(),
            );
            observer.batch_stage(&source);
            observer.hash_shuffle_progress(&set.progress("sealed"));
        }
        let result = (|| {
            loop {
                if schedule.phase == BatchPhase::Pending {
                    schedule.produce()?;
                    self.persist(&context, &schedule, None)?;
                    source = progress(0, schedule.generation);
                    match self.stage(
                        v5::Stage::Produce,
                        StageSpec {
                            plan: &plan,
                            config: &config,
                            context: &context,
                        },
                        control,
                        observer,
                        &mut source,
                    ) {
                        Ok(output) => {
                            let attempt = source.attempt.as_ref().ok_or_else(|| {
                                Error::new(ErrorCode::Internal, "producer did not report placement")
                            })?;
                            let hash = self.hash(&plan, &context)?;
                            let path = if hash.is_some() {
                                lume_engine::partitioned_shuffle::manifest(&root, attempt)
                            } else {
                                shuffle::manifest(&root, attempt)
                            };
                            let expected = path.to_string_lossy().into_owned();
                            if output.output_files != vec![expected.clone()] {
                                break Err(Error::validation(
                                    "producer returned a foreign partition",
                                ));
                            }
                            let (rows, bytes) = if let Some(hash) = hash {
                                let set = lume_engine::partitioned_shuffle::inspect(
                                    &root,
                                    &context.job_id,
                                    attempt,
                                    &plan,
                                    &config,
                                    &hash,
                                )?;
                                observer.hash_shuffle_progress(&set.progress("sealed"));
                                (set.rows(), set.bytes())
                            } else {
                                let p = shuffle::inspect(
                                    &root,
                                    &context.job_id,
                                    attempt,
                                    &plan,
                                    &config,
                                )?;
                                (p.rows, p.bytes)
                            };
                            source.phase = "sealed".into();
                            source.partition = Some(expected);
                            source.rows = rows;
                            source.bytes = bytes;
                            observer.batch_stage(&source);
                            producer = Some(attempt.clone());
                            schedule.seal()?;
                            self.persist(&context, &schedule, producer.as_deref())?;
                        }
                        Err(error) => {
                            source.phase = if error.code == ErrorCode::Cancelled {
                                "cancelled"
                            } else {
                                "failed"
                            }
                            .into();
                            source.error = Some(error.clone());
                            observer.batch_stage(&source);
                            if error.code != ErrorCode::Io {
                                break Err(error);
                            }
                            let retry = schedule.retry(false);
                            self.persist(&context, &schedule, producer.as_deref())?;
                            if retry.is_err() {
                                break Err(error);
                            }
                            self.retire(&context)?;
                            self.settle(&context, control)?;
                            self.pool.refresh_for_restart();
                            continue;
                        }
                    }
                }
                schedule.consume()?;
                self.persist(&context, &schedule, producer.as_deref())?;
                compute = progress(1, schedule.generation);
                let result = if let Some(store) = &self.store
                    && store.fanout(&context.job_id).is_some()
                {
                    crate::batch_fanout::Computation {
                        pool: &self.pool,
                        store,
                        plan: &plan,
                        config: &config,
                        context: &context,
                        hash: &self
                            .hash(&plan, &context)?
                            .expect("parallel admission has hash"),
                        producer: producer.as_deref().expect("sealed producer"),
                    }
                    .execute(control, observer)
                } else {
                    self.stage(
                        v5::Stage::Consume {
                            producer: producer.clone().expect("sealed producer"),
                        },
                        StageSpec {
                            plan: &plan,
                            config: &config,
                            context: &context,
                        },
                        control,
                        observer,
                        &mut compute,
                    )
                };

                match result {
                    Ok(result) => {
                        compute.rows = result.metrics.input_rows;
                        schedule.complete()?;
                        self.persist(&context, &schedule, producer.as_deref())?;
                        compute.phase = "completed".into();
                        observer.batch_stage(&compute);
                        break Ok(result);
                    }
                    Err(error) => {
                        compute.phase = if error.code == ErrorCode::Cancelled {
                            "cancelled"
                        } else {
                            "failed"
                        }
                        .into();
                        compute.error = Some(error.clone());
                        observer.batch_stage(&compute);
                        self.retire(&context)?;
                        let final_decision = self.settle(&context, control)?;
                        if let Some(location) = final_decision {
                            let mut restore = context.clone();
                            restore.restore_from = Some(location);
                            self.pool.refresh_for_restart();
                            // A durable decision must be reconciled, never recomputed.
                            compute.attempt = None;
                            compute.error = None;
                            let result = self.stage(
                                v5::Stage::RestoreFinal,
                                StageSpec {
                                    plan: &plan,
                                    config: &config,
                                    context: &restore,
                                },
                                control,
                                observer,
                                &mut compute,
                            );
                            if result.is_ok() {
                                schedule.complete()?;
                                self.persist(&context, &schedule, producer.as_deref())?;
                            }
                            compute.phase = if result.is_ok() {
                                "completed"
                            } else {
                                "failed"
                            }
                            .into();
                            observer.batch_stage(&compute);
                            break result;
                        }
                        if !matches!(error.code, ErrorCode::Io | ErrorCode::NotFound) {
                            break Err(error);
                        }
                        let available = self.available(
                            &root,
                            producer.as_deref().unwrap(),
                            StageSpec {
                                plan: &plan,
                                config: &config,
                                context: &context,
                            },
                            control,
                        );
                        if !available {
                            source.phase = "invalidated".into();
                            observer.batch_stage(&source);
                        }
                        let retry = schedule.retry(available);
                        self.persist(&context, &schedule, producer.as_deref())?;
                        if retry.is_err() {
                            break Err(error);
                        }
                        self.pool.refresh_for_restart();
                    }
                }
            }
        })();
        let result = if result
            .as_ref()
            .is_err_and(|e| e.code == ErrorCode::Cancelled)
        {
            self.retire(&context)?;
            if let Some(location) = self.settle(&context, &NeverCancelled)? {
                let mut restore = context.clone();
                restore.restore_from = Some(location);
                compute.attempt = None;
                compute.error = None;
                let reconciled = self.stage(
                    v5::Stage::RestoreFinal,
                    StageSpec {
                        plan: &plan,
                        config: &config,
                        context: &restore,
                    },
                    &NeverCancelled,
                    observer,
                    &mut compute,
                );
                compute.phase = if reconciled.is_ok() {
                    "completed"
                } else {
                    "failed"
                }
                .into();
                observer.batch_stage(&compute);
                reconciled
            } else {
                result
            }
        } else {
            result
        };
        // Pending/accepted partitions are disposable once the graph has retired.
        let retired = result.is_ok()
            || result
                .as_ref()
                .is_err_and(|e| e.code == ErrorCode::Cancelled);
        if retired && release_shuffle(&directory, observer) {
            source.phase = "released".into();
            observer.batch_stage(&source);
        }
        result
    }
    fn settle(
        &self,
        context: &ExecutionContext,
        control: &dyn ExecutionControl,
    ) -> Result<Option<String>> {
        let directory = if let Some(location) = &context.restore_from {
            Path::new(location)
                .parent()
                .ok_or_else(|| Error::validation("Final has no lineage"))?
                .to_owned()
        } else {
            Path::new(
                context
                    .checkpoint_root
                    .as_deref()
                    .ok_or_else(|| Error::validation("missing batch root"))?,
            )
            .join(&context.job_id)
        };
        let deadline = Instant::now() + Duration::from_secs(8);
        loop {
            if control.cancelled() {
                return Err(Error::new(ErrorCode::Cancelled, "batch recovery cancelled"));
            }
            match FileLease::acquire(&directory) {
                Ok(_lock) => {
                    let mut latest = None;
                    if directory.exists() {
                        for file in std::fs::read_dir(&directory).map_err(io)? {
                            let file = file.map_err(io)?;
                            let name = file.file_name();
                            if let Some(id) = name
                                .to_str()
                                .and_then(|s| s.strip_prefix("checkpoint-"))
                                .and_then(|s| s.strip_suffix(".json"))
                                .and_then(|s| s.parse::<u64>().ok())
                                && latest.as_ref().is_none_or(|(old, _)| id > *old)
                            {
                                latest = Some((id, file.path()));
                            }
                        }
                    }
                    if let Some((_, path)) = latest {
                        let path = path.to_string_lossy().into_owned();
                        if !checkpoint::read(&path)?.terminal {
                            return Err(Error::validation("batch produced a nonterminal decision"));
                        }
                        return Ok(Some(path));
                    }
                    return Ok(None);
                }
                Err(_) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(30))
                }
                Err(error) => return Err(error),
            }
        }
    }
}
fn release_shuffle(directory: &Path, observer: &mut dyn ExecutionObserver) -> bool {
    let result = FileLease::acquire(directory).and_then(|_lock| {
        lume_engine::batch_compute::cleanup(&directory.join("shuffle"))?;
        shuffle::cleanup(&directory.join("shuffle"))
    });
    if let Err(error) = result {
        observer.checkpoint_cleanup(&CheckpointCleanup {
            error: Some(error),
            ..Default::default()
        });
        false
    } else {
        true
    }
}
fn io(e: impl std::fmt::Display) -> Error {
    Error::new(ErrorCode::Io, e.to_string())
}
struct FileLease {
    _file: std::fs::File,
}
impl FileLease {
    fn acquire(directory: &Path) -> Result<Self> {
        std::fs::create_dir_all(directory).map_err(io)?;
        let file = std::fs::File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(directory.join("writer.lock"))
            .map_err(io)?;
        file.try_lock().map_err(io)?;
        Ok(Self { _file: file })
    }
}
fn progress(stage: u8, generation: u32) -> BatchStageProgress {
    BatchStageProgress {
        stage,
        generation,
        phase: "pending".into(),
        attempt: None,
        partition: None,
        rows: 0,
        bytes: 0,
        error: None,
    }
}
struct StageObserver<'a> {
    inner: &'a mut dyn ExecutionObserver,
    progress: &'a mut BatchStageProgress,
    source: bool,
    store: Option<&'a BatchStore>,
    http: &'a crate::client::Http,
    job: &'a str,
    stage: v5::Stage,
}
impl ExecutionObserver for StageObserver<'_> {
    fn checkpoint_maintenance(&mut self, handle: std::sync::Arc<dyn CheckpointMaintenance>) {
        if !self.source {
            self.inner.checkpoint_maintenance(handle);
        }
    }

    fn hash_shuffle_progress(&mut self, p: &HashShuffleProgress) {
        self.inner.hash_shuffle_progress(p);
    }
    fn snapshot_progress(&mut self, a: &SnapshotAttempt) -> Result<()> {
        self.inner.snapshot_progress(a)
    }
    fn checkpoint_reported(&mut self, p: &CheckpointInfo) -> Result<()> {
        self.inner.checkpoint_reported(p)
    }

    fn deployment_requested(&mut self, intent: &DeploymentIntent) -> Result<()> {
        if let Some(store) = self.store {
            let capability = self
                .http
                .get::<serde_json::Value>(format!("{}/rpc/v6/info", intent.endpoint))?;
            if capability["version"] != 6 || capability["batch_retirement"] != true {
                return Err(Error::unsupported(
                    "batch replacement Worker lacks v6 retirement fencing",
                ));
            }
            store.intent(self.job, intent, &self.stage)?;
        }
        self.inner.deployment_requested(intent)
    }

    fn task_deployed(&mut self, p: &TaskPlacement) {
        self.progress.attempt = Some(p.attempt_id.clone());
        self.inner.batch_stage(self.progress);
        self.inner.task_deployed(p);
    }
    fn deployment(&mut self, p: &TaskPlacement) {
        self.progress.attempt = Some(p.attempt_id.clone());
        self.progress.phase = "running".into();
        self.inner.task_deployed(p);
        self.inner.started();
        self.inner.batch_stage(self.progress);
    }
    fn changes(&mut self, c: &[Change]) {
        if !self.source {
            self.inner.changes(c);
        }
    }
    fn metrics(&mut self, m: &Metrics) {
        if !self.source {
            self.progress.rows = m.input_rows;
            self.inner.batch_stage(self.progress);
            self.inner.metrics(m);
        }
    }
    fn sort_progress(&mut self, p: &SortProgress) {
        self.inner.sort_progress(p);
    }
    fn shuffle_progress(&mut self, p: &ShuffleProgress) {
        self.progress.rows = p.rows;
        self.progress.bytes = p.bytes;
        self.inner.shuffle_progress(p);
        self.inner.batch_stage(self.progress);
    }
    fn restored(&mut self, r: &[Vec<Value>], m: &Metrics) {
        self.inner.restored(r, m);
    }
    fn checkpoint(&mut self, p: &CheckpointInfo) {
        self.inner.checkpoint(p);
    }
    fn checkpoint_cleanup(&mut self, p: &CheckpointCleanup) {
        self.inner.checkpoint_cleanup(p);
    }
    fn snapshot_attempt(&mut self, p: &SnapshotAttempt) {
        self.inner.snapshot_attempt(p);
    }
    fn checkpoint_decided(&mut self, p: &CheckpointInfo) -> Result<()> {
        self.inner.checkpoint_decided(p)
    }
    fn checkpoint_committed(&mut self, p: &CheckpointInfo) -> Result<()> {
        self.inner.checkpoint_committed(p)
    }
    fn checkpoint_external_ready(&mut self, p: &CheckpointInfo) -> Result<()> {
        self.inner.checkpoint_external_ready(p)
    }
}
struct NeverCancelled;
impl ExecutionControl for NeverCancelled {
    fn cancelled(&self) -> bool {
        false
    }
}
impl ExecutionRuntime for BatchRuntime {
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
        plan: &PhysicalPlan,
        config: &SessionConfig,
    ) -> Result<ExecutionExplanation> {
        self.validate_execution(plan, config)?;
        if matches!(plan.source, SourcePlan::Relational(_)) {
            let layout = self.relation_layout(plan, config, false);
            let graph = RelBatchPlan::build_layout(plan, config.parallelism, layout)?;
            return ExecutionExplanation::batch(
                &graph.dag,
                |id| graph.label(id).into(),
                match layout {
                    RelBatchLayout::Hash => "relational_hash",
                    RelBatchLayout::Broadcast => "relational_broadcast",
                    RelBatchLayout::HashDistinct => "relational_hash_distinct",
                    RelBatchLayout::BroadcastDistinct => "relational_broadcast_distinct",
                },
                config.parallelism as u16,
                config,
            );
        }
        let (hash, parallelism) = self.admission_policy(plan, config)?;
        if let Some(hash) = &hash
            && parallelism > 1
        {
            let dag = BatchDag::partitioned(plan, hash)?;
            let mut e = ExecutionExplanation::batch(
                &dag,
                |id| {
                    if id == 0 {
                        "Source / Hash Exchange".into()
                    } else if id == hash.partitions + 1 {
                        "Finalize".into()
                    } else {
                        "Partition Compute".into()
                    }
                },
                "batch_partitioned",
                parallelism,
                config,
            )?;
            e.nodes[0].detail = format!(
                "{} partitions; Source keys {:?}",
                hash.partitions, hash.keys
            );
            return Ok(e);
        }
        let source = plan.source.schema();
        let mut e = ExecutionExplanation::new("batch_blocking", 1, config);
        e.nodes = vec![
            ExecutionPlanNode {
                id: "rel-0".into(),
                label: "Source / Blocking Shuffle".into(),
                detail: hash
                    .as_ref()
                    .map(|h| {
                        format!(
                            "{} partitions; keys {:?}; one consumer reads all members",
                            h.partitions, h.keys
                        )
                    })
                    .unwrap_or_else(|| "Forward materialization".into()),
                partition: None,
                inputs: vec![],
                output: source.clone(),
                operator_ids: ExecutionGraph::source_operator_ids(plan),
            },
            ExecutionPlanNode {
                id: "rel-1".into(),
                label: "Compute / Finalize".into(),
                detail: plan
                    .nodes
                    .iter()
                    .map(|n| n.label.clone())
                    .collect::<Vec<_>>()
                    .join(" → "),
                partition: None,
                inputs: vec![source.clone()],
                output: plan.output_schema.clone(),
                operator_ids: plan
                    .nodes
                    .iter()
                    .filter(|n| !ExecutionGraph::source_operator_ids(plan).contains(&n.id))
                    .map(|n| n.id)
                    .collect(),
            },
        ];
        e.edges.push(ExecutionPlanEdge {
            id: "blocking-0".into(),
            producer: "rel-0".into(),
            consumer: "rel-1".into(),
            input_port: 0,
            distribution: if hash.is_some() {
                "hash_all"
            } else {
                "forward"
            }
            .into(),
            partition: None,
            blocking: true,
            schema: source,
        });
        e.validate()?;
        Ok(e)
    }

    fn batch_fanout(&self, x: &ExecutionContext) -> Option<BatchFanoutView> {
        let store = self.store.as_ref()?;
        let g = store.get(&x.job_id)?;
        let hash = store.hash(&x.job_id)?;
        let plan: PhysicalPlan = g.plan.decode().ok()?;
        let mut f = store.fanout(&x.job_id)?;
        if f.mode.is_empty() {
            f.mode = PartitionComputePlan::build(&plan, &hash)
                .ok()?
                .mode
                .as_str()
                .into();
        }
        Some(f.view(BatchDag::partitioned(&plan, &hash).ok()?))
    }
    fn durable_jobs(&self) -> bool {
        self.store.is_some()
    }
    fn relational_batch(&self, x: &ExecutionContext) -> Option<RelBatchView> {
        self.rel_store
            .as_ref()
            .and_then(|s| s.get(&x.job_id))
            .and_then(|r| crate::rel_runtime::view(&r).ok())
    }
    fn batch_recovery(&self, x: &ExecutionContext) -> Option<BatchRecoveryStatus> {
        if let Some(r) = self.rel_store.as_ref().and_then(|s| s.get(&x.job_id)) {
            return Some(BatchRecoveryStatus {
                location: Path::new(&r.root)
                    .join(&r.job)
                    .join("batch-graph.json")
                    .to_string_lossy()
                    .into(),
                revision: r.revision,
                phase: r.phase,
                generation: 0,
                retries: r.retries,
                retry_limit: r.retry_limit,
                coordinator_recoveries: r.recoveries,
                cancellation_requested: r.cancelled,
            });
        }
        self.store
            .as_ref()
            .and_then(|s| s.get(&x.job_id))
            .map(|g| BatchRecoveryStatus {
                location: Path::new(&g.root)
                    .join(&g.job)
                    .join("batch-graph.json")
                    .to_string_lossy()
                    .into_owned(),
                revision: g.revision,
                phase: if let Some(outcome) = g.outcome {
                    match outcome {
                        Ok(_) => "succeeded",
                        Err(e) if e.code == "Cancelled" => "cancelled",
                        _ => "failed",
                    }
                    .into()
                } else {
                    g.phase
                },
                generation: g.generation,
                retries: g.retries,
                retry_limit: g.retry_limit,
                coordinator_recoveries: g.recoveries,
                cancellation_requested: g.cancelled,
            })
    }

    fn admit_execution(
        &self,
        p: &PhysicalPlan,
        c: &SessionConfig,
        x: &ExecutionContext,
        created: u64,
        _policy: RestartPolicy,
    ) -> Result<()> {
        if matches!(p.source, SourcePlan::Relational(_)) {
            let layout = self.relation_layout(p, c, x.restore_from.is_some());
            self.validate_relation(p, c, layout)?;
            return self.admit_relation(p, c, x, created, layout);
        }
        if let Some(store) = &self.store {
            if x.restore_from.is_some() {
                return store.admit(p, c, x, created, &self.pool.coordinator_id, self.retries);
            }
            let (hash, parallelism) = self.admission_policy(p, c)?;
            if let Some(hash) = hash {
                store.admit_parallel(
                    p,
                    c,
                    x,
                    created,
                    (
                        &self.pool.coordinator_id,
                        self.retries,
                        Some(hash),
                        parallelism,
                    ),
                )?;
            } else {
                store.admit(p, c, x, created, &self.pool.coordinator_id, self.retries)?;
            }
        }
        Ok(())
    }
    fn recover_executions(&self) -> Result<Vec<RecoveredExecution>> {
        self.store
            .as_ref()
            .map_or(Ok(vec![]), |store| {
                store
                    .list()
                    .into_iter()
                    .map(|g| {
                        let checkpoints = if g.outcome.as_ref().is_some_and(|r| r.is_ok()) {
                            let location = checkpoint::restart_checkpoint(&g.context())?;
                            vec![checkpoint::describe(
                                &checkpoint::read(&location)?,
                                &location,
                            )?]
                        } else {
                            vec![]
                        };
                        Ok(RecoveredExecution {
                            checkpoints,
                            restart_policy: RestartPolicy::default(),
                            restarts: vec![],
                            placements: vec![],
                            plan: g.plan.clone().decode()?,
                            config: g.config()?,
                            context: g.context(),
                            created_at: g.created_at,
                            finished_at: g.finished_at,
                            outcome: g.outcome.map(|r| r.map(Into::into).map_err(Into::into)),
                        })
                    })
                    .collect()
            })
            .and_then(|mut jobs| {
                if let Some(store) = &self.rel_store {
                    for r in store.list() {
                        let context = r.context();
                        let checkpoints = if r.outcome.as_ref().is_some_and(|r| r.is_ok()) {
                            let location = if let Some(location) = &r.restore_from {
                                location.clone()
                            } else {
                                checkpoint::restart_checkpoint(&context)?
                            };
                            vec![checkpoint::describe(
                                &checkpoint::read(&location)?,
                                &location,
                            )?]
                        } else {
                            vec![]
                        };
                        jobs.push(RecoveredExecution {
                            plan: r.plan()?,
                            config: r.config()?,
                            context,
                            created_at: r.created_at,
                            finished_at: r.finished_at,
                            outcome: r.outcome.map(|o| o.map(Into::into).map_err(Into::into)),
                            checkpoints,
                            restart_policy: RestartPolicy::default(),
                            restarts: vec![],
                            placements: vec![],
                        });
                    }
                }
                Ok(jobs)
            })
    }
    fn cancel_execution(&self, x: &ExecutionContext) -> Result<()> {
        if let Some(store) = &self.rel_store
            && store.get(&x.job_id).is_some()
        {
            return store.update(&x.job_id, |r| {
                r.cancelled = true;
                Ok(())
            });
        }
        if let Some(store) = &self.store {
            store.update(&x.job_id, |g| {
                if g.outcome.is_none() {
                    g.cancelled = true;
                }
                Ok(())
            })?;
        }
        Ok(())
    }
    fn finish_execution(
        &self,
        x: &ExecutionContext,
        outcome: &Result<ExecutionResult>,
    ) -> Result<()> {
        if let Some(store) = &self.rel_store
            && store.get(&x.job_id).is_some()
        {
            return store.update(&x.job_id, |r| {
                r.outcome = Some(outcome.as_ref().map(Into::into).map_err(Into::into));
                r.finished_at = Some(checkpoint::now());
                r.phase = match outcome {
                    Ok(_) => "succeeded",
                    Err(e) if e.code == ErrorCode::Cancelled => "cancelled",
                    Err(_) => "failed",
                }
                .into();
                Ok(())
            });
        }
        if let Some(store) = &self.store {
            store.update(&x.job_id, |g| {
                g.outcome = Some(outcome.as_ref().map(Into::into).map_err(Into::into));
                g.finished_at = Some(
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_millis() as u64,
                );
                Ok(())
            })?;
        }
        Ok(())
    }

    fn supports_snapshots(&self) -> bool {
        false
    }
    fn supports_restore(&self) -> bool {
        true
    }
    fn checkpoint_scope(&self) -> &'static str {
        "batch_final_commit"
    }
    fn correlates_snapshots(&self) -> bool {
        true
    }
    fn execution_layout(&self) -> &'static str {
        "batch_stages"
    }
    fn reports_deployment(&self) -> bool {
        true
    }
    fn workers(&self) -> Vec<WorkerView> {
        self.pool.workers()
    }
    fn validate_execution(&self, plan: &PhysicalPlan, config: &SessionConfig) -> Result<()> {
        if matches!(plan.source, SourcePlan::Relational(_)) {
            return self.validate_relation(plan, config, self.relation_layout(plan, config, false));
        }

        self.pool.require_computed(plan, 1)?;
        let (hash, parallelism) = self.admission_policy(plan, config)?;
        if config.parallelism > 1 {
            self.pool.require_sql_batch(plan)?;
        }
        if let Some(hash) = hash {
            self.pool.require_hash(plan)?;
            if config.memory_limit_bytes < 1024 * 1024 {
                return Err(Error::new(
                    ErrorCode::ResourceExhausted,
                    "hash shuffle requires at least 1 MiB task budget",
                ));
            }
            if parallelism > 1 {
                BatchDag::partitioned(plan, &hash)?;
                if self.pool.partition_capacity(plan, config) == 0 {
                    return Err(Error::unsupported(
                        "no v9 Worker can fit this partition task",
                    ));
                }
            }
        }
        BatchSchedule::new(plan, self.retries).map(|_| ())
    }
    fn recovery_descriptor(&self, location: &str) -> Result<RecoveryDescriptor> {
        let s = checkpoint::read(location)?;
        if !s.terminal {
            return Err(Error::unsupported(
                "batch stage layout restores Final decisions only",
            ));
        }
        let descriptor = checkpoint::descriptor(location)?;
        if matches!(descriptor.plan.source, SourcePlan::Relational(_)) {
            self.validate_relation(
                &descriptor.plan,
                &descriptor.config,
                self.relation_layout(&descriptor.plan, &descriptor.config, true),
            )?;
            return Ok(descriptor);
        }
        BatchSchedule::new(&descriptor.plan, self.retries)?;
        self.pool.require_computed(&descriptor.plan, 1)?;
        if descriptor.config.parallelism > 1 {
            self.pool.require_sql_batch(&descriptor.plan)?;
        }
        Ok(descriptor)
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

//! Local task driver and composition of source, compute, state, and sink adapters.
mod aggregate;
mod aggregate_expr;
pub mod batch_compute;
mod broadcast;
pub mod change_batch;
pub mod change_graph;
mod change_ledger;
pub mod change_record;
pub mod change_stages;
pub mod change_stages_checkpoint;
pub mod change_stages_commit;
pub mod change_stages_output;
mod change_tally;
pub mod change_task;
pub mod change_task_checkpoint;
mod change_task_input;
mod change_task_sources;
pub mod change_task_wire;
pub mod checkpoint;
pub mod columnar;
mod computed;
mod decimal;
pub mod disposal;
mod file_cleanup;
mod file_staging;
pub mod genesis;
mod input;
pub mod ipc;
mod join;
mod kafka;
mod kafka_sink;
pub mod keyed_cut;
pub mod keyed_disposal;
pub mod keyed_merge;
pub mod keyed_owner;
pub mod keyed_plan;
pub mod keyed_router;
pub mod keyed_sql_checkpoint;
pub mod keyed_sql_commit;
pub mod keyed_stage;
pub mod keyed_stages;
mod maintenance_log;
pub mod materialize;
pub mod partitioned_shuffle;
pub mod plan_wire;
pub mod rel_stage;
mod relational;
pub mod relational_state;
mod retention;
pub mod retract_aggregate;
mod retract_aggregate_math;
pub mod retract_join;
pub mod scalar;
pub mod shuffle;
mod shuffle_io;
pub mod sink;
mod sort;
pub mod source;
mod sql_change_task;
mod state;
mod state_memory;
mod state_row;
mod storage;
mod stream_input;
pub mod stream_join;
mod stream_join_input;
pub mod stream_map;
pub mod stream_state;
pub mod task_input;
pub mod wire;
use aggregate::*;
use columnar::*;
use lume_application::*;
use lume_core::*;
use scalar::{cast, eval};
use std::{
    collections::BTreeSet,
    time::{Duration, Instant},
};

mod execution_options;
pub use execution_options::ExecutionOptions;
#[derive(Default)]
struct TaskExecution<'a> {
    materialized_output: Option<&'a mut dyn batch_compute::BatchOutput>,
    checkpoint_plan: Option<&'a PhysicalPlan>,
    input: Option<Box<dyn task_input::TaskInput>>,
    options: ExecutionOptions,
}
#[derive(Default)]
pub struct LocalRuntime;
/// Startup maintenance for disposable batch runs left by process death. Active
/// lineages are skipped using their OS writer lock; never touch a custom root.
pub fn cleanup_sort_orphans(root: &std::path::Path) -> CheckpointCleanup {
    let mut report = CheckpointCleanup::default();
    let result = (|| -> Result<()> {
        let entries = match std::fs::read_dir(root) {
            Ok(e) => e,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(arrow_error(e)),
        };
        for entry in entries {
            let entry = entry.map_err(arrow_error)?;
            if !entry.file_type().map_err(arrow_error)?.is_dir() {
                continue;
            }
            let path = entry.path();
            let lock = match std::fs::File::options()
                .read(true)
                .write(true)
                .open(path.join("writer.lock"))
            {
                Ok(f) => f,
                Err(_) => continue,
            };
            if lock.try_lock().is_err() {
                continue;
            }
            let cleaned = sort::clear_orphans(&path.join("working-sort"));
            report.unlinked_bytes += cleaned.unlinked_bytes;
            report.unlinked_files += cleaned.unlinked_files;
            if cleaned.error.is_some() {
                report.error = cleaned.error;
            }
        }
        Ok(())
    })();
    if let Err(error) = result {
        report.error = Some(error);
    }
    report
}
impl ExecutionRuntime for LocalRuntime {
    fn checkpoint_lineage(&self, location: &str, allowed_roots: &[String]) -> Result<String> {
        if change_task_checkpoint::is_sql(location) {
            return Err(Error::unsupported(
                "SQL change-task savepoint disposal is pending; retain its decision history",
            ));
        }
        if keyed_disposal::is_keyed(location) {
            return keyed_disposal::lineage(location, allowed_roots);
        }
        disposal::lineage(location, allowed_roots)
    }
    fn dispose_savepoint(&self, location: &str, key: &str) -> Result<SavepointDisposal> {
        if change_task_checkpoint::is_sql(location) {
            return Err(Error::unsupported(
                "SQL change-task savepoint disposal is pending; retain its decision history",
            ));
        }
        if keyed_disposal::is_keyed(location) {
            return keyed_disposal::dispose(location, key);
        }
        disposal::dispose(location, key)
    }
    fn disposed_savepoints(&self, context: &ExecutionContext) -> Result<Vec<String>> {
        let mut all = disposal::disposed(context)?;
        all.extend(keyed_disposal::disposed(context)?);
        Ok(all)
    }

    fn validate_execution(&self, p: &PhysicalPlan, c: &SessionConfig) -> Result<()> {
        if p.is_streaming_changes() {
            sql_change_task::validate(p, c)?;
            return Ok(());
        }
        if c.parallelism != 1 {
            return Err(Error::unsupported(
                "local layout supports parallelism 1; use the batch stage Coordinator for parallel SQL",
            ));
        }
        if let SourcePlan::Relational(input) = &p.source {
            input.validate()?;
            if p.is_streaming_relational() {
                plan_wire::Plan::encode(p)?;
                let sources = stream_state::sources(input)?;
                if c.memory_limit_bytes
                    / (if p.is_streaming_join() { 3 } else { 1 })
                    / sources.len()
                    < 65536
                {
                    return Err(Error::new(
                        ErrorCode::ResourceExhausted,
                        "insufficient streaming reader budgets",
                    ));
                }
                for (_, source) in sources {
                    if let SourcePlan::Table(t) = source {
                        lume_application::validate_table(t)?;
                    }
                }
            } else if p.mode != ExecutionMode::Batch || p.boundedness != Boundedness::Bounded {
                return Err(Error::unsupported(
                    "relational inputs require bounded batch execution",
                ));
            }
            if c.memory_limit_bytes < 2 * 1024 * 1024 {
                return Err(Error::new(
                    ErrorCode::ResourceExhausted,
                    "relational execution requires at least 2 MiB",
                ));
            }
        }
        Ok(())
    }

    fn supports_automatic_restart(&self) -> bool {
        true
    }
    fn restart_checkpoint(
        &self,
        context: &ExecutionContext,
        control: &dyn ExecutionControl,
    ) -> Result<String> {
        if control.cancelled() {
            return Err(Error::new(ErrorCode::Cancelled, "restart cancelled"));
        }
        if sql_change_task::owns_context(context)? {
            sql_change_task::restart(context, control)
        } else {
            checkpoint::restart_checkpoint(context)
        }
    }
    fn correlates_snapshots(&self) -> bool {
        true
    }
    fn workers(&self) -> Vec<WorkerView> {
        vec![WorkerView {
            id: "local-worker".into(),
            endpoint: None,
            instance_id: None,
            process_id: Some(std::process::id()),
            state: "running".into(),
            slots: None,
            active_tasks: None,
            memory_bytes: None,
            reserved_bytes: None,
            observed_at: None,
        }]
    }
    fn execute(
        &self,
        plan: &PhysicalPlan,
        config: &SessionConfig,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        self.validate_execution(plan, config)?;
        self.run(
            plan,
            config,
            &ExecutionContext::default(),
            control,
            observer,
            TaskExecution::default(),
        )
    }
    fn execute_with_context(
        &self,
        plan: &PhysicalPlan,
        config: &SessionConfig,
        context: &ExecutionContext,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        if config.parallelism != 1
            && !context
                .restore_from
                .as_ref()
                .map(|p| checkpoint::read(p).map(|s| s.terminal))
                .transpose()?
                .unwrap_or(false)
        {
            self.validate_execution(plan, config)?;
        }
        self.run(
            plan,
            config,
            context,
            control,
            observer,
            TaskExecution::default(),
        )
    }
    fn recovery_descriptor(&self, location: &str) -> Result<RecoveryDescriptor> {
        if change_task_checkpoint::is_sql(location) {
            sql_change_task::descriptor(location)
        } else {
            checkpoint::descriptor(location)
        }
    }
}
impl batch_compute::Kernel for LocalRuntime {
    fn restore(
        &self,
        p: &PhysicalPlan,
        c: &SessionConfig,
        x: &ExecutionContext,
        k: &dyn ExecutionControl,
        o: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        self.execute_with_context(p, c, x, k, o)
    }
    fn run<'a>(
        &self,
        plan: &'a PhysicalPlan,
        config: &'a SessionConfig,
        context: &ExecutionContext,
        control: &'a dyn ExecutionControl,
        observer: &'a mut dyn ExecutionObserver,
        execution: batch_compute::MaterializedExecution<'a>,
    ) -> Result<ExecutionResult> {
        self.execute_materialized(plan, config, context, control, observer, execution)
    }
}
impl LocalRuntime {
    /// Worker admission for the SQL-bound native changing-relation task profile.
    /// This validates immutable recovery metadata without publishing any state.
    pub fn validate_change_task_submission(
        &self,
        plan: &PhysicalPlan,
        config: &SessionConfig,
        context: &ExecutionContext,
    ) -> Result<()> {
        sql_change_task::validate_submission(plan, config, context)
    }
    pub fn validate_change_task_deployment(
        &self,
        plan: &PhysicalPlan,
        config: &SessionConfig,
        context: &ExecutionContext,
        options: &ExecutionOptions,
    ) -> Result<()> {
        sql_change_task::validate_options(context, options)?;
        sql_change_task::validate_submission(plan, config, context)
    }
    /// Execute a preplanned compute stage with an ordered external Arrow input.
    /// Nonterminal snapshots require a distributed Barrier protocol and are
    /// rejected here. Final publication still records the terminal source cut.
    pub fn execute_input(
        &self,
        plan: &PhysicalPlan,
        config: &SessionConfig,
        context: &ExecutionContext,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
        input: Box<dyn task_input::TaskInput>,
    ) -> Result<ExecutionResult> {
        if !input.coordinates_checkpoints()
            && ((plan.mode == ExecutionMode::Streaming && config.checkpoint_interval_ms.is_some())
                || context.restore_from.is_some())
        {
            return Err(Error::unsupported(
                "external input requires distributed checkpoint coordination before nonterminal recovery",
            ));
        }
        self.run(
            plan,
            config,
            context,
            control,
            observer,
            TaskExecution {
                input: Some(input),
                ..Default::default()
            },
        )
    }
    pub fn execute_materialized<'a>(
        &self,
        plan: &'a PhysicalPlan,
        config: &'a SessionConfig,
        context: &ExecutionContext,
        control: &'a dyn ExecutionControl,
        observer: &'a mut dyn ExecutionObserver,
        execution: batch_compute::MaterializedExecution<'a>,
    ) -> Result<ExecutionResult> {
        if plan.mode != ExecutionMode::Batch
            || context.restore_from.is_some()
            || (execution.output.is_some()
                && (context.checkpoint_root.is_some() || plan.sink.is_some()))
        {
            return Err(Error::validation("invalid materialized execution boundary"));
        }
        self.run(
            plan,
            config,
            context,
            control,
            observer,
            TaskExecution {
                input: Some(execution.input),
                materialized_output: execution.output,
                checkpoint_plan: execution.checkpoint_plan,
                ..Default::default()
            },
        )
    }
    pub fn execute_options(
        &self,
        plan: &PhysicalPlan,
        config: &SessionConfig,
        context: &ExecutionContext,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
        options: ExecutionOptions,
    ) -> Result<ExecutionResult> {
        self.run(
            plan,
            config,
            context,
            control,
            observer,
            TaskExecution {
                input: None,
                options,
                ..Default::default()
            },
        )
    }
    #[allow(clippy::too_many_arguments)]
    pub fn execute_change_input(
        &self,
        plan: &PhysicalPlan,
        config: &SessionConfig,
        context: &ExecutionContext,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
        input: Box<dyn task_input::TaskInput>,
        options: ExecutionOptions,
    ) -> Result<ExecutionResult> {
        if !plan.is_streaming_changes() || !input.coordinates_checkpoints() {
            return Err(Error::validation(
                "coordinated change execution requires changing SQL and input barriers",
            ));
        }
        self.run(
            plan,
            config,
            context,
            control,
            observer,
            TaskExecution {
                input: Some(input),
                options,
                ..Default::default()
            },
        )
    }
    fn run<'a>(
        &self,
        plan: &'a PhysicalPlan,
        config: &'a SessionConfig,
        context: &ExecutionContext,
        control: &'a dyn ExecutionControl,
        observer: &'a mut dyn ExecutionObserver,
        execution: TaskExecution<'a>,
    ) -> Result<ExecutionResult> {
        let TaskExecution {
            materialized_output,
            checkpoint_plan,
            input: input_override,
            options,
        } = execution;
        check_cancel(control)?;
        if plan.is_streaming_changes() {
            if materialized_output.is_some() || checkpoint_plan.is_some() {
                return Err(Error::unsupported(
                    "SQL change tasks require their own input/control deployment profile",
                ));
            }
            return sql_change_task::execute(
                plan,
                config,
                context,
                &options,
                input_override,
                control,
                observer,
            );
        }
        if options.reconcile_only && context.restore_from.is_none() {
            return Err(Error::validation(
                "reconciliation needs a decided checkpoint",
            ));
        }
        let restored = context
            .restore_from
            .as_deref()
            .map(checkpoint::read)
            .transpose()?;
        if let Some(snapshot) = &restored {
            if plan.mode == ExecutionMode::Batch && !snapshot.terminal {
                return Err(Error::unsupported(
                    "batch execution restores Final decisions only; resubmit an unfinished batch",
                ));
            }
            let old_plan = snapshot.plan.clone().decode()?;
            if (old_plan != *plan && old_plan != checkpoint::durable_plan(plan)?)
                || serde_json::to_vec(&wire::v1::SessionConfig::from(config))
                    .map_err(arrow_error)?
                    != serde_json::to_vec(&snapshot.config).map_err(arrow_error)?
                || checkpoint::StateConfigWire::from(&config.state) != snapshot.state_backend
            {
                return Err(Error::validation(
                    "restored plan or configuration does not match checkpoint",
                ));
            }
        }
        let lineage = checkpoint::Lineage::acquire(
            context,
            restored.as_ref().zip(context.restore_from.as_deref()),
        )?
        .map(std::sync::Arc::new);
        if let Some(lineage) = &lineage {
            observer.checkpoint_maintenance(disposal::handle(lineage)?);
        }
        // A retired task may have waited for the writer lock. Check its lease
        // again before reconciling a commit or opening a transactional Sink.
        check_cancel(control)?;
        if lineage.is_none()
            && (config.checkpoint_interval_ms.is_some() || context.restore_from.is_some())
        {
            return Err(Error::unsupported(
                "checkpointing requires a durable execution context",
            ));
        }
        let mut checkpoint_id = restored.as_ref().map_or(0, |s| s.id);
        if let Some(lineage) = &lineage {
            observer.checkpoint_cleanup(&lineage.clear_orphan_working_state());
            observer.checkpoint_cleanup(&relational::clear_orphans(
                &lineage.directory.join("working-relations"),
            ));
            if config.state.local_directory.is_none() {
                observer.checkpoint_cleanup(&sort::clear_orphans(
                    &lineage.directory.join("working-sort"),
                ));
            }
        }
        let mut published_files = restored
            .as_ref()
            .map_or_else(Vec::new, |s| s.state.output_files.clone());
        if let Some(snapshot) = &restored {
            if let Some(prepared) = &snapshot.prepared_sink
                && let Some(path) = prepared.commit()?
                && !published_files.contains(&path)
            {
                published_files.push(path);
            }
            if snapshot.terminal || options.reconcile_only {
                // The old Completed event may never have reached the
                // Coordinator. Reconstruct the decision view after commit.
                if let Some(location) = context.restore_from.as_deref() {
                    observer.checkpoint(&checkpoint::describe(snapshot, location)?);
                }
                if let Some(lineage) = &lineage {
                    observer.checkpoint_cleanup(&lineage.clear_orphan_file_sink(&[]));
                    observer.checkpoint_cleanup(&lineage.collect(context.retention, snapshot.id));
                }
                let metrics = Metrics::from(snapshot.state.metrics.clone());
                let mut rows = checkpoint::rows_from_wire(snapshot.state.preview.clone());
                let mut truncated = snapshot.state.truncated;
                trim_sink_preview(plan, config, &mut rows, &mut truncated);
                observer.restored(&rows, &metrics);
                return Ok(ExecutionResult {
                    stopped: options.reconcile_only
                        && matches!(snapshot.kind, checkpoint::Kind::Stop),
                    schema: plan.output_schema.clone(),
                    rows,
                    metrics,
                    output_files: published_files,
                    preview_truncated: truncated,
                });
            }
        }
        let _source_lease = if (options.pin_source || options.initial_checkpoint)
            && restored.is_none()
            && input_override.is_none()
        {
            Some(genesis::reader_lease(context, control)?)
        } else {
            None
        };
        let mut source_config = config.clone();
        if plan.is_streaming_join() {
            source_config.memory_limit_bytes = config.memory_limit_bytes / 3;
        }
        let mut input: Box<dyn task_input::TaskInput> = if let Some(input) = input_override {
            input
        } else if plan.is_streaming_relational() {
            let SourcePlan::Relational(input) = &plan.source else {
                unreachable!()
            };
            Box::new(stream_input::StreamInput::open(
                input,
                &source_config,
                context,
                control,
                lineage.as_ref().map(|l| l.directory.as_path()),
                options.pin_source || options.initial_checkpoint,
                restored.as_ref().and_then(|s| s.stream_cut.as_ref()),
            )?)
        } else if let Some(snapshot) = &restored {
            Box::new(source::Input::restore_with_budget(
                &plan.source,
                &snapshot.state.source,
                config.memory_limit_bytes,
            )?)
        } else if let SourcePlan::Relational(input) = &plan.source {
            Box::new(relational::open(
                input,
                config,
                context,
                lineage.as_ref().map(|l| l.directory.as_path()),
                control,
                observer,
                self,
            )?)
        } else if options.pin_source || options.initial_checkpoint {
            Box::new(genesis::open(
                plan,
                config,
                context,
                control,
                config.memory_limit_bytes,
            )?)
        } else {
            Box::new(source::Input::open_with_budget(
                &plan.source,
                config.memory_limit_bytes,
            )?)
        };
        if plan.is_streaming_join() {
            input = Box::new(stream_join_input::JoinInput::open(
                input,
                plan,
                config,
                lineage.as_ref().map(|l| l.directory.as_path()),
                restored.as_ref().and_then(|s| s.join_state.as_ref()),
                control,
            )?);
        }
        input.initialize(restored.as_ref().map(|snapshot| &snapshot.state.source))?;
        if let Some(lineage) = &lineage
            && input.initialized()
        {
            let mut files = input
                .snapshot()?
                .files
                .into_iter()
                .map(|f| f.path)
                .collect::<Vec<_>>();
            if let Some(cut) = input.relational_cut() {
                for leaf in cut.inputs {
                    files.extend(leaf.state.files.into_iter().map(|f| f.path));
                }
            }
            if let Some(cut) = input.stream_cut() {
                for leaf in cut.inputs {
                    files.extend(leaf.state.files.into_iter().map(|f| f.path));
                }
            }
            observer.checkpoint_cleanup(&lineage.clear_orphan_file_sink(&files));
        }
        let sink = plan
            .sink
            .as_ref()
            .map(|table| {
                sink::Sink::open(
                    table,
                    lineage.as_ref().map(|lineage| lineage.directory.as_path()),
                )
            })
            .transpose()?
            .flatten();
        let mut output = Output {
            materialized_output,
            checkpoint_plan,
            plan,
            config,
            observer,
            sink,
            preview: vec![],
            truncated: false,
            metrics: Metrics::default(),
            sort_buffer: vec![],
            external_sort: if plan.mode == ExecutionMode::Batch
                && (plan.distinct || !plan.order_by.is_empty())
            {
                let root = config
                    .state
                    .local_directory
                    .as_deref()
                    .map(storage::local_path)
                    .transpose()?
                    .map(|p| p.join("working-sort"))
                    .or_else(|| lineage.as_ref().map(|l| l.directory.join("working-sort")))
                    .unwrap_or_else(|| std::env::temp_dir().join("lume-working-sort"));
                let constructor = if plan.distinct {
                    sort::ExternalSort::new_distinct
                } else {
                    sort::ExternalSort::new
                };
                Some(constructor(
                    plan.order_by.clone(),
                    &plan.output_schema,
                    config.memory_limit_bytes,
                    root,
                )?)
            } else {
                None
            },
            control,
            preview_bytes: 0,
            distinct: BTreeSet::new(),
            emitted: 0,
            output_files: published_files,
        };
        let mut aggregate_config = config.clone();
        if plan.is_streaming_join() {
            aggregate_config.memory_limit_bytes = config.memory_limit_bytes / 3;
            aggregate_config.state.cache_bytes = aggregate_config
                .state
                .cache_bytes
                .min(aggregate_config.memory_limit_bytes / 2);
        }
        let mut aggregates = Aggregator::open(
            plan,
            &aggregate_config,
            lineage.as_ref().map(|lineage| lineage.directory.as_path()),
        )?;
        if let Some(snapshot) = &restored {
            if let Some(state) = &snapshot.disk_state {
                aggregates.restore_disk(state, control)?;
            } else {
                aggregates.restore_inline(snapshot.state.groups.clone())?;
            }
        }
        let mut max_event = restored.as_ref().and_then(|s| s.state.max_event);
        let mut watermark = restored.as_ref().and_then(|s| s.state.watermark);
        if let Some(snapshot) = &restored {
            output.preview = checkpoint::rows_from_wire(snapshot.state.preview.clone());
            output.preview_bytes = output.preview.iter().map(|r| estimate_row(r)).sum();
            output.sort_buffer = checkpoint::rows_from_wire(snapshot.state.sort_buffer.clone());
            output.distinct = snapshot.state.distinct.clone();
            output.emitted = snapshot.state.emitted;
            output.truncated = snapshot.state.truncated;
            trim_sink_preview(plan, config, &mut output.preview, &mut output.truncated);
            output.preview_bytes = output.preview.iter().map(|r| estimate_row(r)).sum();
            output.metrics = snapshot.state.metrics.clone().into();
            let joined = input.additional_state_stats()?;
            if plan.is_streaming_join() {
                output.metrics.input_rows = input
                    .original_input_rows()
                    .unwrap_or(output.metrics.input_rows);
            }
            output.metrics.state_bytes = aggregates
                .approximate_bytes
                .saturating_add(joined.cache_bytes);
            let stats = aggregates.stats()?;
            output.metrics.state_logical_bytes =
                stats.logical_bytes.saturating_add(joined.logical_bytes);
            output.metrics.state_disk_bytes = stats.disk_bytes.saturating_add(joined.disk_bytes);
            output.observer.restored(&output.preview, &output.metrics);
        }
        if aggregates.approximate_bytes
            + output
                .preview
                .iter()
                .map(|r| estimate_row(r))
                .sum::<usize>()
            + output
                .sort_buffer
                .iter()
                .map(|r| estimate_row(r))
                .sum::<usize>()
            > config.memory_limit_bytes
        {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "restored state exceeds memory budget",
            ));
        }
        let mut last_checkpoint = Instant::now();
        if let Some(command) = options.stop_before_input.clone().or_else(|| {
            (options.initial_checkpoint && restored.is_none()).then_some(SnapshotCommand {
                kind: SnapshotKind::Checkpoint,
                correlation_id: None,
            })
        }) {
            if input.coordinates_checkpoints() || plan.mode != ExecutionMode::Streaming {
                return Err(Error::validation(
                    "pre-input cut requires a local streaming Source",
                ));
            }
            output.observer.snapshot_started(&command);
            let lineage = lineage
                .as_ref()
                .ok_or_else(|| Error::validation("pre-input cut needs durable storage"))?;
            checkpoint_id = checkpoint_id
                .checked_add(1)
                .ok_or_else(|| Error::validation("checkpoint ID exhausted"))?;
            output.save_checkpoint(
                lineage,
                context,
                checkpoint_id,
                command.kind,
                SnapshotCut {
                    input: input.as_ref(),
                    aggregates: &mut aggregates,
                    control,
                    max_event,
                    watermark,
                },
            )?;
            control.snapshot_completed(&command);
            if command.kind == SnapshotKind::Stop {
                return Ok(output.result(true));
            }
        }

        loop {
            check_cancel(control)?;
            let polled = input.poll()?;
            let batch = match polled {
                source::InputPoll::End => break,
                source::InputPoll::Batch(batch) => Some(batch),
                source::InputPoll::Idle => None,
            };
            let batch_rows_count = batch.as_ref().map_or(0, |batch| batch.num_rows());
            if let Some(batch) = batch {
                output.metrics.input_rows += batch.num_rows() as u64;
                output.metrics.batches += 1;
                if batch.get_array_memory_size() > config.memory_limit_bytes {
                    return Err(Error::new(
                        ErrorCode::ResourceExhausted,
                        "source batch exceeds memory budget",
                    ));
                }
                let source_rows = batch_rows(&batch)?;
                for source_row in source_rows {
                    check_cancel(control)?;
                    if let Some(window) = &plan.window
                        && let Some(Value::Timestamp(t)) = source_row.get(window.time_index)
                    {
                        max_event = Some(max_event.map_or(*t, |m| m.max(*t)));
                    }
                    for row in assign_windows(&source_row, plan.window.as_ref(), plan.mode)? {
                        let row = row?;
                        if let Some(filter) = &plan.filter
                            && eval(filter, &row)? != Value::Boolean(true)
                        {
                            continue;
                        }
                        if plan.mode == ExecutionMode::Streaming
                            && plan.window.is_some()
                            && (plan.aggregate
                                || !plan
                                    .window
                                    .as_ref()
                                    .is_some_and(|w| matches!(w.kind, WindowKind::Cumulate { .. })))
                            && let Some(Value::Timestamp(end)) = row.get(row.len() - 2)
                            && watermark.is_some_and(|w| end.saturating_sub(1) <= w)
                        {
                            output.metrics.late_rows += 1;
                            continue;
                        }
                        if plan.aggregate {
                            let key = aggregates.add(plan, &row)?;
                            if aggregates.approximate_bytes > aggregate_config.memory_limit_bytes {
                                return Err(Error::new(
                                    ErrorCode::ResourceExhausted,
                                    "aggregate state exceeds memory budget; external aggregation is not implemented yet",
                                ));
                            }
                            if plan.mode == ExecutionMode::Streaming && plan.window.is_none() {
                                let current = aggregates.output(&key, plan)?;
                                let previous = aggregates.previous(&key)?;
                                if previous != current {
                                    let mut changes = vec![];
                                    if let Some(row) = previous {
                                        changes.push(Change {
                                            op: RowOp::UpdateBefore,
                                            row,
                                        });
                                    }
                                    if let Some(row) = current.clone() {
                                        changes.push(Change {
                                            op: if changes.is_empty() {
                                                RowOp::Insert
                                            } else {
                                                RowOp::UpdateAfter
                                            },
                                            row,
                                        });
                                    }
                                    output.emit(changes)?;
                                    aggregates.set_previous(&key, current)?;
                                }
                            }
                        } else {
                            let projected = plan
                                .projection
                                .iter()
                                .map(|p| eval(&p.expr, &row))
                                .collect::<Result<Vec<_>>>()?;
                            output.emit(vec![Change {
                                op: RowOp::Insert,
                                row: projected,
                            }])?;
                        }
                    }
                }
            }
            let delay = match &plan.source {
                SourcePlan::Table(t) => t.watermark.as_ref().map_or(0, |w| w.delay_ms),
                _ => 0,
            };
            let has_source_watermark = matches!(&plan.source,SourcePlan::Table(t)if t.watermark.is_some())
                || plan.is_streaming_relational() && plan.window.is_some();
            if plan.mode == ExecutionMode::Streaming
                && input.watermark_ready()
                && has_source_watermark
                && let Some(next) = if input.is_partitioned() {
                    input.partition_watermark(delay)
                } else {
                    max_event.map(|time| time.saturating_sub(delay))
                }
            {
                watermark = Some(watermark.map_or(next, |w| w.max(next)));
                if plan.aggregate && plan.window.is_some() {
                    close_windows(
                        &mut aggregates,
                        plan,
                        watermark.unwrap(),
                        &mut output,
                        control,
                    )?;
                }
            }
            output.metrics.watermark = watermark;
            aggregates.finish_batch()?;
            if aggregates.approximate_bytes > aggregate_config.memory_limit_bytes {
                return Err(Error::new(
                    ErrorCode::ResourceExhausted,
                    "aggregate state exceeds memory budget",
                ));
            }
            let joined = input.additional_state_stats()?;
            if plan.is_streaming_join() {
                output.metrics.input_rows = input
                    .original_input_rows()
                    .unwrap_or(output.metrics.input_rows);
            }
            output.metrics.state_bytes = aggregates
                .approximate_bytes
                .saturating_add(joined.cache_bytes);
            let stats = aggregates.stats()?;
            output.metrics.state_logical_bytes =
                stats.logical_bytes.saturating_add(joined.logical_bytes);
            output.metrics.state_disk_bytes = stats.disk_bytes.saturating_add(joined.disk_bytes);
            for progress in input.join_progress(false) {
                output.observer.join_progress(&progress);
            }
            output.observer.metrics(&output.metrics);
            if let Some(sort) = &output.external_sort {
                output.observer.sort_progress(&sort.progress);
            }
            let requested = if !input.checkpoint_ready() {
                None
            } else if input.coordinates_checkpoints() {
                input.snapshot_command()
            } else {
                control.snapshot_command()
            };
            let periodic = input.checkpoint_ready()
                && !input.coordinates_checkpoints()
                && plan.mode == ExecutionMode::Streaming
                && config.checkpoint_interval_ms.is_some_and(|interval| {
                    last_checkpoint.elapsed() >= Duration::from_millis(interval)
                });
            if requested.is_some() || periodic {
                let command = requested.unwrap_or(SnapshotCommand {
                    kind: SnapshotKind::Checkpoint,
                    correlation_id: None,
                });
                let kind = command.kind;
                output.observer.snapshot_started(&command);
                let Some(lineage) = &lineage else {
                    return Err(Error::unsupported("no checkpoint storage configured"));
                };
                let next_id = checkpoint_id
                    .checked_add(1)
                    .ok_or_else(|| Error::validation("checkpoint ID exhausted"))?;
                if input
                    .checkpoint_epoch()
                    .is_some_and(|epoch| epoch != next_id)
                {
                    return Err(Error::validation(
                        "input Barrier epoch differs from the next durable checkpoint ID",
                    ));
                }
                checkpoint_id = next_id;
                output.save_checkpoint(
                    lineage,
                    context,
                    checkpoint_id,
                    kind,
                    SnapshotCut {
                        input: input.as_ref(),
                        aggregates: &mut aggregates,
                        control,
                        max_event,
                        watermark,
                    },
                )?;
                input.snapshot_completed(&command)?;
                last_checkpoint = Instant::now();
                if kind == SnapshotKind::Stop {
                    return Ok(output.result(true));
                }
            }
            if !plan.aggregate
                && input.initialized()
                && plan.limit.is_some_and(|n| output.emitted >= n)
                && plan.order_by.is_empty()
            {
                break;
            }
            let until = Instant::now() + input.delay(batch_rows_count);
            while Instant::now() < until {
                check_cancel(control)?;
                std::thread::sleep(
                    until
                        .saturating_duration_since(Instant::now())
                        .min(Duration::from_millis(20)),
                );
            }
        }
        check_cancel(control)?;
        if plan.aggregate {
            // Streaming Join emits a global aggregate only after a qualifying
            // input row. EOF itself is not a row in the dynamic relation.
            if !plan.is_streaming_join() {
                aggregates.empty_global(plan)?;
            }
            if plan.mode == ExecutionMode::Batch || plan.window.is_some() {
                let mut after = None;
                loop {
                    check_cancel(control)?;
                    let page = aggregates.group_page(after.as_deref())?;
                    for key in page.keys {
                        if let Some(row) = aggregates.output(&key, plan)? {
                            output.emit(vec![Change {
                                op: RowOp::Insert,
                                row,
                            }])?;
                        }
                        aggregates.remove(&key, control)?;
                    }
                    aggregates.finish_batch()?;
                    after = page.continuation;
                    if after.is_none() {
                        break;
                    }
                }
            } else if plan.group_by.is_empty()
                && aggregates.contains_group("")?
                && aggregates.previous("")?.is_none()
                && let Some(row) = aggregates.output("", plan)?
            {
                output.emit(vec![Change {
                    op: RowOp::Insert,
                    row,
                }])?;
            }
        }
        let joined = input.additional_state_stats()?;
        output.metrics.state_bytes = aggregates
            .approximate_bytes
            .saturating_add(joined.cache_bytes);
        let stats = aggregates.stats()?;
        output.metrics.state_logical_bytes =
            stats.logical_bytes.saturating_add(joined.logical_bytes);
        output.metrics.state_disk_bytes = stats.disk_bytes.saturating_add(joined.disk_bytes);
        for progress in input.join_progress(true) {
            output.observer.join_progress(&progress);
        }
        output.flush_sort(control)?;
        if let Some(rows) = input.original_input_rows() {
            output.metrics.input_rows = rows;
        }
        check_cancel(control)?;
        if let Some(lineage) = &lineage {
            output.observer.snapshot_started(&SnapshotCommand {
                kind: SnapshotKind::Final,
                correlation_id: None,
            });
            checkpoint_id = checkpoint_id
                .checked_add(1)
                .ok_or_else(|| Error::validation("checkpoint ID exhausted"))?;
            output.save_checkpoint(
                lineage,
                context,
                checkpoint_id,
                SnapshotKind::Final,
                SnapshotCut {
                    input: input.as_ref(),
                    aggregates: &mut aggregates,
                    control,
                    max_event,
                    watermark,
                },
            )?;
        } else if let Some(sink) = output.sink.take()
            && let Some(path) = sink.commit_direct()?
        {
            output.output_files.push(path);
        }
        Ok(output.result(false))
    }
}
fn check_cancel(control: &dyn ExecutionControl) -> Result<()> {
    if control.cancelled() {
        Err(Error::new(ErrorCode::Cancelled, "job cancelled"))
    } else {
        Ok(())
    }
}
fn assign_windows<'a>(
    row: &'a [Value],
    window: Option<&WindowSpec>,
    mode: ExecutionMode,
) -> Result<Box<dyn Iterator<Item = Result<Vec<Value>>> + 'a>> {
    let Some(w) = window else {
        return Ok(Box::new(std::iter::once(Ok(row.to_vec()))));
    };
    let Some(Value::Timestamp(t)) = row.get(w.time_index) else {
        if mode == ExecutionMode::Streaming && matches!(w.kind, WindowKind::Cumulate { .. }) {
            return Err(Error::validation(
                "streaming CUMULATE time attribute is NULL",
            ));
        }
        return Ok(Box::new(std::iter::empty()));
    };
    Ok(Box::new(w.assign(*t)?.map(move |bounds| {
        let (start, end) = bounds?;
        let mut r = row.to_vec();
        r.extend([
            Value::Timestamp(start),
            Value::Timestamp(end),
            Value::Timestamp(end - 1),
        ]);
        Ok(r)
    })))
}
fn close_windows(
    aggregates: &mut Aggregator,
    plan: &PhysicalPlan,
    watermark: i64,
    output: &mut Output<'_>,
    control: &dyn ExecutionControl,
) -> Result<()> {
    loop {
        check_cancel(control)?;
        let closed = aggregates.closed_page(watermark)?;
        if closed.is_empty() {
            break;
        }
        for key in closed {
            if let Some(row) = aggregates.output(&key, plan)? {
                output.emit(vec![Change {
                    op: RowOp::Insert,
                    row,
                }])?;
            }
            aggregates.remove(&key, control)?;
        }
        aggregates.finish_batch()?;
    }
    Ok(())
}
fn trim_sink_preview(
    plan: &PhysicalPlan,
    config: &SessionConfig,
    rows: &mut Vec<Vec<Value>>,
    truncated: &mut bool,
) {
    if plan.sink.is_none() {
        return;
    }
    let limit = (config.memory_limit_bytes / 8).min(128 * 1024);
    let mut bytes = 0;
    let mut keep = 0;
    for row in rows.iter() {
        let size = estimate_row(row);
        if bytes + size > limit || keep == 10000 {
            break;
        }
        bytes += size;
        keep += 1;
    }
    if keep < rows.len() {
        rows.truncate(keep);
        *truncated = true;
    }
}
struct Output<'a> {
    materialized_output: Option<&'a mut dyn batch_compute::BatchOutput>,
    checkpoint_plan: Option<&'a PhysicalPlan>,
    control: &'a dyn ExecutionControl,
    external_sort: Option<sort::ExternalSort>,
    preview_bytes: usize,
    plan: &'a PhysicalPlan,
    config: &'a SessionConfig,
    observer: &'a mut dyn ExecutionObserver,
    sink: Option<sink::Sink>,
    preview: Vec<Vec<Value>>,
    truncated: bool,
    metrics: Metrics,
    sort_buffer: Vec<Vec<Value>>,
    distinct: BTreeSet<String>,
    emitted: usize,
    output_files: Vec<String>,
}
struct SnapshotCut<'a> {
    input: &'a dyn task_input::TaskInput,
    aggregates: &'a mut Aggregator,
    control: &'a dyn ExecutionControl,
    max_event: Option<i64>,
    watermark: Option<i64>,
}
impl Output<'_> {
    fn emit(&mut self, changes: Vec<Change>) -> Result<()> {
        let mut normalized = vec![];
        for change in changes {
            let row = change
                .row
                .into_iter()
                .zip(&self.plan.output_schema)
                .map(|(v, f)| cast(v, &f.data_type))
                .collect::<Result<Vec<_>>>()?;
            if let Some(sort) = &mut self.external_sort {
                if change.op != RowOp::Insert {
                    return Err(Error::unsupported(
                        "batch sorting and DISTINCT require append-only input",
                    ));
                }
                sort.push(row, self.control)?;
                continue;
            }
            if self.plan.distinct {
                if change.op != RowOp::Insert {
                    return Err(Error::unsupported(
                        "DISTINCT on updating stream is not implemented yet",
                    ));
                }
                if !self.distinct.insert(row_key(&row)) {
                    continue;
                }
                if self.distinct.iter().map(|k| k.len() + 48).sum::<usize>()
                    > self.config.memory_limit_bytes
                {
                    return Err(Error::new(
                        ErrorCode::ResourceExhausted,
                        "DISTINCT exceeds memory budget",
                    ));
                }
            }
            if !self.plan.order_by.is_empty() {
                if change.op != RowOp::Insert {
                    return Err(Error::unsupported(
                        "ORDER BY on updating stream is not implemented yet",
                    ));
                }
                self.sort_buffer.push(row);
                if self
                    .sort_buffer
                    .iter()
                    .map(|r| estimate_row(r))
                    .sum::<usize>()
                    > self.config.memory_limit_bytes
                {
                    return Err(Error::new(
                        ErrorCode::ResourceExhausted,
                        "sort exceeds memory budget; external sorting is not implemented yet",
                    ));
                }
                continue;
            }
            normalized.push(Change { op: change.op, row });
        }
        self.publish(normalized)
    }
    fn publish(&mut self, changes: Vec<Change>) -> Result<()> {
        let mut accepted = vec![];
        let mut sink_rows = vec![];
        for change in changes {
            if self.plan.limit.is_some_and(|n| self.emitted >= n) && change.op == RowOp::Insert {
                continue;
            }
            if self.materialized_output.is_some() {
                if change.op != RowOp::Insert {
                    return Err(Error::unsupported(
                        "private materialization requires append-only batch output",
                    ));
                }
                self.emitted += 1;
                self.metrics.output_rows += 1;
                sink_rows.push(change.row);
                continue;
            }
            match change.op {
                RowOp::Insert | RowOp::UpdateAfter => {
                    self.emitted += usize::from(change.op == RowOp::Insert);
                    let bytes = estimate_row(&change.row);
                    // Sink output is complete on storage; a small preview also
                    // keeps successful wide jobs within remote report limits.
                    let preview_limit = if self.plan.sink.is_some() {
                        (self.config.memory_limit_bytes / 8).min(128 * 1024)
                    } else {
                        self.config.memory_limit_bytes / 8
                    };
                    if self.preview.len() < 10_000
                        && self.preview_bytes.saturating_add(bytes) <= preview_limit
                    {
                        self.preview_bytes += bytes;
                        self.preview.push(change.row.clone());
                    } else {
                        self.truncated = true;
                        if self.plan.sink.is_none() && self.materialized_output.is_none() {
                            return Err(Error::new(
                                ErrorCode::ResourceExhausted,
                                "result buffer exceeds row or memory budget; use LIMIT or a sink",
                            ));
                        }
                    }
                    sink_rows.push(change.row.clone());
                }
                RowOp::UpdateBefore | RowOp::Delete => {
                    if let Some(i) = self.preview.iter().position(|r| r == &change.row) {
                        self.preview_bytes = self
                            .preview_bytes
                            .saturating_sub(estimate_row(&self.preview.remove(i)));
                    }
                }
            }
            self.metrics.output_rows += 1;
            accepted.push(change);
        }
        if let Some(sink) = &mut self.sink
            && !sink_rows.is_empty()
        {
            let table = self.plan.sink.as_ref().unwrap();
            sink.write(&to_batch(&table.schema, &sink_rows)?)?;
        }
        if let Some(output) = &mut self.materialized_output {
            if !sink_rows.is_empty() {
                output.write(&to_batch(&self.plan.output_schema, &sink_rows)?)?;
            }
            return Ok(());
        }
        if !accepted.is_empty() {
            self.observer.changes(&accepted);
        }
        Ok(())
    }
    fn flush_sort(&mut self, control: &dyn ExecutionControl) -> Result<()> {
        if let Some(mut sort) = self.external_sort.take() {
            sort.progress.phase = "merging".into();
            self.observer.sort_progress(&sort.progress);
            let result = sort.finish(control, self.plan.limit, |rows| {
                self.publish(
                    rows.into_iter()
                        .map(|row| Change {
                            op: RowOp::Insert,
                            row,
                        })
                        .collect(),
                )
            });
            if let Err(error) = &result {
                sort.progress.phase = if error.code == ErrorCode::Cancelled {
                    "cancelled"
                } else {
                    "failed"
                }
                .into();
            }
            self.observer.sort_progress(&sort.progress);
            return result;
        }
        if !self.plan.order_by.is_empty() {
            let mut keyed = self
                .sort_buffer
                .drain(..)
                .map(|row| {
                    let keys = self
                        .plan
                        .order_by
                        .iter()
                        .map(|o| {
                            cast(
                                eval(&o.expr, &row)?,
                                &lume_application::infer(&o.expr, &self.plan.output_schema)?,
                            )
                        })
                        .collect::<Result<Vec<_>>>()?;
                    Ok((keys, row))
                })
                .collect::<Result<Vec<_>>>()?;
            keyed.sort_by(|(a, _), (b, _)| sort::compare_keys(a, b, &self.plan.order_by));
            for chunk in keyed.chunks(1024) {
                check_cancel(control)?;
                self.publish(
                    chunk
                        .iter()
                        .map(|(_, row)| Change {
                            op: RowOp::Insert,
                            row: row.clone(),
                        })
                        .collect(),
                )?;
            }
        }
        check_cancel(control)?;
        Ok(())
    }
    fn result(self, stopped: bool) -> ExecutionResult {
        self.observer.metrics(&self.metrics);
        ExecutionResult {
            stopped,
            schema: self.plan.output_schema.clone(),
            rows: self.preview,
            metrics: self.metrics,
            output_files: self.output_files,
            preview_truncated: self.truncated,
        }
    }
    fn save_checkpoint(
        &mut self,
        lineage: &checkpoint::Lineage,
        context: &ExecutionContext,
        id: u64,
        kind: SnapshotKind,
        cut: SnapshotCut<'_>,
    ) -> Result<()> {
        if self.plan.mode == ExecutionMode::Batch && kind != SnapshotKind::Final {
            return Err(Error::unsupported(
                "batch execution uses Final decisions; in-flight sort and DISTINCT are disposable",
            ));
        }
        let _maintenance = lineage
            .maintenance
            .lock()
            .map_err(|_| Error::new(ErrorCode::Internal, "checkpoint maintenance lock poisoned"))?;
        let mut attempt = SnapshotAttempt {
            id,
            kind,
            phase: SnapshotAttemptPhase::Preparing,
            started_at: checkpoint::now(),
            finished_at: None,
            location: None,
            error: None,
        };
        self.observer.snapshot_attempt(&attempt);
        let mut decision_attempted = false;
        let result = self.save_checkpoint_inner(
            lineage,
            context,
            cut,
            &mut attempt,
            &mut decision_attempted,
        );
        if let Err(error) = &result
            && attempt.phase != SnapshotAttemptPhase::Completed
        {
            attempt.phase = if decision_attempted {
                SnapshotAttemptPhase::RecoveryRequired
            } else {
                SnapshotAttemptPhase::Failed
            };
            if !decision_attempted {
                attempt.location = None;
            }
            attempt.finished_at = Some(checkpoint::now());
            attempt.error = Some(error.clone());
            self.observer.snapshot_attempt(&attempt);
        }
        result
    }
    fn save_checkpoint_inner(
        &mut self,
        lineage: &checkpoint::Lineage,
        context: &ExecutionContext,
        cut: SnapshotCut<'_>,
        attempt: &mut SnapshotAttempt,
        decision_attempted: &mut bool,
    ) -> Result<()> {
        let id = attempt.id;
        let kind = attempt.kind;
        let SnapshotCut {
            input,
            aggregates,
            control,
            max_event,
            watermark,
        } = cut;
        let participants = input.checkpoint_participants();
        if !matches!(participants, 1 | 2)
            && !(self.plan.is_streaming_relational()
                && participants <= MAX_STREAM_SOURCES + 1
                && input
                    .stream_cut()
                    .is_some_and(|c| c.inputs.len() + 1 == participants))
        {
            return Err(Error::unsupported(
                "snapshot input participant topology is not supported",
            ));
        }
        let mut coordinator = Checkpoint::new(id, participants)?;
        let source = input.snapshot_cut(kind)?;
        if self.plan.is_streaming_relational() && self.plan.window.is_some() {
            let SourcePlan::Relational(tree) = &self.plan.source else {
                unreachable!()
            };
            let cut = input
                .stream_cut()
                .ok_or_else(|| Error::validation("window snapshot has no Source vector"))?;
            cut.validate(tree)?;
            cut.validate_global_watermark(watermark)?;
        }
        for source in 0..participants - 1 {
            coordinator.acknowledge(source)?;
        }
        if self.checkpoint_plan.is_some() && kind != SnapshotKind::Final {
            return Err(Error::unsupported(
                "materialized final plans cannot create intermediate snapshots",
            ));
        }
        let (groups, disk_state) = if let Some(plan) = self
            .checkpoint_plan
            .filter(|p| p.aggregate && !self.plan.aggregate)
        {
            // Batch EOF already discards completed groups. The terminal decision
            // retains the original plan and its valid empty final state layout.
            let mut ended = Aggregator::open(plan, self.config, Some(&lineage.directory))?;
            ended.snapshot(&lineage.directory, id, control)?
        } else {
            aggregates.snapshot(&lineage.directory, id, control)?
        };
        let join_state = input.join_snapshot(&lineage.directory, id, control)?;
        let prepared = match self.sink.as_mut() {
            Some(sink) => sink.prepare(id)?,
            _ => None,
        };
        let mut files = self.output_files.clone();
        if let Some(path) = prepared
            .as_ref()
            .and_then(sink::PreparedSink::published_file)
        {
            files.push(path.to_owned());
        }
        let durable_plan = checkpoint::durable_plan(self.checkpoint_plan.unwrap_or(self.plan))?;
        let snapshot = checkpoint::Snapshot {
            version: if durable_plan.is_streaming_join() {
                12
            } else if matches!(durable_plan.source, SourcePlan::Relational(_))
                && durable_plan.window.is_some()
            {
                if durable_plan.mode == ExecutionMode::Streaming {
                    10
                } else {
                    11
                }
            } else if durable_plan.is_streaming_relational() {
                9
            } else if durable_plan.contains_shared() {
                8
            } else if durable_plan.contains_union() {
                7
            } else if matches!(durable_plan.source, SourcePlan::Relational(_)) {
                6
            } else if self.config.parallelism > 1 {
                5
            } else {
                4
            },
            id,
            created_at: checkpoint::now(),
            kind: kind.into(),
            terminal: kind == SnapshotKind::Final,
            plan: plan_wire::Plan::encode(&durable_plan)?,
            config: self.config.into(),
            sql: context.sql.clone(),
            state: checkpoint::RuntimeState {
                source,
                groups,
                preview: checkpoint::rows_to_wire(&self.preview),
                sort_buffer: checkpoint::rows_to_wire(&self.sort_buffer),
                distinct: self.distinct.clone(),
                emitted: self.emitted,
                truncated: self.truncated,
                metrics: (&self.metrics).into(),
                max_event,
                watermark,
                output_files: files.clone(),
            },
            prepared_sink: prepared.clone(),
            state_backend: checkpoint::StateConfigWire::from(&self.config.state),
            disk_state,
            relation_cut: input.relational_cut(),
            stream_cut: input.stream_cut(),
            join_state,
        };
        coordinator.acknowledge(participants - 1)?;
        // Once publication is attempted, a decision may already be durable even
        // if fsync or acknowledgement fails. Keep prepared data for recovery.
        attempt.location = Some(
            lineage
                .directory
                .join(format!("checkpoint-{id:020}.json"))
                .to_string_lossy()
                .into_owned(),
        );
        let info = lineage.write_observed_locked(&snapshot, || *decision_attempted = true)?;
        attempt.location = Some(info.location.clone());
        coordinator.commit_decided()?;
        attempt.phase = SnapshotAttemptPhase::CommitDecided;
        self.observer.snapshot_attempt(attempt);
        self.observer.checkpoint_decided(&info)?;
        if let Some(prepared) = &prepared {
            self.sink
                .as_mut()
                .unwrap()
                .commit_prepared(prepared, || self.observer.checkpoint_external_ready(&info))?;
        }
        self.observer.checkpoint_committed(&info)?;
        self.output_files = files;
        coordinator.complete()?;
        self.observer.checkpoint(&info);
        attempt.phase = SnapshotAttemptPhase::Completed;
        attempt.finished_at = Some(checkpoint::now());
        self.observer.snapshot_attempt(attempt);
        self.observer
            .checkpoint_cleanup(&lineage.collect_locked(context.retention, id));
        if !matches!(kind, SnapshotKind::Final | SnapshotKind::Stop)
            && let Some(sink) = &mut self.sink
        {
            sink.begin_epoch(self.plan.sink.as_ref().unwrap(), Some(&lineage.directory))?;
        }
        Ok(())
    }
}

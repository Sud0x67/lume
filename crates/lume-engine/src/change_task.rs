//! Local task driver: actual Source readers, one relational cut, and decided
//! publication of a native lossless RowOp log through the existing file Sink.
pub use crate::change_record::ChangeRecord;
use crate::{
    change_graph::ChangeGraphRuntime,
    change_task_checkpoint::{self as cp, Decision, Lineage},
    change_task_input::TaskSources,
    change_task_sources::Poll,
    change_task_wire,
    columnar::{arrow_error, batch_rows},
    sink::FileSink,
    storage,
    task_input::TaskInput,
};
use lume_application::*;
use lume_core::*;
use std::{
    collections::{BTreeMap, VecDeque},
    fs,
    path::{Path, PathBuf},
    time::Instant,
};
#[derive(Default)]
pub struct LocalChangeTask;
fn check(c: &dyn ExecutionControl) -> Result<()> {
    if c.cancelled() {
        Err(Error::new(
            ErrorCode::Cancelled,
            "local change task cancelled",
        ))
    } else {
        Ok(())
    }
}
fn table(root: &str, schema: &Schema) -> Table {
    Table {
        name: "native_change_log".into(),
        schema: schema.clone(),
        options: BTreeMap::from([
            ("connector".into(), "filesystem".into()),
            ("path".into(), root.into()),
            ("format".into(), "json".into()),
        ]),
        watermark: None,
        primary_key: vec![],
    }
}
fn materialized(
    runtime: &mut ChangeGraphRuntime,
    budget: usize,
    control: &dyn ExecutionControl,
) -> Result<(Vec<Vec<Value>>, bool)> {
    let mut rows = vec![];
    let mut bytes = 0usize;
    let mut truncated = false;
    runtime.materialized_rows(
        &mut |row, count| {
            let size = row
                .iter()
                .map(|v| match v {
                    Value::String(s) => s.len() + 32,
                    _ => 32,
                })
                .sum::<usize>();
            for _ in 0..count {
                if rows.len() >= 10000 || bytes.saturating_add(size) > budget {
                    truncated = true;
                    break;
                }
                bytes += size;
                rows.push(row.to_vec());
            }
            Ok(())
        },
        control,
    )?;
    Ok((rows, truncated))
}
struct Running<'a> {
    graph: change_task_wire::Graph,
    submission: Option<cp::Submission>,
    config: SessionConfig,
    job: String,
    sink_root: String,
    lineage: Lineage,
    runtime: ChangeGraphRuntime,
    sources: TaskSources,
    sink: Option<FileSink>,
    files: Vec<cp::LogFile>,
    id: u64,
    batches: u64,
    observer: &'a mut dyn ExecutionObserver,
    control: &'a dyn ExecutionControl,
}
impl LocalChangeTask {
    pub fn execute(
        &self,
        graph: &ChangeGraph,
        config: &SessionConfig,
        context: &ExecutionContext,
        sink_root: &str,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        self.execute_bound(
            graph,
            config,
            context,
            sink_root,
            None,
            &Default::default(),
            None,
            control,
            observer,
        )
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn execute_bound(
        &self,
        graph: &ChangeGraph,
        config: &SessionConfig,
        context: &ExecutionContext,
        sink_root: &str,
        submission: Option<cp::Submission>,
        options: &crate::execution_options::ExecutionOptions,
        input: Option<Box<dyn TaskInput>>,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        if context.restore_from.is_some() {
            return Err(Error::validation(
                "use LocalChangeTask::restore for a task decision",
            ));
        }
        if context.job_id.is_empty()
            || context.job_id.contains(['/', '\\'])
            || context.job_id == ".."
        {
            return Err(Error::validation("local change task needs a safe job id"));
        }
        let root = context
            .checkpoint_root
            .as_deref()
            .ok_or_else(|| Error::validation("local change task requires durable storage"))?;
        let directory = Path::new(root)
            .join(&context.job_id)
            .join("local-change-task");
        let graph = change_task_wire::Graph::encode(graph)?;
        let mut config = config.clone();
        config.mode = ExecutionMode::Streaming;
        self.run(
            graph,
            submission,
            config,
            context.job_id.clone(),
            directory,
            sink_root,
            None,
            options,
            input,
            control,
            observer,
        )
    }
    pub fn restore(
        &self,
        location: &str,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        self.restore_with_options(location, &Default::default(), control, observer)
    }
    pub(crate) fn restore_with_options(
        &self,
        location: &str,
        options: &crate::execution_options::ExecutionOptions,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        self.restore_input(location, options, None, control, observer)
    }
    pub(crate) fn restore_input(
        &self,
        location: &str,
        options: &crate::execution_options::ExecutionOptions,
        input: Option<Box<dyn TaskInput>>,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        let decision = cp::read(location)?;
        let mut config: SessionConfig = decision.config.clone().into();
        config.state = decision.state_config.decode()?;
        let directory = fs::canonicalize(location)
            .map_err(arrow_error)?
            .parent()
            .unwrap()
            .to_owned();
        let root = decision.sink_root.clone();
        self.run(
            decision.graph.clone(),
            decision.submission.clone(),
            config,
            decision.job_id.clone(),
            directory,
            &root,
            Some(decision),
            options,
            input,
            control,
            observer,
        )
    }
    #[allow(clippy::too_many_arguments)]
    fn run(
        &self,
        wire: change_task_wire::Graph,
        submission: Option<cp::Submission>,
        config: SessionConfig,
        job: String,
        directory: PathBuf,
        sink_root: &str,
        saved: Option<Decision>,
        options: &crate::execution_options::ExecutionOptions,
        input: Option<Box<dyn TaskInput>>,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        check(control)?;
        if config.parallelism != 1 || config.memory_limit_bytes < 2 * 1024 * 1024 {
            return Err(Error::unsupported(
                "local change task requires parallelism 1 and at least 2 MiB",
            ));
        }
        if config.checkpoint_interval_ms == Some(0) {
            return Err(Error::validation(
                "local change task checkpoint interval must be positive",
            ));
        }
        let graph = wire.clone().decode()?;
        fs::create_dir_all(sink_root).map_err(arrow_error)?;
        let sink_root = fs::canonicalize(sink_root)
            .map_err(arrow_error)?
            .to_string_lossy()
            .into_owned();
        let fingerprint =
            cp::bound_fingerprint(&wire, &sink_root, &config.timezone, submission.as_ref())?;
        let lineage =
            Lineage::acquire(&directory, &job, &fingerprint, saved.as_ref().map(|s| s.id))?;
        let mut graph_config = config.clone();
        graph_config.memory_limit_bytes = config.memory_limit_bytes / 4 * 3;
        graph_config.state.cache_bytes = graph_config
            .state
            .cache_bytes
            .min(graph_config.memory_limit_bytes / 4);
        let mut runtime = ChangeGraphRuntime::open(
            graph.clone(),
            &graph_config,
            Some(&lineage.directory),
            saved.as_ref().map(|s| &s.relation),
            control,
        )?;
        let mut ready = None;
        if let Some(d) = &saved {
            check(control)?;
            if let Some(prepared) = &d.prepared {
                prepared.commit()?;
            }
            let (rows, truncated) =
                materialized(&mut runtime, config.memory_limit_bytes / 16, control)?;
            let stats = runtime.stats()?;
            let metrics = Metrics {
                input_rows: d.sources.input_rows,
                output_rows: runtime.emitted(),
                batches: d.batches,
                state_bytes: stats.cache_bytes,
                state_logical_bytes: stats.logical_bytes,
                state_disk_bytes: stats.disk_bytes,
                ..Default::default()
            };
            if d.kind == "final" || options.reconcile_only {
                check(control)?;
                observer.checkpoint_reported(&cp::describe(
                    d,
                    &lineage
                        .directory
                        .join(format!("change-task-{:020}.json", d.id)),
                )?)?;
                observer.recovery_ready(&rows, &metrics)?;
                return Ok(ExecutionResult {
                    stopped: options.reconcile_only && d.kind != "final",
                    schema: graph.nodes[graph.root].schema.clone(),
                    rows,
                    metrics,
                    output_files: d.files.iter().map(|f| f.path.clone()).collect(),
                    preview_truncated: truncated,
                });
            }
            ready = Some((rows, metrics));
        }
        let mut sources = TaskSources::open(
            &graph,
            &config,
            &lineage.directory,
            control,
            saved.as_ref().map(|s| &s.sources),
            input,
        )?;
        let extra = sources
            .cut()?
            .inputs
            .into_iter()
            .flat_map(|s| s.state.files.into_iter().map(|f| f.path))
            .collect::<Vec<_>>();
        lineage.cleanup_staging(&extra)?;
        let schema = &graph.nodes[graph.root].schema;
        let sink = Some(FileSink::open_owned(
            &table(&sink_root, schema),
            Some(&lineage.directory),
        )?);
        // A Restore operation succeeds only after every active reader has
        // validated its real position/fingerprints and the output epoch opens.
        if let Some((rows, metrics)) = ready {
            check(control)?;
            let d = saved.as_ref().unwrap();
            observer.checkpoint_reported(&cp::describe(
                d,
                &lineage
                    .directory
                    .join(format!("change-task-{:020}.json", d.id)),
            )?)?;
            observer.recovery_ready(&rows, &metrics)?;
        }
        sources.resume()?;
        let mut task = Running {
            graph: wire,
            submission,
            config,
            job,
            sink_root,
            lineage,
            runtime,
            sources,
            sink,
            files: saved.as_ref().map_or_else(Vec::new, |d| d.files.clone()),
            id: saved.as_ref().map_or(0, |d| d.id),
            batches: saved.as_ref().map_or(0, |d| d.batches),
            observer,
            control,
        };
        task.observer.started();
        if saved.is_none() {
            let command = SnapshotCommand {
                kind: SnapshotKind::Checkpoint,
                correlation_id: None,
            };
            task.pre_input(&command)?;
            task.checkpoint(&command)?;
            task.sources.completed(&command, task.control)?;
        }
        if let Some(command) = &options.stop_before_input {
            task.pre_input(command)?;
            task.checkpoint(command)?;
            task.sources.completed(command, task.control)?;
            return task.result(true);
        }
        task.drive()
    }
}
impl Running<'_> {
    fn sync_ended(&mut self) -> Result<()> {
        if self.sources.coordinated() {
            let cut = self.sources.cut()?;
            for (i, source) in cut.inputs.iter().enumerate() {
                let current = &self.runtime.port_cuts()[i];
                if source.ended && !current.ended {
                    self.runtime.end(i, current.sequence)?;
                }
            }
        }
        Ok(())
    }
    fn pre_input(&mut self, expected: &SnapshotCommand) -> Result<()> {
        if !self.sources.coordinated() {
            return Ok(());
        }
        loop {
            check(self.control)?;
            self.sync_ended()?;
            if let Some(command) = self.sources.command(self.control) {
                return if &command == expected {
                    Ok(())
                } else {
                    Err(Error::validation(
                        "coordinated pre-input command changed identity",
                    ))
                };
            }
            match self.sources.poll()? {
                Poll::Idle => std::thread::sleep(self.sources.delay()),
                _ => {
                    return Err(Error::validation(
                        "network Source data preceded the required pre-input cut",
                    ));
                }
            }
        }
    }
    fn metrics(&self) -> Result<Metrics> {
        let stats = self.runtime.stats()?;
        Ok(Metrics {
            input_rows: self.sources.cut()?.input_rows,
            output_rows: self.runtime.emitted(),
            batches: self.batches,
            state_bytes: stats.cache_bytes,
            state_logical_bytes: stats.logical_bytes,
            state_disk_bytes: stats.disk_bytes,
            ..Default::default()
        })
    }
    fn checkpoint(&mut self, command: &SnapshotCommand) -> Result<()> {
        check(self.control)?;
        let kind = command.kind;
        self.observer.snapshot_started(command);
        self.id = self
            .id
            .checked_add(1)
            .ok_or_else(|| Error::validation("task checkpoint id overflow"))?;
        let mut attempt = SnapshotAttempt {
            id: self.id,
            kind,
            phase: SnapshotAttemptPhase::Preparing,
            started_at: storage::now(),
            finished_at: None,
            location: None,
            error: None,
        };
        let mut decision_attempted = false;
        let result = self
            .observer
            .snapshot_progress(&attempt)
            .and_then(|()| self.checkpoint_inner(kind, &mut attempt, &mut decision_attempted));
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
            attempt.finished_at = Some(storage::now());
            attempt.error = Some(error.clone());
            self.observer.snapshot_attempt(&attempt);
        }
        result
    }
    fn checkpoint_inner(
        &mut self,
        kind: SnapshotKind,
        attempt: &mut SnapshotAttempt,
        decision_attempted: &mut bool,
    ) -> Result<()> {
        // Every state export precedes Sink prepare; a failed export cannot decide output.
        self.sources.validate_cut(kind, self.id)?;
        let relation = self
            .runtime
            .snapshot(&self.lineage.directory, self.id, self.control)?;
        let sources = self.sources.cut()?;
        let file = self
            .sink
            .take()
            .ok_or_else(|| Error::validation("task Sink epoch is missing"))?;
        let prepared = if file.is_empty() {
            drop(file);
            None
        } else {
            Some(file.prepare()?)
        };
        let mut files = self.files.clone();
        if let Some(p) = &prepared {
            files.push(cp::LogFile {
                epoch: self.id,
                path: p.published.clone(),
                sha256: p.sha256.clone(),
            });
        }
        let decision = Decision {
            version: if self.submission.is_some() { 2 } else { 1 },
            profile: if self.submission.is_some() {
                "sql_change_task"
            } else {
                "local_change_task"
            }
            .into(),
            submission: self.submission.clone(),
            id: self.id,
            created_at: storage::now(),
            job_id: self.job.clone(),
            kind: cp::kind(kind).into(),
            fingerprint: cp::bound_fingerprint(
                &self.graph,
                &self.sink_root,
                &self.config.timezone,
                self.submission.as_ref(),
            )?,
            graph: self.graph.clone(),
            config: (&self.config).into(),
            state_config: cp::StateConfig::encode(&self.config.state),
            sources,
            relation,
            sink_root: self.sink_root.clone(),
            prepared: prepared.clone(),
            files: files.clone(),
            batches: self.batches,
        };
        attempt.location = Some(
            self.lineage
                .directory
                .join(format!("change-task-{:020}.json", self.id))
                .to_string_lossy()
                .into_owned(),
        );
        let info = self
            .lineage
            .write_observed(&decision, || *decision_attempted = true)?;
        attempt.location = Some(info.location.clone());
        attempt.phase = SnapshotAttemptPhase::CommitDecided;
        self.observer.snapshot_progress(attempt)?;
        self.observer.checkpoint_decided(&info)?;
        if let Some(p) = &prepared {
            p.commit()?;
        }
        self.observer.checkpoint_committed(&info)?;
        self.files = files;
        self.observer.checkpoint_reported(&info)?;
        let mut completed = attempt.clone();
        completed.phase = SnapshotAttemptPhase::Completed;
        completed.finished_at = Some(storage::now());
        self.observer.snapshot_progress(&completed)?;
        *attempt = completed;
        if !matches!(kind, SnapshotKind::Final | SnapshotKind::Stop) {
            let schema = &self.runtime.graph().nodes[self.runtime.graph().root].schema;
            self.sink = Some(FileSink::open_owned(
                &table(&self.sink_root, schema),
                Some(&self.lineage.directory),
            )?);
        }
        Ok(())
    }
    fn drive(&mut self) -> Result<ExecutionResult> {
        let mut pending: Option<(usize, VecDeque<Vec<Value>>)> = None;
        let mut command = None;
        let mut last = Instant::now();
        loop {
            check(self.control)?;
            if command.is_none() {
                command = self.sources.command(self.control);
            }
            if !self.runtime.idle() {
                if let Some(change) = self.runtime.next(self.control)? {
                    self.sink
                        .as_mut()
                        .unwrap()
                        .write_json_record(&ChangeRecord::from_change(&change))?;
                    self.observer.changes(std::slice::from_ref(&change));
                }
                continue;
            }
            if let Some((port, rows)) = &mut pending {
                if let Some(row) = rows.pop_front() {
                    let sequence = self.runtime.port_cuts()[*port].sequence + 1;
                    self.runtime.push(
                        *port,
                        sequence,
                        Change {
                            op: RowOp::Insert,
                            row,
                        },
                        self.control,
                    )?;
                    self.sources.delivered(*port, sequence)?;
                    continue;
                }
                pending = None;
            }
            self.sync_ended()?;
            let periodic = !self.sources.coordinated()
                && self
                    .config
                    .checkpoint_interval_ms
                    .is_some_and(|ms| last.elapsed().as_millis() >= u128::from(ms));
            if let Some(c) = command.take().or_else(|| {
                periodic.then_some(SnapshotCommand {
                    kind: SnapshotKind::Checkpoint,
                    correlation_id: None,
                })
            }) {
                self.checkpoint(&c)?;
                last = Instant::now();
                self.sources.completed(&c, self.control)?;
                if c.kind == SnapshotKind::Stop {
                    return self.result(true);
                }
                continue;
            }
            self.observer.metrics(&self.metrics()?);
            match self.sources.poll()? {
                Poll::Batch { port, batch } => {
                    let rows = batch_rows(&batch)?;
                    let size = rows
                        .iter()
                        .flatten()
                        .map(|v| match v {
                            Value::String(s) => s.len() + 32,
                            _ => 32,
                        })
                        .sum::<usize>();
                    if size > self.config.memory_limit_bytes / 16 {
                        return Err(Error::new(
                            ErrorCode::ResourceExhausted,
                            "task decoded Source batch exceeds pending budget",
                        ));
                    }
                    self.batches += 1;
                    pending = Some((port, rows.into()));
                }
                Poll::End { port } => self
                    .runtime
                    .end(port, self.runtime.port_cuts()[port].sequence)?,
                Poll::Idle => std::thread::sleep(self.sources.delay()),
                Poll::Complete => {
                    self.sync_ended()?;
                    if !self.runtime.complete() {
                        return Err(Error::validation(
                            "task Source EOF disagrees with graph ports",
                        ));
                    }
                    self.checkpoint(&SnapshotCommand {
                        kind: SnapshotKind::Final,
                        correlation_id: None,
                    })?;
                    return self.result(false);
                }
            }
        }
    }
    fn result(&mut self, stopped: bool) -> Result<ExecutionResult> {
        let (rows, truncated) = materialized(
            &mut self.runtime,
            self.config.memory_limit_bytes / 16,
            self.control,
        )?;
        let metrics = self.metrics()?;
        self.observer.metrics(&metrics);
        Ok(ExecutionResult {
            stopped,
            schema: self.runtime.graph().nodes[self.runtime.graph().root]
                .schema
                .clone(),
            rows,
            metrics,
            output_files: self.files.iter().map(|f| f.path.clone()).collect(),
            preview_truncated: truncated,
        })
    }
}

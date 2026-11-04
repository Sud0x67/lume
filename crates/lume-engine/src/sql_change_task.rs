//! SQL submission/recovery boundary for the local changing-relation task.
//! Public metadata is bound into native profile v2; profile v1 remains standalone.
use crate::{
    change_task::LocalChangeTask, change_task_checkpoint as cp, change_task_wire, checkpoint,
    columnar::arrow_error, plan_wire,
};
use lume_application::*;
use lume_core::*;
use std::{
    fs::File,
    path::{Path, PathBuf},
};

pub(crate) fn validate(p: &PhysicalPlan, c: &SessionConfig) -> Result<ChangeGraph> {
    let submission = cp::Submission {
        plan: plan_wire::Plan::encode(p)?,
        sql: String::new(),
    };
    let graph = submission.graph()?;
    change_task_wire::Graph::encode(&graph)?;
    if c.parallelism != 1
        || c.memory_limit_bytes < 2 * 1024 * 1024
        || c.memory_limit_bytes / (graph.ports.len() * 8) < 65536
        || c.checkpoint_interval_ms == Some(0)
    {
        return Err(Error::unsupported(
            "local SQL change tasks require parallelism1, at least 2 MiB, 64 KiB per reader and a positive checkpoint interval",
        ));
    }
    for p in &graph.ports {
        if let SourcePlan::Table(t) = &p.source {
            lume_application::validate_table(t)?;
        }
    }
    Ok(graph)
}
fn config(d: &cp::Decision) -> Result<SessionConfig> {
    let mut c: SessionConfig = d.config.clone().into();
    c.state = d.state_config.decode()?;
    Ok(c)
}
pub(crate) fn descriptor(location: &str) -> Result<RecoveryDescriptor> {
    let d = cp::read(location)?;
    let submission = d.submission.as_ref().ok_or_else(|| {
        Error::unsupported("standalone task snapshots are not SQL recovery points")
    })?;
    Ok(RecoveryDescriptor {
        plan: submission.plan.clone().decode()?,
        config: config(&d)?,
        sql: submission.sql.clone(),
    })
}
pub(crate) fn execute(
    p: &PhysicalPlan,
    c: &SessionConfig,
    x: &ExecutionContext,
    options: &crate::execution_options::ExecutionOptions,
    input: Option<Box<dyn crate::task_input::TaskInput>>,
    k: &dyn ExecutionControl,
    o: &mut dyn ExecutionObserver,
) -> Result<ExecutionResult> {
    validate_options(x, options)?;
    validate_submission(p, c, x)?;
    if let Some(location) = &x.restore_from {
        return LocalChangeTask.restore_input(location, options, input, k, o);
    }
    let root = x
        .checkpoint_root
        .as_deref()
        .expect("validated durable root");
    let plan = checkpoint::durable_plan(p)?;
    let submission = cp::Submission {
        plan: plan_wire::Plan::encode(&plan)?,
        sql: x.sql.clone(),
    };
    let graph = submission.graph()?;
    let output = Path::new(root).join(&x.job_id).join("change-output");
    LocalChangeTask.execute_bound(
        &graph,
        c,
        x,
        &output.to_string_lossy(),
        Some(submission),
        options,
        input,
        k,
        o,
    )
}
pub(crate) fn validate_options(
    x: &ExecutionContext,
    options: &crate::execution_options::ExecutionOptions,
) -> Result<()> {
    if options.reconcile_only
        && (x.restore_from.is_none()
            || options.pin_source
            || options.initial_checkpoint
            || options.stop_before_input.is_some())
        || options.initial_checkpoint && x.restore_from.is_some()
        || options
            .stop_before_input
            .as_ref()
            .is_some_and(|s| s.kind != SnapshotKind::Stop)
    {
        return Err(Error::validation(
            "invalid SQL change task lifecycle options",
        ));
    }
    Ok(())
}
/// Admission checks without opening sources, reserving a task or publishing state.
pub(crate) fn validate_submission(
    p: &PhysicalPlan,
    c: &SessionConfig,
    x: &ExecutionContext,
) -> Result<()> {
    validate(p, c)?;
    if let Some(location) = &x.restore_from {
        let saved = descriptor(location)?;
        let durable = checkpoint::durable_plan(p)?;
        let mut normalized = c.clone();
        normalized.mode = ExecutionMode::Streaming;
        if saved.plan != durable
            || serde_json::to_vec(&crate::wire::v1::SessionConfig::from(&normalized))
                .map_err(arrow_error)?
                != serde_json::to_vec(&crate::wire::v1::SessionConfig::from(&saved.config))
                    .map_err(arrow_error)?
            || cp::StateConfig::encode(&normalized.state).backend
                != cp::StateConfig::encode(&saved.config.state).backend
            || normalized.state.cache_bytes != saved.config.state.cache_bytes
            || normalized.state.local_directory != saved.config.state.local_directory
            || x.sql != saved.sql
        {
            return Err(Error::validation(
                "SQL task plan/configuration/submission differs from its decision",
            ));
        }
        return Ok(());
    }
    if x.job_id.is_empty() || x.job_id.contains(['/', '\\']) || x.job_id == ".." {
        return Err(Error::validation("SQL change task requires a safe job id"));
    }
    x.checkpoint_root
        .as_deref()
        .ok_or_else(|| Error::unsupported("SQL change tasks require durable execution storage"))?;
    Ok(())
}
fn directory(x: &ExecutionContext) -> Result<PathBuf> {
    if let Some(location) = &x.restore_from {
        return Path::new(location)
            .parent()
            .map(Path::to_owned)
            .ok_or_else(|| Error::validation("SQL task snapshot has no directory"));
    }
    if x.job_id.is_empty() || x.job_id.contains(['/', '\\']) || x.job_id == ".." {
        return Err(Error::validation("SQL task restart requires a safe job id"));
    }
    Ok(Path::new(
        x.checkpoint_root
            .as_deref()
            .ok_or_else(|| Error::unsupported("SQL task restart requires durable storage"))?,
    )
    .join(&x.job_id)
    .join("local-change-task"))
}
pub(crate) fn owns_context(x: &ExecutionContext) -> Result<bool> {
    match &x.restore_from {
        Some(p) => Ok(cp::is_sql(p)),
        None => Ok(directory(x)?.join("task-identity.json").is_file()),
    }
}
pub(crate) fn restart(x: &ExecutionContext, k: &dyn ExecutionControl) -> Result<String> {
    if k.cancelled() {
        return Err(Error::new(
            ErrorCode::Cancelled,
            "SQL task restart cancelled",
        ));
    }
    let directory = directory(x)?;
    let lease = File::options()
        .read(true)
        .write(true)
        .open(directory.join("change-task-writer.lock"))
        .map_err(arrow_error)?;
    lease.try_lock().map_err(|e| {
        Error::new(
            ErrorCode::Conflict,
            format!("SQL task writer has not retired: {e}"),
        )
    })?;
    let list = cp::decisions(&directory)?;
    let (path, last) = list.last().ok_or_else(|| {
        Error::new(
            ErrorCode::NotFound,
            "no SQL task decision; refusing to reselect input",
        )
    })?;
    if last.submission.is_none() {
        return Err(Error::unsupported(
            "standalone task lineage is not SQL recovery",
        ));
    }
    Ok(std::fs::canonicalize(path)
        .map_err(arrow_error)?
        .to_string_lossy()
        .into_owned())
}

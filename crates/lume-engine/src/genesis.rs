//! First durable Source selection, before the first input poll. Independent of
//! checkpoint encoding; a reader lease prevents an old Source from reopening.
use crate::{
    source::{Input, SourceState},
    storage,
    wire::v1,
};
use lume_application::{ExecutionContext, ExecutionControl, SessionConfig};
use lume_core::*;
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File},
    path::{Path, PathBuf},
};
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Boundary {
    version: u32,
    job: String,
    fingerprint: String,
    source: SourceState,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    version: u32,
    sha256: String,
    payload: String,
}
fn io(e: impl std::fmt::Display) -> Error {
    Error::new(ErrorCode::Io, e.to_string())
}
fn check(control: &dyn ExecutionControl) -> Result<()> {
    if control.cancelled() {
        Err(Error::new(
            ErrorCode::Cancelled,
            "Source initialization cancelled",
        ))
    } else {
        Ok(())
    }
}
pub fn directory(context: &ExecutionContext) -> Result<PathBuf> {
    if let Some(location) = &context.restore_from {
        return Path::new(location)
            .parent()
            .map(Path::to_owned)
            .ok_or_else(|| Error::validation("restore has no lineage"));
    }
    if context.job_id.is_empty() || context.job_id.contains(['/', '\\']) || context.job_id == ".." {
        return Err(Error::validation("initial Source needs a safe Job ID"));
    }
    Ok(Path::new(
        context
            .checkpoint_root
            .as_deref()
            .ok_or_else(|| Error::validation("initial Source needs durable storage"))?,
    )
    .join(&context.job_id))
}
pub fn reader_lease(context: &ExecutionContext, control: &dyn ExecutionControl) -> Result<File> {
    let directory = directory(context)?;
    fs::create_dir_all(&directory).map_err(io)?;
    let lease = File::options()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(directory.join("source.lock"))
        .map_err(io)?;
    lease.try_lock().map_err(|e| {
        Error::new(
            ErrorCode::Conflict,
            format!("previous Source reader has not retired: {e}"),
        )
    })?;
    check(control)?;
    Ok(lease)
}
pub fn open(
    plan: &PhysicalPlan,
    config: &SessionConfig,
    context: &ExecutionContext,
    control: &dyn ExecutionControl,
    budget: usize,
) -> Result<Input> {
    check(control)?;
    if context.restore_from.is_some() {
        return Err(Error::validation("genesis is only for a new lineage"));
    }
    let directory = directory(context)?;
    fs::create_dir_all(&directory).map_err(io)?;
    let path = directory.join("genesis-source.json");
    let fingerprint = storage::hash_bytes(
        &serde_json::to_vec(&(
            crate::plan_wire::Plan::encode(plan)?,
            v1::SessionConfig::from(config),
        ))
        .map_err(io)?,
    );
    if path.try_exists().map_err(io)? {
        if fs::metadata(&path).map_err(io)?.len() > 2 * 1024 * 1024 {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "genesis Source metadata exceeds limit",
            ));
        }
        let envelope: Envelope =
            serde_json::from_slice(&fs::read(&path).map_err(io)?).map_err(io)?;
        if envelope.version != 1
            || storage::hash_bytes(envelope.payload.as_bytes()) != envelope.sha256
        {
            return Err(Error::validation(
                "genesis Source checksum/version mismatch",
            ));
        }
        let boundary: Boundary = serde_json::from_str(&envelope.payload).map_err(io)?;
        if boundary.version != 1
            || boundary.job != context.job_id
            || boundary.fingerprint != fingerprint
            || boundary.source.offset != 0
        {
            return Err(Error::new(
                ErrorCode::Conflict,
                "genesis Source identity changed",
            ));
        }
        return Input::restore_with_budget(&plan.source, &boundary.source, budget);
    }
    let input = Input::open_with_budget(&plan.source, budget)?;
    check(control)?;
    let payload = serde_json::to_string(&Boundary {
        version: 1,
        job: context.job_id.clone(),
        fingerprint,
        source: input.snapshot(),
    })
    .map_err(io)?;
    let bytes = serde_json::to_vec(&Envelope {
        version: 1,
        sha256: storage::hash_bytes(payload.as_bytes()),
        payload,
    })
    .map_err(io)?;
    if bytes.len() > 2 * 1024 * 1024 {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "genesis Source metadata exceeds limit",
        ));
    }
    storage::atomic_publish(&path, &bytes)?;
    check(control)?;
    Ok(input)
}

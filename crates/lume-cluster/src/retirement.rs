//! Owner-checked retirement and a read of the latest decision after writer exit.
use crate::{
    client::Http,
    journal::io,
    protocol::{Identity, Info, LEASE_MS, v6},
};
use lume_application::*;
use lume_core::*;
use lume_engine::{checkpoint, genesis};
use std::{
    fs::{self, File},
    time::{Duration, Instant},
};
pub(crate) fn retire(http: &Http, intents: Vec<DeploymentIntent>) -> Result<()> {
    retire_profile(http, intents, 29)
}
pub(crate) fn retire_profile(
    http: &Http,
    intents: Vec<DeploymentIntent>,
    profile: u32,
) -> Result<()> {
    let until = Instant::now() + Duration::from_millis(LEASE_MS + 2000);
    let mut pending = intents;
    while !pending.is_empty() {
        pending.retain(|i| {
            let identity = Identity {
                worker_instance: i.worker_instance.clone(),
                coordinator_id: i.coordinator_id.clone(),
            };
            let reply = if matches!(profile, 30 | 32) {
                http.call::<crate::admission_wire::Retirement>(
                    format!(
                        "{}/rpc/v{profile}/tasks/{}/retire",
                        i.endpoint, i.attempt_id
                    ),
                    Some(&identity),
                )
                .and_then(|r| {
                    if r.version == profile && r.fenced {
                        Ok(r.done)
                    } else {
                        Err(Error::validation("unproven admission retirement"))
                    }
                })
            } else {
                http.call::<v6::Retirement>(
                    format!("{}/rpc/v6/tasks/{}/retire", i.endpoint, i.attempt_id),
                    Some(&identity),
                )
                .map(|r| r.version == 6 && r.done)
            };
            match reply {
                Ok(true) => false,
                Err(e) if e.code == ErrorCode::NotFound && profile == 29 => false,
                Err(e) if e.code == ErrorCode::Conflict => !http
                    .get::<Info>(format!("{}/rpc/v1/info", i.endpoint))
                    .is_ok_and(|info| info.instance_id != i.worker_instance),
                _ => true,
            }
        });
        if pending.is_empty() || Instant::now() >= until {
            break;
        }
        std::thread::sleep(Duration::from_millis(30));
    }
    if matches!(profile, 30 | 32) && !pending.is_empty() {
        return Err(Error::new(
            ErrorCode::Io,
            "fenced admission retirement has not completed",
        ));
    }
    Ok(())
}
pub(crate) fn latest(
    context: &ExecutionContext,
    control: &dyn ExecutionControl,
) -> Result<Option<String>> {
    let directory = genesis::directory(context)?;
    fs::create_dir_all(&directory).map_err(io)?;
    let until = Instant::now() + Duration::from_secs(8);
    loop {
        if control.cancelled() {
            return Err(Error::new(ErrorCode::Cancelled, "recovery cancelled"));
        }
        let acquire = || -> Result<(File, Option<File>)> {
            let writer = File::options()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(directory.join("writer.lock"))
                .map_err(io)?;
            writer.try_lock().map_err(|e| {
                Error::new(
                    ErrorCode::Conflict,
                    format!("previous writer has not retired: {e}"),
                )
            })?;
            let reader = if directory.join("source.lock").exists() {
                let reader = File::options()
                    .read(true)
                    .write(true)
                    .open(directory.join("source.lock"))
                    .map_err(io)?;
                reader.try_lock().map_err(|e| {
                    Error::new(
                        ErrorCode::Conflict,
                        format!("previous Source has not retired: {e}"),
                    )
                })?;
                Some(reader)
            } else {
                None
            };
            Ok((writer, reader))
        };
        match acquire() {
            Ok(_leases) => {
                let mut latest = None;
                for entry in fs::read_dir(&directory).map_err(io)? {
                    let entry = entry.map_err(io)?;
                    if let Some(id) = entry
                        .file_name()
                        .to_str()
                        .and_then(|n| n.strip_prefix("checkpoint-"))
                        .and_then(|n| n.strip_suffix(".json"))
                        .and_then(|n| n.parse::<u64>().ok())
                        && latest.as_ref().is_none_or(|(old, _)| id > *old)
                    {
                        latest = Some((id, entry.path()));
                    }
                }
                return latest
                    .map(|(id, path)| {
                        let path = std::path::absolute(path)
                            .map_err(io)?
                            .to_string_lossy()
                            .into_owned();
                        let saved = checkpoint::read(&path)?;
                        if saved.id != id {
                            return Err(Error::validation(
                                "checkpoint filename and decision identity disagree",
                            ));
                        }
                        checkpoint::descriptor(&path)?;
                        Ok(path)
                    })
                    .transpose();
            }
            Err(e) if e.code == ErrorCode::Conflict && Instant::now() < until => {
                std::thread::sleep(Duration::from_millis(30))
            }
            Err(e) => return Err(e),
        }
    }
}

pub(crate) fn latest_changes(
    context: &ExecutionContext,
    control: &dyn ExecutionControl,
) -> Result<Option<(String, CheckpointInfo)>> {
    let until = Instant::now() + Duration::from_secs(8);
    loop {
        if control.cancelled() {
            return Err(Error::new(
                ErrorCode::Cancelled,
                "native SQL recovery cancelled",
            ));
        }
        match lume_engine::change_task_checkpoint::latest_sql(context) {
            Err(e) if e.code == ErrorCode::Conflict && Instant::now() < until => {
                std::thread::sleep(Duration::from_millis(30))
            }
            result => return result,
        }
    }
}

pub(crate) fn latest_stages(
    context: &ExecutionContext,
    control: &dyn ExecutionControl,
) -> Result<Option<(String, CheckpointInfo)>> {
    let until = Instant::now() + Duration::from_secs(8);
    loop {
        match lume_engine::change_stages_commit::latest_sql(context, control) {
            Err(e) if e.code == ErrorCode::Conflict && Instant::now() < until => {
                std::thread::sleep(Duration::from_millis(30))
            }
            result => return result,
        }
    }
}
pub(crate) fn latest_keyed(
    context: &ExecutionContext,
    control: &dyn ExecutionControl,
) -> Result<Option<(String, CheckpointInfo)>> {
    let until = Instant::now() + Duration::from_secs(8);
    loop {
        match lume_engine::keyed_sql_commit::latest_sql(context, control) {
            Err(e) if e.code == ErrorCode::Conflict && Instant::now() < until => {
                std::thread::sleep(Duration::from_millis(30))
            }
            result => return result,
        }
    }
}

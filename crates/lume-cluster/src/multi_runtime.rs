//! Deploy the domain multi-Source graph; data never passes through this owner.
use crate::{
    channel::{Stage, StageDeployment},
    client::{RemoteRuntime, normalize, supports_plan},
    multi_wire as wire,
    protocol::*,
    stage_handle::Handle,
};
use lume_application::*;
use lume_core::*;
use std::{
    collections::BTreeSet,
    sync::atomic::Ordering,
    time::{Duration, Instant},
};

fn peers(pool: &RemoteRuntime, plan: &PhysicalPlan) -> Vec<usize> {
    let mut seen = BTreeSet::new();
    pool.endpoints
        .iter()
        .enumerate()
        .filter_map(|(i, e)| {
            let e = e.lock().unwrap();
            (e.state == "running"
                && if plan.is_streaming_changes() {
                    e.network_changes && e.durable_changes
                } else {
                    e.multi_source
                }
                && supports_plan(&e, plan)
                && seen.insert(e.info.instance_id.clone()))
            .then_some(i)
        })
        .collect()
}
pub(crate) fn validate(
    pool: &RemoteRuntime,
    plan: &PhysicalPlan,
    config: &SessionConfig,
) -> Result<()> {
    lume_engine::LocalRuntime.validate_execution(plan, config)?;
    if plan.is_streaming_changes() {
        let n = ExecutionGraph::changing_inputs(plan)?.exchanges.len();
        if config.memory_limit_bytes / n / 16 < 65536 {
            return Err(Error::validation(
                "network changes require 64 KiB per Source and receiver buffers",
            ));
        }
    } else {
        ExecutionGraph::streaming_inputs(plan)?;
    }
    if config.parallelism != 1 {
        return Err(Error::unsupported(
            "multi-Source streaming currently uses one Compute task",
        ));
    }
    if peers(pool, plan).len() < 2 {
        return Err(Error::unsupported(
            "multi-Source streaming requires two distinct Workers supporting its admission profile",
        ));
    }
    Ok(())
}
pub(crate) fn run(
    pool: &RemoteRuntime,
    original: &PhysicalPlan,
    config: &SessionConfig,
    context: &ExecutionContext,
    control: &dyn ExecutionControl,
    observer: &mut dyn ExecutionObserver,
    options: Option<v7::Options>,
) -> Result<ExecutionResult> {
    validate(pool, original, config)?;
    let (plan, config, mut context) = normalize(original, config, context)?;
    if context.job_id.is_empty() {
        context.job_id = format!(
            "multi-{}-{}",
            pool.coordinator_id,
            pool.sequence.fetch_add(1, Ordering::Relaxed)
        );
    }
    let changes = plan.is_streaming_changes();
    let options = if changes {
        Some(options.unwrap_or(v7::Options {
            pin_source: true,
            initial_checkpoint: context.restore_from.is_none(),
            reconcile_only: false,
            stop_before_input: None,
        }))
    } else {
        options
    };
    let graph = if changes {
        ExecutionGraph::changing_inputs(&plan)?
    } else {
        ExecutionGraph::streaming_inputs(&plan)?
    };
    let sources = graph.exchanges.len();
    let candidates = peers(pool, &plan);
    if candidates.len() < 2 {
        return Err(Error::new(
            ErrorCode::ResourceExhausted,
            "not enough live v21 Workers for the multi-Source graph",
        ));
    }
    let start = pool.next.fetch_add(1, Ordering::Relaxed) % candidates.len();
    let compute_index = candidates[start];
    let producers = (1..candidates.len())
        .map(|n| candidates[(start + n) % candidates.len()])
        .collect::<Vec<_>>();
    let attempt = pool.sequence.fetch_add(1, Ordering::Relaxed);
    let consumer_attempt = format!(
        "{}-{}-compute-a{attempt}",
        context.job_id, pool.coordinator_id
    );
    let consumer = pool.endpoints[compute_index]
        .lock()
        .unwrap()
        .info
        .instance_id
        .clone();
    let encoded = lume_engine::plan_wire::Plan::encode(&plan)?;
    let common = Deployment {
        version: VERSION,
        worker_instance: String::new(),
        coordinator_id: pool.coordinator_id.clone(),
        attempt_id: String::new(),
        job_id: context.job_id.clone(),
        plan: encoded.kernel().clone(),
        config: (&config).into(),
        state: (&config.state).into(),
        checkpoint_root: context.checkpoint_root.clone(),
        restore_from: context.restore_from.clone(),
        sql: context.sql.clone(),
        checkpoint_retain: context.retention.periodic.get(),
    };
    let mut handles = vec![];
    let mut deployments = vec![];
    let mut inputs = vec![];
    for i in 0..sources {
        let index = producers[i % producers.len()];
        let endpoint = pool.endpoints[index].lock().unwrap();
        let binding = crate::channel::Binding {
            job_id: context.job_id.clone(),
            edge_id: graph.exchanges[i].id.clone(),
            coordinator_id: pool.coordinator_id.clone(),
            producer_instance: endpoint.info.instance_id.clone(),
            producer_attempt: format!(
                "{}-{}-source-{i}-a{attempt}",
                context.job_id, pool.coordinator_id
            ),
            consumer_instance: consumer.clone(),
            consumer_attempt: consumer_attempt.clone(),
        };
        let base = Deployment {
            worker_instance: binding.producer_instance.clone(),
            attempt_id: binding.producer_attempt.clone(),
            ..common.clone()
        };
        inputs.push(wire::RemoteSource {
            leaf: i as u16,
            binding: binding.clone(),
            producer_url: endpoint.url.clone(),
        });
        deployments.push(wire::Deployment {
            version: if changes { 27 } else { wire::VERSION },
            base: v17::Base::from_base(&base, encoded.clone()),
            stage: wire::Stage::Source {
                leaf: i as u16,
                binding: binding.clone(),
            },
            options: options.clone(),
        });
        handles.push(Handle::new(
            index,
            StageDeployment {
                version: wire::VERSION,
                base,
                stage: Stage::Source { binding },
            },
            None,
        ));
    }
    let base = Deployment {
        worker_instance: consumer,
        attempt_id: consumer_attempt,
        ..common
    };
    deployments.push(wire::Deployment {
        version: if changes { 27 } else { wire::VERSION },
        base: v17::Base::from_base(&base, encoded),
        stage: wire::Stage::Compute {
            inputs: inputs.clone(),
        },
        options,
    });
    handles.push(Handle::new(
        compute_index,
        StageDeployment {
            version: wire::VERSION,
            base,
            stage: Stage::Compute {
                binding: inputs[0].binding.clone(),
                producer_url: inputs[0].producer_url.clone(),
            },
        },
        None,
    ));
    for d in &deployments {
        if serde_json::to_vec(d)
            .map_err(|e| Error::validation(e.to_string()))?
            .len()
            > QUEUE_BYTES
        {
            return Err(Error::new(
                ErrorCode::ResourceExhausted,
                "multi-Source deployment exceeds Worker request limit",
            ));
        }
    }
    for (id, h) in handles.iter_mut().enumerate() {
        h.task_id = Some(id);
        h.native_changes = changes;
    }
    let mut failure = None;
    for i in 0..handles.len() {
        let h = &handles[i];
        if let Err(e) = observer.deployment_requested(&DeploymentIntent {
            endpoint: pool.endpoints[h.index].lock().unwrap().url.clone(),
            worker_instance: h.deployment.base.worker_instance.clone(),
            coordinator_id: pool.coordinator_id.clone(),
            attempt_id: h.deployment.base.attempt_id.clone(),
        }) {
            failure = Some(e);
            break;
        }
        handles[i].possible = true;
        let until = Instant::now() + Duration::from_millis(LEASE_MS + 1000);
        loop {
            if control.cancelled() {
                failure = Some(Error::new(
                    ErrorCode::Cancelled,
                    "multi-Source deployment cancelled",
                ));
                break;
            }
            for h in &mut handles[..i] {
                if h.possible
                    && let Err(e) = h.pump(pool, false, observer)
                {
                    failure = Some(e);
                    break;
                }
            }
            if failure.is_some() {
                break;
            }
            let admitted = if changes {
                pool.http.call::<Info>(
                    pool.url(handles[i].index, "/tasks/deploy")
                        .replace("/rpc/v1/", "/rpc/v27/"),
                    Some(&deployments[i]),
                )
            } else if plan.window.is_some() || plan.is_streaming_join() {
                let d = &deployments[i];
                pool.http.call::<Info>(
                    pool.url(handles[i].index, "/tasks/deploy").replace(
                        "/rpc/v1/",
                        if plan.is_streaming_join() {
                            "/rpc/v24/"
                        } else {
                            "/rpc/v22/"
                        },
                    ),
                    Some(&crate::rel_time_wire::Deployment {
                        version: if plan.is_streaming_join() { 24 } else { 22 },
                        base: d.base.clone(),
                        stage: Some(d.stage.clone()),
                        options: d.options.clone(),
                    }),
                )
            } else {
                pool.http.call::<Info>(
                    pool.url(handles[i].index, "/tasks/deploy")
                        .replace("/rpc/v1/", "/rpc/v21/"),
                    Some(&deployments[i]),
                )
            };
            match admitted {
                Ok(info) => {
                    if let Err(e) = pool.update(handles[i].index, info) {
                        failure = Some(e);
                    }
                    break;
                }
                Err(e) if e.code == ErrorCode::Io && Instant::now() < until => {
                    std::thread::sleep(Duration::from_millis(20))
                }
                Err(e) => {
                    if e.code != ErrorCode::Io {
                        handles[i].possible = false;
                    }
                    failure = Some(e);
                    break;
                }
            }
        }
        if failure.is_some() {
            break;
        }
    }
    let mut began = false;
    let mut success = None;
    let mut cleanup = None;
    let mut command_id = 0u64;
    loop {
        if failure.is_none()
            && success.is_none()
            && !control.cancelled()
            && handles[sources].command.is_none()
            && let Some(command) = control.snapshot_command()
        {
            command_id = command_id
                .checked_add(1)
                .ok_or_else(|| Error::validation("multi-Source control command ID exhausted"))?;
            handles[sources].command = Some(v3::Command {
                id: command_id,
                snapshot: (&command).into(),
            });
        }
        let cancelling = failure.is_some() || control.cancelled();
        for (i, h) in handles.iter_mut().enumerate() {
            if h.possible
                && let Err(e) = h.pump(
                    pool,
                    cancelling || (i < sources && success.is_some()),
                    observer,
                )
            {
                h.done = Some(Err(e.clone()));
                h.possible = false;
                if failure.is_none() {
                    failure = Some(e);
                }
            }
        }
        if !began && handles.iter().all(|h| h.started) {
            observer.started();
            began = true;
        }
        if let Some(Ok(result)) = &handles[sources].done {
            success = Some(result.clone());
        }
        if success.is_none() && failure.is_none() {
            failure = handles
                .iter()
                .find_map(|h| h.done.as_ref().and_then(|r| r.as_ref().err().cloned()));
        }
        if failure.is_some() || success.is_some() || control.cancelled() {
            cleanup.get_or_insert_with(Instant::now);
        }
        if handles.iter().all(|h| !h.possible || h.done.is_some()) {
            for (i, h) in handles.iter_mut().enumerate() {
                if h.possible {
                    let _ = h.pump(pool, i < sources, observer);
                }
            }
            if let Some(result) = success {
                return Ok(result);
            }
            let mut e = failure.unwrap_or_else(|| {
                Error::new(ErrorCode::Cancelled, "multi-Source graph cancelled")
            });
            for h in &handles {
                e = pool.classify_attempt_error(h.index, &h.deployment.base.worker_instance, e);
            }
            return Err(e);
        }
        if cleanup.is_some_and(|t| t.elapsed() > Duration::from_millis(LEASE_MS + 2000)) {
            if let Some(result) = success {
                return Ok(result);
            }
            return Err(Error::new(
                ErrorCode::Io,
                "multi-Source task retirement was not confirmed after lease expiry",
            ));
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

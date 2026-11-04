//! Shared bounded control/event pump for network Source and Compute tasks.
use crate::{
    channel::{self, ChannelStats, Stage, StageDeployment, StageReceipt},
    client::RemoteRuntime,
    protocol::*,
};
use lume_application::*;
use lume_core::*;
use std::time::{Duration, Instant};
pub(crate) struct Handle {
    pub(crate) task_id: Option<usize>,
    pub(crate) native_changes: bool,
    pub(crate) last_resources: Option<Instant>,
    pub(crate) index: usize,
    pub(crate) deployment: StageDeployment,
    pub(crate) extended_plan: Option<lume_engine::plan_wire::Plan>,
    pub(crate) possible: bool,
    pub(crate) ack: u64,
    pub(crate) callback_error: Option<(u64, Failure)>,
    pub(crate) last_contact: Instant,
    pub(crate) started: bool,
    pub(crate) done: Option<Result<ExecutionResult>>,
    pub(crate) command: Option<v3::Command>,
}
impl Handle {
    pub(crate) fn new(
        index: usize,
        deployment: StageDeployment,
        extended_plan: Option<lume_engine::plan_wire::Plan>,
    ) -> Self {
        Self {
            task_id: None,
            native_changes: false,
            last_resources: None,
            extended_plan,
            index,
            deployment,
            possible: false,
            ack: 0,
            callback_error: None,
            last_contact: Instant::now(),
            started: false,
            done: None,
            command: None,
        }
    }
    pub(crate) fn source(&self) -> bool {
        matches!(self.deployment.stage, Stage::Source { .. })
    }
    pub(crate) fn url(&self, pool: &RemoteRuntime, action: &str) -> String {
        pool.url(
            self.index,
            &format!("/tasks/{}/{action}", self.deployment.base.attempt_id),
        )
        .replace("/rpc/v1/", &format!("/rpc/v{}/", self.deployment.version))
    }
    pub(crate) fn request(&self, cancel: bool) -> Exchange {
        Exchange {
            identity: Identity {
                worker_instance: self.deployment.base.worker_instance.clone(),
                coordinator_id: self.deployment.base.coordinator_id.clone(),
            },
            ack: self.ack,
            cancel,
            command: None,
            callback_error: self.callback_error.clone(),
        }
    }
    pub(crate) fn pump(
        &mut self,
        pool: &RemoteRuntime,
        cancel: bool,
        observer: &mut dyn ExecutionObserver,
    ) -> Result<()> {
        let response = if matches!(self.deployment.version, 3 | 21) {
            pool.http.call::<channel::Receipt3>(
                self.url(pool, "exchange"),
                Some(&v3::Control {
                    request: self.request(cancel),
                    command: self.command.clone(),
                }),
            )
        } else {
            pool.http
                .call::<StageReceipt>(self.url(pool, "exchange"), Some(&self.request(cancel)))
                .map(|receipt| channel::Receipt3 {
                    receipt: receipt.receipt,
                    channel: receipt.channel,
                    correlations: vec![],
                })
        };
        let receipt = match response {
            Ok(receipt) => receipt,
            Err(error)
                if error.code == ErrorCode::Io
                    && self.last_contact.elapsed() < Duration::from_millis(LEASE_MS + 1000) =>
            {
                return Ok(());
            }
            Err(error) => {
                pool.failed(self.index);
                return Err(pool.classify_attempt_error(
                    self.index,
                    &self.deployment.base.worker_instance,
                    error,
                ));
            }
        };
        self.last_contact = Instant::now();
        if !self.source()
            && (self
                .last_resources
                .is_none_or(|t| t.elapsed() >= Duration::from_millis(250))
                || receipt
                    .receipt
                    .events
                    .iter()
                    .any(|f| matches!(f.event, Event::Finished(_) | Event::Failed(_))))
        {
            pool.report_resources(
                self.index,
                &self.deployment.base.attempt_id,
                &self.request(false).identity,
                observer,
            );
            self.last_resources = Some(Instant::now());
        }
        self.callback_error = None;
        if self
            .command
            .as_ref()
            .is_some_and(|command| command.id == receipt.receipt.command_ack)
        {
            self.command = None;
        }
        pool.update(self.index, receipt.receipt.info)?;
        if let Some(metrics) = receipt.channel {
            report_channel(metrics, observer);
        }
        for frame in receipt.receipt.events {
            if frame.sequence <= self.ack {
                continue;
            }
            if frame.sequence != self.ack + 1 {
                return Err(Error::new(ErrorCode::Io, "stage event sequence gap"));
            }
            for (sequence, snapshot) in &receipt.correlations {
                if *sequence == frame.sequence && !self.source() {
                    observer.snapshot_started(&snapshot.decode()?);
                }
            }
            let callback = match frame.event {
                Event::Started => {
                    if !self.source() {
                        let x = ExecutionContext {
                            job_id: self.deployment.base.job_id.clone(),
                            checkpoint_root: self.deployment.base.checkpoint_root.clone(),
                            restore_from: self.deployment.base.restore_from.clone(),
                            ..Default::default()
                        };
                        if let Some(handle) = pool.maintenance_for_context(
                            self.index,
                            &self.deployment.base.attempt_id,
                            &self.request(false).identity,
                            &x,
                        ) {
                            observer.checkpoint_maintenance(handle);
                        }
                    }

                    self.started = true;
                    observer.task_deployed(&TaskPlacement {
                        task_id: self.task_id,
                        role: if self.source() {
                            TaskRole::Source
                        } else {
                            TaskRole::Compute
                        },
                        worker_id: self.deployment.base.worker_instance.clone(),
                        attempt_id: self.deployment.base.attempt_id.clone(),
                        process_id: pool.endpoints[self.index].lock().unwrap().info.process_id,
                    });
                    Ok(())
                }
                Event::Finished(result) => {
                    self.done = Some(Ok(result.into()));
                    Ok(())
                }
                Event::Failed(error) => {
                    self.done = Some(Err(error.into()));
                    Ok(())
                }
                Event::Changes(changes) if !self.source() => {
                    let changes = changes
                        .into_iter()
                        .map(|(op, row)| {
                            Ok(Change {
                                op: match op {
                                    0 => RowOp::Insert,
                                    1 => RowOp::UpdateBefore,
                                    2 => RowOp::UpdateAfter,
                                    3 => RowOp::Delete,
                                    _ => {
                                        return Err(Error::validation(
                                            "invalid row change in stage event",
                                        ));
                                    }
                                },
                                row: row.into_iter().map(Into::into).collect(),
                            })
                        })
                        .collect::<Result<Vec<_>>>()?;
                    observer.changes(&changes);
                    Ok(())
                }
                Event::Metrics(metrics) if !self.source() => {
                    observer.metrics(&metrics.into());
                    Ok(())
                }
                Event::Restored { rows, metrics } if !self.source() => {
                    observer.recovery_ready(&crate::protocol::decode_rows(rows), &metrics.into())
                }
                Event::Checkpoint(point) if !self.source() => {
                    let result = (|| {
                        let point = point.decode()?;
                        if let Some(handle) = pool.maintenance_handle(
                            self.index,
                            &self.deployment.base.attempt_id,
                            &self.request(false).identity,
                            &point.location,
                        ) {
                            observer.checkpoint_maintenance(handle);
                        }
                        observer.checkpoint_reported(&point)
                    })();
                    if self.native_changes {
                        result
                    } else {
                        result?;
                        Ok(())
                    }
                }
                Event::Cleanup(cleanup) if !self.source() => {
                    observer.checkpoint_cleanup(&cleanup.into());
                    Ok(())
                }
                Event::Attempt(attempt) if !self.source() => {
                    let result = attempt
                        .decode()
                        .and_then(|a| observer.snapshot_progress(&a));
                    if self.native_changes {
                        result
                    } else {
                        result?;
                        Ok(())
                    }
                }
                Event::Decided(point) if !self.source() => {
                    observer.checkpoint_decided(&point.decode()?)
                }
                Event::ExternalReady(point) if !self.source() => {
                    observer.checkpoint_external_ready(&point.decode()?)
                }
                Event::Committed(point) if !self.source() => {
                    observer.checkpoint_committed(&point.decode()?)
                }
                _ => Ok(()),
            };
            self.ack = frame.sequence;
            if let Err(error) = callback {
                self.callback_error = Some((self.ack, (&error).into()));
            }
        }
        Ok(())
    }
}
fn report_channel(m: ChannelStats, observer: &mut dyn ExecutionObserver) {
    observer.exchange_metrics(&ExchangeMetrics {
        edge_id: m.edge_id,
        pending_bytes: m.pending_bytes,
        capacity_bytes: m.capacity_bytes,
        granted_bytes: m.granted_bytes,
        produced_frames: m.sequence,
        acknowledged_frames: m.acknowledged,
        backpressure_ms: m.backpressure_ms,
    });
}

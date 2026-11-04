use crate::protocol::*;
use lume_application::*;
use lume_core::*;
use serde::{Serialize, de::DeserializeOwned};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

// The synchronous execution port is bridged to async HTTP on a dedicated reactor.
// No nested Tokio runtime, blocking HTTP client or CPU work runs in the API reactor.
#[derive(Clone)]
pub(crate) struct Http {
    sender: mpsc::SyncSender<Request>,
}
struct Request {
    timeout: Duration,
    url: String,
    body: Option<Vec<u8>>,
    reply: mpsc::SyncSender<Result<(u16, Vec<u8>)>>,
}
fn io(e: impl std::fmt::Display) -> Error {
    Error::new(ErrorCode::Io, e.to_string())
}
fn timestamp() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
pub(crate) fn absolute(path: &str) -> Result<String> {
    let path = path.strip_prefix("file://").unwrap_or(path);
    if path.contains("://") {
        return Err(Error::unsupported(
            "Worker v1 supports shared local filesystem paths",
        ));
    }
    Ok(std::path::absolute(path)
        .map_err(io)?
        .to_string_lossy()
        .into_owned())
}
pub(crate) fn normalize(
    plan: &PhysicalPlan,
    config: &SessionConfig,
    context: &ExecutionContext,
) -> Result<(PhysicalPlan, SessionConfig, ExecutionContext)> {
    let mut plan = plan.clone();
    fn normalize(table: &mut Table) -> Result<()> {
        if table
            .options
            .get("connector")
            .is_some_and(|c| c == "filesystem")
        {
            let path = table
                .options
                .get("path")
                .ok_or_else(|| Error::validation("filesystem path missing"))?;
            let path = absolute(path)?;
            table.options.insert("path".into(), path);
        }
        Ok(())
    }
    fn source(incoming: &mut SourcePlan) -> Result<()> {
        match incoming {
            SourcePlan::Table(t) => normalize(t),
            SourcePlan::Relational(input) => {
                fn visit(input: &mut RelInput) -> Result<()> {
                    match &mut input.kind {
                        RelInputKind::Kernel { plan, .. } => source(&mut plan.source),
                        RelInputKind::Shared { input: child, .. } => visit(child),
                        RelInputKind::Join { left, right, .. }
                        | RelInputKind::UnionAll { left, right } => {
                            visit(left)?;
                            visit(right)
                        }
                    }
                }
                visit(input)
            }
            _ => Ok(()),
        }
    }
    source(&mut plan.source)?;
    if let Some(table) = &mut plan.sink {
        normalize(table)?;
    }
    let mut config = config.clone();
    config.state.local_directory = config
        .state
        .local_directory
        .as_deref()
        .map(absolute)
        .transpose()?;
    let mut context = context.clone();
    context.checkpoint_root = context
        .checkpoint_root
        .as_deref()
        .map(absolute)
        .transpose()?;
    context.restore_from = context.restore_from.as_deref().map(absolute).transpose()?;
    if plan.is_streaming_changes() {
        context.restore_from = context
            .restore_from
            .as_deref()
            .map(|p| {
                std::fs::canonicalize(p)
                    .map(|p| p.to_string_lossy().into_owned())
                    .map_err(io)
            })
            .transpose()?;
    }
    Ok((plan, config, context))
}
impl Http {
    pub(crate) fn new() -> Result<Self> {
        let (sender, receiver) = mpsc::sync_channel::<Request>(64);
        let (ready_tx, ready_rx) = mpsc::sync_channel(1);
        std::thread::Builder::new()
            .name("lume-rpc".into())
            .spawn(move || {
                let setup = (|| {
                    let runtime = tokio::runtime::Builder::new_multi_thread()
                        .worker_threads(2)
                        .enable_all()
                        .build()
                        .map_err(io)?;
                    let client = reqwest::Client::builder()
                        .timeout(Duration::from_millis(1000))
                        .connect_timeout(Duration::from_millis(500))
                        .build()
                        .map_err(io)?;
                    Ok::<_, Error>((runtime, client))
                })();
                let (runtime, client) = match setup {
                    Ok(setup) => {
                        let _ = ready_tx.send(Ok(()));
                        setup
                    }
                    Err(error) => {
                        let _ = ready_tx.send(Err(error));
                        return;
                    }
                };
                while let Ok(request) = receiver.recv() {
                    let client = client.clone();
                    runtime.spawn(async move {
                        let result = async {
                            let builder = if let Some(body) = request.body {
                                client
                                    .post(&request.url)
                                    .header("content-type", "application/json")
                                    .body(body)
                            } else {
                                client.get(&request.url)
                            };
                            let mut response =
                                builder.timeout(request.timeout).send().await.map_err(io)?;
                            let status = response.status().as_u16();
                            let mut bytes = Vec::new();
                            while let Some(chunk) = response.chunk().await.map_err(io)? {
                                if bytes.len() + chunk.len() > 3 * 1024 * 1024 {
                                    return Err(io("Worker response exceeds RPC decode limit"));
                                }
                                bytes.extend_from_slice(&chunk);
                            }
                            Ok((status, bytes))
                        }
                        .await;
                        let _ = request.reply.send(result);
                    });
                }
                runtime.shutdown_timeout(Duration::from_secs(2));
            })
            .map_err(io)?;
        ready_rx.recv().map_err(io)??;
        Ok(Self { sender })
    }
    pub(crate) fn bytes(&self, url: String, body: Option<&impl Serialize>) -> Result<Vec<u8>> {
        self.bytes_timeout(url, body, Duration::from_millis(1000))
    }
    fn bytes_timeout(
        &self,
        url: String,
        body: Option<&impl Serialize>,
        timeout: Duration,
    ) -> Result<Vec<u8>> {
        self.bytes_controlled(url, body, timeout, None)
    }
    fn bytes_controlled(
        &self,
        url: String,
        body: Option<&impl Serialize>,
        timeout: Duration,
        control: Option<&dyn ExecutionControl>,
    ) -> Result<Vec<u8>> {
        let body = body.map(serde_json::to_vec).transpose().map_err(io)?;
        let (tx, rx) = mpsc::sync_channel(1);
        self.sender
            .try_send(Request {
                timeout,
                url,
                body,
                reply: tx,
            })
            .map_err(|_| {
                Error::new(
                    ErrorCode::ResourceExhausted,
                    "RPC dispatch capacity exhausted",
                )
            })?;
        let reply = if let Some(control) = control {
            loop {
                if control.cancelled() {
                    return Err(Error::new(ErrorCode::Cancelled, "metadata RPC cancelled"));
                }
                match rx.recv_timeout(Duration::from_millis(30)) {
                    Ok(reply) => break reply,
                    Err(mpsc::RecvTimeoutError::Timeout) => continue,
                    Err(e) => return Err(io(e)),
                }
            }
        } else {
            rx.recv().map_err(io)?
        };
        let (status, bytes) = reply?;
        if !(200..300).contains(&status) {
            return Err(serde_json::from_slice::<Failure>(&bytes)
                .map(Error::from)
                .unwrap_or_else(|_| io(format!("Worker HTTP {status}: invalid error response"))));
        }
        Ok(bytes)
    }
    pub(crate) fn call<T: DeserializeOwned>(
        &self,
        url: String,
        body: Option<&impl Serialize>,
    ) -> Result<T> {
        serde_json::from_slice(&self.bytes(url, body)?)
            .map_err(|error| io(format!("invalid Worker response: {error}")))
    }
    /// Full snapshot validation may exceed a control poll. Keep one request
    /// in flight, with an explicit I/O budget and responsive local cancellation.
    pub(crate) fn call_timed<T: DeserializeOwned>(
        &self,
        url: String,
        body: Option<&impl Serialize>,
        timeout: Duration,
        control: &dyn ExecutionControl,
    ) -> Result<T> {
        serde_json::from_slice(&self.bytes_controlled(url, body, timeout, Some(control))?)
            .map_err(|e| io(format!("invalid Worker metadata response: {e}")))
    }
    pub(crate) fn get<T: DeserializeOwned>(&self, url: String) -> Result<T> {
        self.call(url, None::<&bool>)
    }
}
pub(crate) struct Endpoint {
    pub(crate) savepoint_disposal: bool,
    pub(crate) computed: bool,
    pub(crate) cumulate: bool,
    pub(crate) streaming_relational: bool,
    pub(crate) multi_source: bool,
    pub(crate) relational_time: bool,
    pub(crate) streaming_join: bool,
    pub(crate) sql_changes: bool,
    pub(crate) durable_changes: bool,
    pub(crate) network_changes: bool,
    pub(crate) relational_time_batch: bool,
    pub(crate) batch: bool,
    pub(crate) hash_batch: bool,
    pub(crate) partition_compute: bool,
    pub(crate) sql_batch: bool,
    pub(crate) relational: bool,
    pub(crate) rel_stages: bool,
    pub(crate) rel_parallel: bool,
    pub(crate) rel_broadcast: bool,
    pub(crate) rel_union: bool,
    pub(crate) rel_shared: bool,
    pub(crate) rel_distinct: bool,
    resources: bool,
    pub(crate) url: String,
    pub(crate) info: Info,
    pub(crate) state: String,
    pub(crate) observed_at: u64,
}
#[derive(Default)]
struct ExecutionDeployment {
    batch: Option<(v5::Stage, Option<HashPartitioning>)>,
    durable: Option<v7::Options>,
    partitioned: Option<v9::Spec>,
    relation_stage: Option<(lume_engine::rel_stage::Action, RelBatchLayout)>,
}
pub struct RemoteRuntime {
    pub(crate) http: Http,
    pub(crate) endpoints: Arc<Vec<Mutex<Endpoint>>>,
    pub(crate) coordinator_id: String,
    pub(crate) next: AtomicUsize,
    pub(crate) sequence: AtomicU64,
    pub(crate) correlated: bool,
}
impl RemoteRuntime {
    /// Driver concurrency is bounded independently from SQL operator parallelism.
    /// Every private relation stage still reserves one slot and its full task
    /// budget at admission; this is a ceiling, not a resource reservation.
    pub(crate) fn relational_capacity(
        &self,
        plan: &PhysicalPlan,
        config: &SessionConfig,
        layout: RelBatchLayout,
    ) -> usize {
        self.endpoints
            .iter()
            .map(|e| {
                let e = e.lock().unwrap();
                if e.state != "running"
                    || !e.relational
                    || !(if layout.parallel_distinct() {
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
                    })
                    || !supports_plan(&e, plan)
                {
                    return 0;
                }
                e.info.slots.min(
                    (e.info.memory_bytes
                        / (config.memory_limit_bytes as u64 + crate::protocol::REPORT_RESERVATION))
                        as usize,
                )
            })
            .sum::<usize>()
            .min(32)
    }
    pub(crate) fn partition_capacity(&self, plan: &PhysicalPlan, config: &SessionConfig) -> usize {
        self.endpoints
            .iter()
            .map(|e| {
                let e = e.lock().unwrap();
                if e.state != "running"
                    || !e.hash_batch
                    || !e.partition_compute
                    || (config.parallelism > 1 && !e.sql_batch)
                    || !supports_plan(&e, plan)
                {
                    return 0;
                }
                e.info.slots.min(
                    (e.info.memory_bytes
                        / (config.memory_limit_bytes as u64 + crate::protocol::REPORT_RESERVATION))
                        as usize,
                )
            })
            .sum()
    }
    pub(crate) fn require_sql_batch(&self, plan: &PhysicalPlan) -> Result<()> {
        if self.endpoints.iter().any(|e| {
            let e = e.lock().unwrap();
            e.sql_batch && supports_plan(&e, plan)
        }) {
            Ok(())
        } else {
            Err(Error::unsupported(
                "SQL parallel batch requires a v10 Worker",
            ))
        }
    }
    pub(crate) fn require_hash(&self, plan: &PhysicalPlan) -> Result<()> {
        if self.endpoints.iter().any(|e| {
            let e = e.lock().unwrap();
            e.hash_batch && supports_plan(&e, plan)
        }) {
            Ok(())
        } else {
            Err(Error::unsupported(
                "no Worker supports this hash batch and its computed columns",
            ))
        }
    }
    pub(crate) fn require_computed(&self, plan: &PhysicalPlan, workers: usize) -> Result<()> {
        if (needs_computed(plan) || plan.contains_cumulate() || plan.is_streaming_relational())
            && self
                .endpoints
                .iter()
                .filter(|e| supports_plan(&e.lock().unwrap(), plan))
                .count()
                < workers
        {
            return Err(Error::unsupported(
                "not enough Workers advertise the required computed-column, CUMULATE or streaming relational capability",
            ));
        }
        Ok(())
    }
    pub fn connect(urls: Vec<String>, coordinator_id: String) -> Result<Self> {
        if urls.is_empty() || urls.len() > 64 {
            return Err(Error::validation("configure 1..64 Worker endpoints"));
        }
        let http = Http::new()?;
        let mut endpoints = Vec::new();
        let mut seen = std::collections::BTreeSet::new();
        let mut correlated = true;
        for url in urls {
            let parsed = reqwest::Url::parse(url.trim_end_matches('/')).map_err(io)?;
            if !matches!(parsed.scheme(), "http" | "https")
                || parsed.path() != "/"
                || parsed.query().is_some()
                || parsed.fragment().is_some()
                || !parsed.username().is_empty()
                || parsed.password().is_some()
            {
                return Err(Error::validation(
                    "Worker endpoint must be an HTTP(S) origin",
                ));
            }
            let url = parsed.as_str().trim_end_matches('/').to_owned();
            let info: Info = http.get(format!("{url}/rpc/v1/info"))?;
            if info.version != VERSION {
                return Err(Error::unsupported("Worker protocol version mismatch"));
            }
            if !seen.insert(info.instance_id.clone()) {
                return Err(Error::validation("duplicate Worker instance"));
            }
            correlated &= http
                .get::<serde_json::Value>(format!("{url}/rpc/v3/info"))
                .is_ok_and(|value| value["version"] == 3);
            let resources = http
                .get::<serde_json::Value>(format!("{url}/rpc/v4/info"))
                .is_ok_and(|v| v["version"] == 4);
            let caps = http
                .get::<serde_json::Value>(format!("{url}/rpc/v5/info"))
                .ok();
            let batch = caps.as_ref().is_some_and(|v| v["version"] == 5);
            let hash_batch = http
                .get::<serde_json::Value>(format!("{url}/rpc/v8/info"))
                .is_ok_and(|v| {
                    v["version"] == 8 && v["hash_partition_sets"] == true && v["hash_version"] == 1
                });
            let partition_compute = http
                .get::<serde_json::Value>(format!("{url}/rpc/v9/info"))
                .is_ok_and(|v| {
                    v["version"] == 9 && v["materialized_batch"] == true && v["split_version"] == 1
                });
            let sql_batch = http
                .get::<serde_json::Value>(format!("{url}/rpc/v10/info"))
                .is_ok_and(|v| {
                    v["version"] == 10
                        && v["sql_batch_parallelism"] == true
                        && v["dag_version"] == 1
                });
            let relational = http
                .get::<serde_json::Value>(format!("{url}/rpc/v11/info"))
                .is_ok_and(|v| {
                    v["version"] == 11
                        && v["relational_batch"] == true
                        && v["plan_wire_version"] == 2
                        && v["checkpoint_payload"] == 6
                });
            let rel_stages = relational
                && http
                    .get::<serde_json::Value>(format!("{url}/rpc/v12/info"))
                    .is_ok_and(|v| {
                        v["version"] == 12
                            && v["relational_stages"] == true
                            && v["dag_version"] == 1
                            && v["artifact_version"] == 1
                    });
            let rel_parallel = relational
                && http
                    .get::<serde_json::Value>(format!("{url}/rpc/v13/info"))
                    .is_ok_and(|v| {
                        v["version"] == 13
                            && v["partitioned_relational_stages"] == true
                            && v["dag_version"] == 2
                            && v["artifact_version"] == 2
                            && v["max_partitions"] == 32
                    });
            let rel_broadcast = relational
                && http
                    .get::<serde_json::Value>(format!("{url}/rpc/v14/info"))
                    .is_ok_and(|v| {
                        v["version"] == 14
                            && v["broadcast_relational_stages"] == true
                            && v["dag_version"] == 3
                            && v["artifact_version"] == 3
                            && v["max_partitions"] == 32
                    });
            let rel_union = http
                .get::<serde_json::Value>(format!("{url}/rpc/v15/info"))
                .is_ok_and(|v| {
                    v["version"] == 15
                        && v["union_relational"] == true
                        && v["plan_wire_version"] == 3
                        && v["checkpoint_payload"] == 7
                        && v["dag_version"] == 4
                        && v["artifact_version"] == 4
                        && v["max_partitions"] == 32
                });
            let rel_shared = http
                .get::<serde_json::Value>(format!("{url}/rpc/v16/info"))
                .is_ok_and(|v| {
                    v["version"] == 16
                        && v["shared_relational"] == true
                        && v["plan_wire_version"] == 4
                        && v["checkpoint_payload"] == 8
                        && v["dag_version"] == 5
                        && v["artifact_version"] == 5
                        && v["cut_version"] == 3
                        && v["max_partitions"] == 32
                });
            let savepoint_disposal = http
                .get::<serde_json::Value>(format!("{url}/rpc/v18/info"))
                .is_ok_and(|v| {
                    v["version"] == 18
                        && v["savepoint_disposal"] == true
                        && v["maintenance_log"] == 1
                });
            let rel_distinct = http
                .get::<serde_json::Value>(format!("{url}/rpc/v17/info"))
                .is_ok_and(|v| {
                    v["version"] == 17
                        && v["parallel_distinct"] == true
                        && v["dag_version"] == 6
                        && v["artifact_version"] == 6
                        && v["profile"] == 6
                        && v["max_partitions"] == 32
                        && v["plan_wire_versions"] == serde_json::json!([2, 3, 4])
                        && v["checkpoint_payloads"] == serde_json::json!([6, 7, 8])
                });
            let cumulate = http
                .get::<serde_json::Value>(format!("{url}/rpc/v19/info"))
                .is_ok_and(|v| {
                    v["version"] == 19
                        && v["cumulate_windows"] == true
                        && v["plan_wire_versions"] == serde_json::json!([1, 2, 3, 4, 5])
                });
            let streaming_relational = http
                .get::<serde_json::Value>(format!("{url}/rpc/v20/info"))
                .is_ok_and(|v| {
                    v["version"] == 20
                        && v["streaming_relational"] == true
                        && v["plan_wire_versions"] == serde_json::json!([1, 2, 3, 4, 5, 6])
                        && v["checkpoint_payloads"] == serde_json::json!([4, 5, 6, 7, 8, 9])
                });
            let multi_source = http
                .get::<serde_json::Value>(format!("{url}/rpc/v21/info"))
                .is_ok_and(|v| {
                    v["version"] == 21
                        && v["multi_source_streaming"] == true
                        && v["plan_wire_versions"] == serde_json::json!([6])
                        && v["checkpoint_payloads"] == serde_json::json!([9])
                        && v["max_sources"] == 64
                        && v["frame_limit"] == 262144
                        && v["capacity_bytes"] == 2097152
                });
            let relational_time = http
                .get::<serde_json::Value>(format!("{url}/rpc/v22/info"))
                .is_ok_and(|v| {
                    v["version"] == 22
                        && v["relational_event_time"] == true
                        && v["plan_wire_versions"] == serde_json::json!([7])
                        && v["checkpoint_payloads"] == serde_json::json!([10, 11])
                        && v["data_protocol"] == 21
                });
            let relational_time_batch = http
                .get::<serde_json::Value>(format!("{url}/rpc/v23/info"))
                .is_ok_and(|v| v == serde_json::json!({"version":23,"relational_batch_windows":true,"profile":7,"dag_version":7,"artifact_version":7,"journal_version":11,"plan_wire_versions":[7],"checkpoint_payloads":[11],"max_partitions":32}));
            let streaming_join = http.get::<serde_json::Value>(format!("{url}/rpc/v24/info")).is_ok_and(|v|v==serde_json::json!({"version":24,"incremental_joins":true,"plan_wire_versions":[8],"checkpoint_payloads":[12],"data_protocol":21}));
            let sql_changes = http
                .get::<serde_json::Value>(format!("{url}/rpc/v25/info"))
                .is_ok_and(|v| v == crate::change_wire::capabilities());
            let durable_changes = http
                .get::<serde_json::Value>(format!("{url}/rpc/v26/info"))
                .is_ok_and(|v| v == crate::change_wire::durable_capabilities());
            let network_changes = http
                .get::<serde_json::Value>(format!("{url}/rpc/v27/info"))
                .is_ok_and(|v| v == crate::change_wire::network_capabilities());
            let computed = batch && caps.as_ref().is_some_and(|v| v["computed_columns"] == true);
            endpoints.push(Mutex::new(Endpoint {
                savepoint_disposal,
                cumulate,
                streaming_relational,
                multi_source,
                relational_time,
                streaming_join,
                sql_changes,
                durable_changes,
                network_changes,
                relational_time_batch,
                computed,
                batch,
                hash_batch,
                partition_compute,
                sql_batch,
                relational,
                rel_stages,
                rel_parallel,
                rel_broadcast,
                rel_union,
                rel_shared,
                rel_distinct,
                resources,
                url,
                info,
                state: "running".into(),
                observed_at: timestamp(),
            }));
        }
        let endpoints = Arc::new(endpoints);
        let weak = Arc::downgrade(&endpoints);
        let heartbeat = http.clone();
        std::thread::Builder::new()
            .name("lume-worker-heartbeat".into())
            .spawn(move || {
                loop {
                    std::thread::sleep(Duration::from_secs(1));
                    let Some(endpoints) = weak.upgrade() else {
                        break;
                    };
                    for endpoint in endpoints.iter() {
                        let (url, instance) = {
                            let e = endpoint.lock().unwrap();
                            (e.url.clone(), e.info.instance_id.clone())
                        };
                        let result = heartbeat.get::<Info>(format!("{url}/rpc/v1/info"));
                        let mut endpoint = endpoint.lock().unwrap();
                        if endpoint.info.instance_id != instance {
                            continue; // A restart refresh already installed a newer incarnation.
                        }
                        match result {
                            Ok(info)
                                if info.version == VERSION
                                    && info.instance_id == endpoint.info.instance_id =>
                            {
                                endpoint.info = info;
                                endpoint.state = "running".into();
                                endpoint.observed_at = timestamp();
                            }
                            Ok(_) => endpoint.state = "instance_changed".into(),
                            Err(_) => endpoint.state = "unreachable".into(),
                        }
                    }
                }
            })
            .map_err(io)?;
        Ok(Self {
            http,
            endpoints,
            coordinator_id,
            next: AtomicUsize::new(0),
            sequence: AtomicU64::new(1),
            correlated,
        })
    }
    pub(crate) fn update(&self, index: usize, info: Info) -> Result<()> {
        let mut endpoint = self.endpoints[index].lock().unwrap();
        if info.version != VERSION || info.instance_id != endpoint.info.instance_id {
            return Err(Error::new(
                ErrorCode::Conflict,
                "Worker instance changed; refusing stale attempt",
            ));
        }
        endpoint.info = info;
        endpoint.state = "running".into();
        endpoint.observed_at = timestamp();
        Ok(())
    }
    pub(crate) fn failed(&self, index: usize) {
        self.endpoints[index].lock().unwrap().state = "unreachable".into();
    }
    pub(crate) fn report_resources(
        &self,
        index: usize,
        attempt: &str,
        identity: &Identity,
        observer: &mut dyn ExecutionObserver,
    ) {
        if self.endpoints[index].lock().unwrap().relational
            && let Ok(r) = self.http.call::<v11::Resources>(
                self.url(index, &format!("/tasks/{attempt}/resources"))
                    .replace("/rpc/v1/", "/rpc/v11/"),
                Some(identity),
            )
            && r.version == 11
            && r.joins.len() <= 256
        {
            for progress in r.joins {
                observer.join_progress(&progress.into());
            }
        }
        if self.endpoints[index].lock().unwrap().batch {
            if let Ok(r) = self.http.call::<v5::Resources>(
                self.url(index, &format!("/tasks/{attempt}/resources"))
                    .replace("/rpc/v1/", "/rpc/v5/"),
                Some(identity),
            ) && r.version == 5
            {
                if let Some(sort) = r.sort {
                    observer.sort_progress(&sort.into());
                }
                if let Some(shuffle) = r.shuffle {
                    observer.shuffle_progress(&shuffle.into());
                }
            }
            return;
        }
        if !self.endpoints[index].lock().unwrap().resources {
            return;
        }
        if let Ok(resources) = self.http.call::<v4::Resources>(
            self.url(index, &format!("/tasks/{attempt}/resources"))
                .replace("/rpc/v1/", "/rpc/v4/"),
            Some(identity),
        ) && resources.version == 4
            && let Some(sort) = resources.sort
        {
            observer.sort_progress(&sort.into());
        }
    }
    pub(crate) fn classify_attempt_error(
        &self,
        index: usize,
        expected: &str,
        error: Error,
    ) -> Error {
        // A new process at an old address rejects the old identity with Conflict.
        // Verify its incarnation before classifying that as a lost Worker;
        // ownership, forged ACK and other conflicts remain non-retryable.
        if error.code == ErrorCode::Conflict
            && self
                .http
                .get::<Info>(self.url(index, "/info"))
                .is_ok_and(|info| info.version == VERSION && info.instance_id != expected)
        {
            return Error::new(
                ErrorCode::Io,
                format!("Worker incarnation {expected} was lost: {error}"),
            );
        }
        error
    }
    /// Only new executions use refreshed incarnations. Existing deployments keep
    /// their original instance/Attempt bindings and cannot become replacement tasks.
    pub(crate) fn refresh_for_restart(&self) {
        let mut seen = std::collections::BTreeSet::new();
        for endpoint in self.endpoints.iter() {
            let url = endpoint.lock().unwrap().url.clone();
            let info = self.http.get::<Info>(format!("{url}/rpc/v1/info"));
            let modern = self
                .http
                .get::<serde_json::Value>(format!("{url}/rpc/v3/info"))
                .is_ok_and(|v| {
                    v["version"] == 3
                        && v["frame_limit"] == 256 * 1024
                        && v["capacity_bytes"] == 2 * 1024 * 1024
                });
            let resources = self
                .http
                .get::<serde_json::Value>(format!("{url}/rpc/v4/info"))
                .is_ok_and(|v| v["version"] == 4);
            let caps = self
                .http
                .get::<serde_json::Value>(format!("{url}/rpc/v5/info"))
                .ok();
            let batch = caps.as_ref().is_some_and(|v| v["version"] == 5);
            let hash_batch = self
                .http
                .get::<serde_json::Value>(format!("{url}/rpc/v8/info"))
                .is_ok_and(|v| {
                    v["version"] == 8 && v["hash_partition_sets"] == true && v["hash_version"] == 1
                });
            let partition_compute = self
                .http
                .get::<serde_json::Value>(format!("{url}/rpc/v9/info"))
                .is_ok_and(|v| {
                    v["version"] == 9 && v["materialized_batch"] == true && v["split_version"] == 1
                });
            let sql_batch = self
                .http
                .get::<serde_json::Value>(format!("{url}/rpc/v10/info"))
                .is_ok_and(|v| {
                    v["version"] == 10
                        && v["sql_batch_parallelism"] == true
                        && v["dag_version"] == 1
                });
            let relational = self
                .http
                .get::<serde_json::Value>(format!("{url}/rpc/v11/info"))
                .is_ok_and(|v| {
                    v["version"] == 11
                        && v["relational_batch"] == true
                        && v["plan_wire_version"] == 2
                        && v["checkpoint_payload"] == 6
                });
            let rel_stages = relational
                && self
                    .http
                    .get::<serde_json::Value>(format!("{url}/rpc/v12/info"))
                    .is_ok_and(|v| {
                        v["version"] == 12
                            && v["relational_stages"] == true
                            && v["dag_version"] == 1
                            && v["artifact_version"] == 1
                    });
            let rel_parallel = relational
                && self
                    .http
                    .get::<serde_json::Value>(format!("{url}/rpc/v13/info"))
                    .is_ok_and(|v| {
                        v["version"] == 13
                            && v["partitioned_relational_stages"] == true
                            && v["dag_version"] == 2
                            && v["artifact_version"] == 2
                            && v["max_partitions"] == 32
                    });
            let rel_broadcast = relational
                && self
                    .http
                    .get::<serde_json::Value>(format!("{url}/rpc/v14/info"))
                    .is_ok_and(|v| {
                        v["version"] == 14
                            && v["broadcast_relational_stages"] == true
                            && v["dag_version"] == 3
                            && v["artifact_version"] == 3
                            && v["max_partitions"] == 32
                    });
            let rel_union = self
                .http
                .get::<serde_json::Value>(format!("{url}/rpc/v15/info"))
                .is_ok_and(|v| {
                    v["version"] == 15
                        && v["union_relational"] == true
                        && v["plan_wire_version"] == 3
                        && v["checkpoint_payload"] == 7
                        && v["dag_version"] == 4
                        && v["artifact_version"] == 4
                        && v["max_partitions"] == 32
                });
            let rel_shared = self
                .http
                .get::<serde_json::Value>(format!("{url}/rpc/v16/info"))
                .is_ok_and(|v| {
                    v["version"] == 16
                        && v["shared_relational"] == true
                        && v["plan_wire_version"] == 4
                        && v["checkpoint_payload"] == 8
                        && v["dag_version"] == 5
                        && v["artifact_version"] == 5
                        && v["cut_version"] == 3
                        && v["max_partitions"] == 32
                });
            let savepoint_disposal = self
                .http
                .get::<serde_json::Value>(format!("{url}/rpc/v18/info"))
                .is_ok_and(|v| {
                    v["version"] == 18
                        && v["savepoint_disposal"] == true
                        && v["maintenance_log"] == 1
                });
            let rel_distinct = self
                .http
                .get::<serde_json::Value>(format!("{url}/rpc/v17/info"))
                .is_ok_and(|v| {
                    v["version"] == 17
                        && v["parallel_distinct"] == true
                        && v["dag_version"] == 6
                        && v["artifact_version"] == 6
                        && v["profile"] == 6
                        && v["max_partitions"] == 32
                        && v["plan_wire_versions"] == serde_json::json!([2, 3, 4])
                        && v["checkpoint_payloads"] == serde_json::json!([6, 7, 8])
                });
            let cumulate = self
                .http
                .get::<serde_json::Value>(format!("{url}/rpc/v19/info"))
                .is_ok_and(|v| {
                    v["version"] == 19
                        && v["cumulate_windows"] == true
                        && v["plan_wire_versions"] == serde_json::json!([1, 2, 3, 4, 5])
                });
            let streaming_relational = self
                .http
                .get::<serde_json::Value>(format!("{url}/rpc/v20/info"))
                .is_ok_and(|v| {
                    v["version"] == 20
                        && v["streaming_relational"] == true
                        && v["plan_wire_versions"] == serde_json::json!([1, 2, 3, 4, 5, 6])
                        && v["checkpoint_payloads"] == serde_json::json!([4, 5, 6, 7, 8, 9])
                });
            let multi_source = self
                .http
                .get::<serde_json::Value>(format!("{url}/rpc/v21/info"))
                .is_ok_and(|v| {
                    v["version"] == 21
                        && v["multi_source_streaming"] == true
                        && v["plan_wire_versions"] == serde_json::json!([6])
                        && v["checkpoint_payloads"] == serde_json::json!([9])
                        && v["max_sources"] == 64
                        && v["frame_limit"] == 262144
                        && v["capacity_bytes"] == 2097152
                });
            let relational_time = self
                .http
                .get::<serde_json::Value>(format!("{url}/rpc/v22/info"))
                .is_ok_and(|v| {
                    v["version"] == 22
                        && v["relational_event_time"] == true
                        && v["plan_wire_versions"] == serde_json::json!([7])
                        && v["checkpoint_payloads"] == serde_json::json!([10, 11])
                        && v["data_protocol"] == 21
                });
            let relational_time_batch = self
                .http
                .get::<serde_json::Value>(format!("{url}/rpc/v23/info"))
                .is_ok_and(|v| v == serde_json::json!({"version":23,"relational_batch_windows":true,"profile":7,"dag_version":7,"artifact_version":7,"journal_version":11,"plan_wire_versions":[7],"checkpoint_payloads":[11],"max_partitions":32}));
            let streaming_join = self.http.get::<serde_json::Value>(format!("{url}/rpc/v24/info")).is_ok_and(|v|v==serde_json::json!({"version":24,"incremental_joins":true,"plan_wire_versions":[8],"checkpoint_payloads":[12],"data_protocol":21}));
            let sql_changes = self
                .http
                .get::<serde_json::Value>(format!("{url}/rpc/v25/info"))
                .is_ok_and(|v| v == crate::change_wire::capabilities());
            let durable_changes = self
                .http
                .get::<serde_json::Value>(format!("{url}/rpc/v26/info"))
                .is_ok_and(|v| v == crate::change_wire::durable_capabilities());
            let network_changes = self
                .http
                .get::<serde_json::Value>(format!("{url}/rpc/v27/info"))
                .is_ok_and(|v| v == crate::change_wire::network_capabilities());
            let computed = batch && caps.as_ref().is_some_and(|v| v["computed_columns"] == true);
            let mut e = endpoint.lock().unwrap();
            match info {
                Ok(info)
                    if info.version == VERSION
                        && modern
                        && seen.insert(info.instance_id.clone()) =>
                {
                    e.info = info;
                    e.resources = resources;
                    e.batch = batch;
                    e.hash_batch = hash_batch;
                    e.partition_compute = partition_compute;
                    e.sql_batch = sql_batch;
                    e.relational = relational;
                    e.rel_stages = rel_stages;
                    e.rel_parallel = rel_parallel;
                    e.rel_broadcast = rel_broadcast;
                    e.rel_union = rel_union;
                    e.rel_shared = rel_shared;
                    e.rel_distinct = rel_distinct;
                    e.savepoint_disposal = savepoint_disposal;
                    e.computed = computed;
                    e.cumulate = cumulate;
                    e.streaming_relational = streaming_relational;
                    e.multi_source = multi_source;
                    e.relational_time = relational_time;
                    e.streaming_join = streaming_join;
                    e.sql_changes = sql_changes;
                    e.durable_changes = durable_changes;
                    e.network_changes = network_changes;
                    e.relational_time_batch = relational_time_batch;
                    e.state = "running".into();
                    e.observed_at = timestamp();
                }
                Ok(_) => e.state = "incompatible".into(),
                Err(_) => e.state = "unreachable".into(),
            }
        }
    }
    pub(crate) fn restart_cut(
        &self,
        context: &ExecutionContext,
        control: &dyn ExecutionControl,
    ) -> Result<String> {
        let until = Instant::now() + Duration::from_millis(LEASE_MS + 2000);
        let location = loop {
            if control.cancelled() {
                return Err(Error::new(ErrorCode::Cancelled, "restart cancelled"));
            }
            match lume_engine::LocalRuntime.restart_checkpoint(context, control) {
                Err(error) if error.code == ErrorCode::Conflict && Instant::now() < until => {
                    std::thread::sleep(Duration::from_millis(20))
                }
                result => break result?,
            }
        };
        self.refresh_for_restart();
        Ok(location)
    }
    pub(crate) fn url(&self, index: usize, path: &str) -> String {
        format!("{}/rpc/v1{path}", self.endpoints[index].lock().unwrap().url)
    }
    fn exchange_control(
        &self,
        index: usize,
        attempt: &str,
        request: &Exchange,
        command: Option<&v3::Command>,
    ) -> Result<(Receipt, Vec<(u64, v3::Snapshot)>)> {
        if self.correlated {
            let receipt: v3::Receipt<serde_json::Value> = self.http.call(
                self.url(index, &format!("/tasks/{attempt}/exchange"))
                    .replace("/rpc/v1/", "/rpc/v3/"),
                Some(&v3::Control {
                    request: request.clone(),
                    command: command.cloned(),
                }),
            )?;
            Ok((receipt.receipt, receipt.correlations))
        } else {
            Ok((
                self.http.call(
                    self.url(index, &format!("/tasks/{attempt}/exchange")),
                    Some(request),
                )?,
                vec![],
            ))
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
        self.run_inner(
            plan,
            config,
            context,
            control,
            observer,
            ExecutionDeployment::default(),
        )
    }
    pub(crate) fn run_stage(
        &self,
        plan: &PhysicalPlan,
        config: &SessionConfig,
        context: &ExecutionContext,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
        stage: (v5::Stage, Option<HashPartitioning>),
    ) -> Result<ExecutionResult> {
        self.run_inner(
            plan,
            config,
            context,
            control,
            observer,
            ExecutionDeployment {
                batch: Some(stage),
                durable: None,
                partitioned: None,
                relation_stage: None,
            },
        )
    }
    pub(crate) fn run_partitioned(
        &self,
        plan: &PhysicalPlan,
        config: &SessionConfig,
        context: &ExecutionContext,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
        spec: v9::Spec,
    ) -> Result<ExecutionResult> {
        self.run_inner(
            plan,
            config,
            context,
            control,
            observer,
            ExecutionDeployment {
                batch: Some((
                    v5::Stage::Consume {
                        producer: spec.producer.clone(),
                    },
                    Some(
                        spec.hash
                            .decode(&lume_engine::shuffle::source_schema(plan))?,
                    ),
                )),
                partitioned: Some(spec),
                relation_stage: None,
                durable: None,
            },
        )
    }
    pub(crate) fn run_relation(
        &self,
        plan: &PhysicalPlan,
        config: &SessionConfig,
        context: &ExecutionContext,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
        action: (lume_engine::rel_stage::Action, RelBatchLayout),
    ) -> Result<ExecutionResult> {
        self.run_inner(
            plan,
            config,
            context,
            control,
            observer,
            ExecutionDeployment {
                relation_stage: Some(action),
                ..Default::default()
            },
        )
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
        self.run_inner(
            plan,
            config,
            context,
            control,
            observer,
            ExecutionDeployment {
                batch: None,
                durable: Some(options),
                partitioned: None,
                relation_stage: None,
            },
        )
    }
    fn run_inner(
        &self,
        plan: &PhysicalPlan,
        config: &SessionConfig,
        context: &ExecutionContext,
        control: &dyn ExecutionControl,
        observer: &mut dyn ExecutionObserver,
        deployment: ExecutionDeployment,
    ) -> Result<ExecutionResult> {
        let ExecutionDeployment {
            batch,
            durable,
            partitioned,
            relation_stage,
        } = deployment;
        if control.cancelled() {
            return Err(Error::new(
                ErrorCode::Cancelled,
                "cancelled before Worker deployment",
            ));
        }
        let (plan, config, context) = normalize(plan, config, context)?;
        if plan.is_streaming_changes() {
            if batch.is_some() || partitioned.is_some() || relation_stage.is_some() {
                return Err(Error::unsupported(
                    "Plan9 requires whole-plan Worker25 admission",
                ));
            }
            if let Some(options) = &durable {
                lume_engine::LocalRuntime.validate_change_task_deployment(
                    &plan,
                    &config,
                    &context,
                    &options.decode()?,
                )?;
            } else {
                lume_engine::LocalRuntime
                    .validate_change_task_submission(&plan, &config, &context)?;
            }
        }
        let relational = matches!(plan.source, SourcePlan::Relational(_));
        let relation_layout = relation_stage
            .as_ref()
            .map_or(RelBatchLayout::Hash, |(_, l)| *l);
        if relational {
            if relation_stage.is_some() {
                lume_engine::rel_stage::validate_layout(&plan, &config, relation_layout)?;
            } else {
                self.validate_execution(&plan, &config)?;
            }
            if batch.is_some()
                || (durable.is_some() && !plan.is_streaming_relational())
                || partitioned.is_some()
            {
                return Err(Error::unsupported(
                    "relational plan cannot use a legacy batch/durable deployment",
                ));
            }
        }
        let wire_plan = lume_engine::plan_wire::Plan::encode(&plan)?;
        self.require_computed(&plan, 1)?;
        let start = self.next.fetch_add(1, Ordering::Relaxed) % self.endpoints.len();
        let sequence = self.sequence.fetch_add(1, Ordering::Relaxed);
        let attempt_id = if context.job_id.is_empty() {
            format!("attempt-{}-{}", self.coordinator_id, sequence)
        } else {
            format!("{}-{}-a{sequence}", context.job_id, self.coordinator_id)
        };
        let mut selected = None;
        let admission_deadline = Instant::now() + Duration::from_secs(8);
        let mut intents = std::collections::BTreeSet::new();
        loop {
            if control.cancelled() {
                return Err(Error::new(
                    ErrorCode::Cancelled,
                    "cancelled while waiting for Worker admission",
                ));
            }
            for offset in 0..self.endpoints.len() {
                let index = (start + offset) % self.endpoints.len();
                let unavailable = {
                    let e = self.endpoints[index].lock().unwrap();
                    e.state != "running"
                        || plan.is_streaming_changes() && durable.is_some() && !e.durable_changes
                        || relational && !plan.is_streaming_changes() && !e.relational
                        || plan.contains_shared()
                            && !relation_layout.parallel_distinct()
                            && !e.rel_shared
                        || !plan.is_streaming_changes()
                            && plan.contains_union()
                            && !plan.contains_shared()
                            && !relation_layout.parallel_distinct()
                            && !e.rel_union
                        || relation_stage.is_some()
                            && !(if plan.window.is_some() {
                                e.relational_time_batch
                            } else if relation_layout.parallel_distinct() {
                                e.rel_distinct
                            } else if plan.contains_shared() {
                                e.rel_shared
                            } else if plan.contains_union() {
                                e.rel_union
                            } else if relation_layout.is_broadcast() {
                                e.rel_broadcast
                            } else if config.parallelism == 1 {
                                e.rel_stages
                            } else {
                                e.rel_parallel
                            })
                        || (config.parallelism > 1 && relation_stage.is_none() && !e.sql_batch)
                        || partitioned.is_some() && !e.partition_compute
                        || batch.is_some() && !e.batch
                        || batch.as_ref().is_some_and(|(_, hash)| hash.is_some()) && !e.hash_batch
                        || !supports_plan(&e, &plan)
                };
                if unavailable {
                    continue;
                }
                let instance = self.endpoints[index]
                    .lock()
                    .unwrap()
                    .info
                    .instance_id
                    .clone();
                let mut task_config = config.clone();
                if config.parallelism > 1 {
                    task_config.parallelism = 1;
                }
                let deployment = Deployment {
                    version: VERSION,
                    worker_instance: instance,
                    coordinator_id: self.coordinator_id.clone(),
                    attempt_id: attempt_id.clone(),
                    job_id: if context.job_id.is_empty() {
                        attempt_id.clone()
                    } else {
                        context.job_id.clone()
                    },
                    plan: match &wire_plan {
                        lume_engine::plan_wire::Plan::V1(p) => p.as_ref().clone(),
                        lume_engine::plan_wire::Plan::V2(p) => p.kernel.clone(),
                        lume_engine::plan_wire::Plan::V3(p) => p.kernel.clone(),
                        lume_engine::plan_wire::Plan::V4(p) => p.kernel.plan.kernel().clone(),
                        lume_engine::plan_wire::Plan::V5(p) => p.kernel.clone(),
                        lume_engine::plan_wire::Plan::V6(p) => p.kernel.clone(),
                        lume_engine::plan_wire::Plan::V7(p) => p.kernel.clone(),
                        lume_engine::plan_wire::Plan::V8(p) => p.kernel.clone(),
                        lume_engine::plan_wire::Plan::V9(p) => p.kernel.clone(),
                    },
                    config: (&task_config).into(),
                    state: (&config.state).into(),
                    checkpoint_root: context
                        .checkpoint_root
                        .as_deref()
                        .map(absolute)
                        .transpose()?,
                    restore_from: context.restore_from.as_deref().map(absolute).transpose()?,
                    sql: context.sql.clone(),
                    checkpoint_retain: context.retention.periodic.get(),
                };
                if intents.insert((index, deployment.worker_instance.clone())) {
                    observer.deployment_requested(&DeploymentIntent {
                        endpoint: self.endpoints[index].lock().unwrap().url.clone(),
                        worker_instance: deployment.worker_instance.clone(),
                        coordinator_id: deployment.coordinator_id.clone(),
                        attempt_id: deployment.attempt_id.clone(),
                    })?;
                }
                let deadline = Instant::now() + Duration::from_millis(LEASE_MS + 1000);
                loop {
                    let admitted = if matches!(wire_plan, lume_engine::plan_wire::Plan::V9(_))
                        && durable.is_some()
                    {
                        self.http.call::<Info>(
                            self.url(index, "/tasks/deploy")
                                .replace("/rpc/v1/", "/rpc/v26/"),
                            Some(&crate::change_wire::DurableDeployment {
                                version: 26,
                                base: v17::Base::from_base(&deployment, wire_plan.clone()),
                                options: durable.clone().unwrap(),
                            }),
                        )
                    } else if matches!(wire_plan, lume_engine::plan_wire::Plan::V9(_)) {
                        self.http.call::<Info>(
                            self.url(index, "/tasks/deploy")
                                .replace("/rpc/v1/", "/rpc/v25/"),
                            Some(&crate::change_wire::Deployment {
                                version: crate::change_wire::VERSION,
                                base: v17::Base::from_base(&deployment, wire_plan.clone()),
                            }),
                        )
                    } else if matches!(wire_plan, lume_engine::plan_wire::Plan::V8(_)) {
                        self.http.call::<Info>(
                            self.url(index, "/tasks/deploy")
                                .replace("/rpc/v1/", "/rpc/v24/"),
                            Some(&crate::rel_time_wire::Deployment::<()> {
                                version: 24,
                                base: v17::Base::from_base(&deployment, wire_plan.clone()),
                                stage: None,
                                options: durable.clone(),
                            }),
                        )
                    } else if let Some((action, _)) = &relation_stage
                        && matches!(wire_plan, lume_engine::plan_wire::Plan::V7(_))
                    {
                        self.http.call::<Info>(
                            self.url(index, "/tasks/deploy")
                                .replace("/rpc/v1/", "/rpc/v23/"),
                            Some(&crate::rel_time_wire::BatchDeployment {
                                version: 23,
                                profile: 7,
                                base: v17::Base::from_base(&deployment, wire_plan.clone()),
                                parallelism: config.parallelism as u16,
                                layout: if relation_layout.is_broadcast() {
                                    v17::Layout::Broadcast
                                } else {
                                    v17::Layout::Hash
                                },
                                parallel_distinct: relation_layout.parallel_distinct(),
                                action: action.clone(),
                            }),
                        )
                    } else if matches!(wire_plan, lume_engine::plan_wire::Plan::V7(_)) {
                        self.http.call::<Info>(
                            self.url(index, "/tasks/deploy")
                                .replace("/rpc/v1/", "/rpc/v22/"),
                            Some(&crate::rel_time_wire::Deployment::<()> {
                                version: 22,
                                base: v17::Base::from_base(&deployment, wire_plan.clone()),
                                stage: None,
                                options: durable.clone(),
                            }),
                        )
                    } else if matches!(wire_plan, lume_engine::plan_wire::Plan::V6(_)) {
                        self.http.call::<Info>(
                            self.url(index, "/tasks/deploy")
                                .replace("/rpc/v1/", "/rpc/v20/"),
                            Some(&v20::Deployment {
                                version: 20,
                                base: v17::Base::from_base(&deployment, wire_plan.clone()),
                                options: durable.clone(),
                            }),
                        )
                    } else if matches!(wire_plan, lume_engine::plan_wire::Plan::V5(_)) {
                        let task = if let Some(spec) = &partitioned {
                            Some(v19::Batch::Partitioned { spec: spec.clone() })
                        } else {
                            batch.as_ref().map(|(stage, hash)| v19::Batch::Legacy {
                                stage: stage.clone(),
                                hash: hash.as_ref().map(Into::into),
                            })
                        };
                        self.http.call::<Info>(
                            self.url(index, "/tasks/deploy")
                                .replace("/rpc/v1/", "/rpc/v19/"),
                            Some(&v19::Deployment::<()> {
                                version: 19,
                                base: v17::Base::from_base(&deployment, wire_plan.clone()),
                                pipeline: None,
                                options: durable.clone(),
                                batch: task,
                                parallelism: config.parallelism as u16,
                            }),
                        )
                    } else if relation_layout.parallel_distinct() {
                        let action = relation_stage
                            .as_ref()
                            .ok_or_else(|| {
                                Error::validation("parallel DISTINCT requires stage deployment")
                            })?
                            .0
                            .clone();
                        self.http.call::<Info>(
                            self.url(index, "/tasks/deploy")
                                .replace("/rpc/v1/", "/rpc/v17/"),
                            Some(&v17::Deployment {
                                version: 17,
                                profile: 6,
                                base: v17::Base::from_base(&deployment, wire_plan.clone()),
                                parallelism: config.parallelism as u16,
                                layout: if relation_layout.is_broadcast() {
                                    v17::Layout::Broadcast
                                } else {
                                    v17::Layout::Hash
                                },
                                action,
                            }),
                        )
                    } else if plan.contains_shared() {
                        self.http.call::<Info>(
                            self.url(index, "/tasks/deploy")
                                .replace("/rpc/v1/", "/rpc/v16/"),
                            Some(&v16::Deployment {
                                version: 16,
                                base: v16::Base::from_base(&deployment, wire_plan.clone()),
                                parallelism: config.parallelism as u16,
                                layout: if relation_layout.is_broadcast() {
                                    v16::Layout::Broadcast
                                } else {
                                    v16::Layout::Hash
                                },
                                action: relation_stage.as_ref().map(|(a, _)| a.clone()),
                            }),
                        )
                    } else if plan.contains_union() {
                        self.http.call::<Info>(
                            self.url(index, "/tasks/deploy")
                                .replace("/rpc/v1/", "/rpc/v15/"),
                            Some(&v15::Deployment {
                                version: 15,
                                base: v15::Base::from_base(&deployment, wire_plan.clone()),
                                parallelism: config.parallelism as u16,
                                layout: if relation_layout.is_broadcast() {
                                    v15::Layout::Broadcast
                                } else {
                                    v15::Layout::Hash
                                },
                                action: relation_stage.as_ref().map(|(a, _)| a.clone()),
                            }),
                        )
                    } else if let Some((action, layout)) = &relation_stage {
                        if *layout == RelBatchLayout::Broadcast {
                            self.http.call::<Info>(
                                self.url(index, "/tasks/deploy")
                                    .replace("/rpc/v1/", "/rpc/v14/"),
                                Some(&v14::Deployment {
                                    version: 14,
                                    base: v11::Deployment::from_base(
                                        &deployment,
                                        wire_plan.clone(),
                                    ),
                                    parallelism: config.parallelism as u16,
                                    layout: v14::Layout::Broadcast,
                                    action: action.clone(),
                                }),
                            )
                        } else if config.parallelism > 1 {
                            self.http.call::<Info>(
                                self.url(index, "/tasks/deploy")
                                    .replace("/rpc/v1/", "/rpc/v13/"),
                                Some(&v13::Deployment {
                                    version: 13,
                                    base: v11::Deployment::from_base(
                                        &deployment,
                                        wire_plan.clone(),
                                    ),
                                    parallelism: config.parallelism as u16,
                                    action: action.clone(),
                                }),
                            )
                        } else {
                            self.http.call::<Info>(
                                self.url(index, "/tasks/deploy")
                                    .replace("/rpc/v1/", "/rpc/v12/"),
                                Some(&v12::Deployment {
                                    version: 12,
                                    base: v11::Deployment::from_base(
                                        &deployment,
                                        wire_plan.clone(),
                                    ),
                                    action: action.clone(),
                                }),
                            )
                        }
                    } else if relational {
                        self.http.call::<Info>(
                            self.url(index, "/tasks/deploy")
                                .replace("/rpc/v1/", "/rpc/v11/"),
                            Some(&v11::Deployment::from_base(&deployment, wire_plan.clone())),
                        )
                    } else if config.parallelism > 1 {
                        let stage = if let Some(spec) = &partitioned {
                            v10::Stage::Compute { spec: spec.clone() }
                        } else {
                            match &batch {
                                Some((v5::Stage::Produce, Some(hash))) => {
                                    v10::Stage::Produce { hash: hash.into() }
                                }
                                Some((v5::Stage::RestoreFinal, _)) => v10::Stage::RestoreFinal,
                                _ => {
                                    return Err(Error::unsupported(
                                        "parallel SQL requires the materialized batch deployment protocol",
                                    ));
                                }
                            }
                        };
                        self.http.call::<Info>(
                            self.url(index, "/tasks/deploy")
                                .replace("/rpc/v1/", "/rpc/v10/"),
                            Some(&v10::Deployment {
                                version: 10,
                                base: deployment.clone(),
                                parallelism: config.parallelism as u16,
                                stage,
                            }),
                        )
                    } else if let Some(spec) = &partitioned {
                        self.http.call::<Info>(
                            self.url(index, "/tasks/deploy")
                                .replace("/rpc/v1/", "/rpc/v9/"),
                            Some(&v9::Deployment {
                                version: 9,
                                base: deployment.clone(),
                                spec: spec.clone(),
                            }),
                        )
                    } else if let Some(options) = &durable {
                        self.http.call::<Info>(
                            self.url(index, "/tasks/deploy")
                                .replace("/rpc/v1/", "/rpc/v7/"),
                            Some(&v7::Deployment::<()>::Whole {
                                base: Box::new(deployment.clone()),
                                options: options.clone(),
                            }),
                        )
                    } else if let Some((stage, Some(hash))) = &batch {
                        self.http.call::<Info>(
                            self.url(index, "/tasks/deploy")
                                .replace("/rpc/v1/", "/rpc/v8/"),
                            Some(&v8::Deployment {
                                version: 8,
                                base: deployment.clone(),
                                stage: stage.clone(),
                                hash: hash.into(),
                            }),
                        )
                    } else if let Some((stage, None)) = &batch {
                        self.http.call::<Info>(
                            self.url(index, "/tasks/deploy")
                                .replace("/rpc/v1/", "/rpc/v5/"),
                            Some(&v5::Deployment {
                                version: 5,
                                base: deployment.clone(),
                                stage: stage.clone(),
                            }),
                        )
                    } else {
                        self.http
                            .call::<Info>(self.url(index, "/tasks/deploy"), Some(&deployment))
                    };
                    match admitted {
                        Ok(info) => {
                            self.update(index, info)?;
                            selected = Some((index, deployment.worker_instance));
                            break;
                        }
                        // Rejection proves no admission, so another Worker may be tried.
                        Err(error) if error.code == ErrorCode::ResourceExhausted => break,
                        Err(error) if error.code == ErrorCode::Io && Instant::now() < deadline => {
                            std::thread::sleep(Duration::from_millis(100));
                        }
                        Err(error) => {
                            self.failed(index);
                            return Err(self.classify_attempt_error(
                                index,
                                &deployment.worker_instance,
                                error,
                            ));
                        }
                    }
                }
                if selected.is_some() {
                    break;
                }
            }
            // Only explicit admission rejection may wait/retry on other Workers.
            // An ambiguous request remains bound to the same Worker above. The same
            // attempt and persisted intent are reused; task execution failures below
            // never enter this resource-contention loop.
            if selected.is_some()
                || relation_stage.is_none()
                || Instant::now() >= admission_deadline
            {
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        let (index, instance) = selected.ok_or_else(|| {
            Error::new(
                ErrorCode::ResourceExhausted,
                "all configured Workers rejected resource admission",
            )
        })?;
        let identity = Identity {
            worker_instance: instance,
            coordinator_id: self.coordinator_id.clone(),
        };
        if let Some((stage, _)) = &batch {
            observer.task_deployed(&TaskPlacement {
                task_id: None,
                role: stage.role(),
                worker_id: identity.worker_instance.clone(),
                attempt_id: attempt_id.clone(),
                process_id: self.endpoints[index].lock().unwrap().info.process_id,
            });
        }
        let mut ack = 0;
        let mut command_id = 0;
        let mut command: Option<v3::Command> = None;
        let mut callback_error = None;
        let mut last_contact = Instant::now();
        let mut last_resources: Option<Instant> = None;
        loop {
            if command.is_none()
                && !control.cancelled()
                && let Some(snapshot) = control.snapshot_command()
            {
                command_id += 1;
                command = Some(v3::Command {
                    id: command_id,
                    snapshot: (&snapshot).into(),
                });
            }
            let request = Exchange {
                identity: identity.clone(),
                ack,
                cancel: control.cancelled(),
                command: if self.correlated {
                    None
                } else {
                    command.as_ref().map(|command| Command {
                        id: command.id,
                        kind: command.snapshot.kind.clone(),
                    })
                },
                callback_error: callback_error.clone(),
            };
            let (receipt, correlations) =
                match self.exchange_control(index, &attempt_id, &request, command.as_ref()) {
                    Ok(receipt) => receipt,
                    Err(error)
                        if error.code == ErrorCode::Io
                            && last_contact.elapsed() < Duration::from_millis(LEASE_MS + 1000) =>
                    {
                        std::thread::sleep(Duration::from_millis(100));
                        continue;
                    }
                    Err(error) => {
                        self.failed(index);
                        return Err(self.classify_attempt_error(
                            index,
                            &identity.worker_instance,
                            error,
                        ));
                    }
                };
            self.update(index, receipt.info)?;
            last_contact = Instant::now();
            callback_error = None;
            if last_resources.is_none_or(|t| t.elapsed() >= Duration::from_millis(250))
                || receipt
                    .events
                    .iter()
                    .any(|f| matches!(f.event, Event::Finished(_) | Event::Failed(_)))
            {
                self.report_resources(index, &attempt_id, &identity, observer);
                if batch.as_ref().is_some_and(|(_, hash)| hash.is_some())
                    && let Ok(r) = self.http.call::<v8::Resources>(
                        self.url(index, &format!("/tasks/{attempt_id}/resources"))
                            .replace("/rpc/v1/", "/rpc/v8/"),
                        Some(&identity),
                    )
                    && r.version == 8
                    && let Some(progress) = r.hash_shuffle
                {
                    observer.hash_shuffle_progress(&progress.decode()?);
                }
                last_resources = Some(Instant::now());
            }
            if command
                .as_ref()
                .is_some_and(|command| receipt.command_ack == command.id)
            {
                command = None;
            }
            for frame in receipt.events {
                if frame.sequence <= ack {
                    continue;
                }
                if frame.sequence != ack + 1 {
                    return Err(io("Worker event sequence gap"));
                }
                for (sequence, snapshot) in &correlations {
                    if *sequence == frame.sequence {
                        observer.snapshot_started(&snapshot.decode()?);
                    }
                }
                let mut finished = None;
                let callback = match frame.event {
                    Event::Started => {
                        if let Some(handle) =
                            self.maintenance_for_context(index, &attempt_id, &identity, &context)
                        {
                            observer.checkpoint_maintenance(handle);
                        }
                        observer.deployment(&TaskPlacement {
                            task_id: None,
                            role: if durable.as_ref().is_some_and(|o| o.reconcile_only) {
                                TaskRole::Compute
                            } else {
                                batch
                                    .as_ref()
                                    .map_or(TaskRole::Whole, |(stage, _)| stage.role())
                            },
                            worker_id: identity.worker_instance.clone(),
                            attempt_id: attempt_id.clone(),
                            process_id: self.endpoints[index].lock().unwrap().info.process_id,
                        });
                        Ok(())
                    }
                    Event::Changes(changes) => {
                        let changes = changes
                            .into_iter()
                            .map(|(op, row)| {
                                Ok(Change {
                                    op: match op {
                                        0 => RowOp::Insert,
                                        1 => RowOp::UpdateBefore,
                                        2 => RowOp::UpdateAfter,
                                        3 => RowOp::Delete,
                                        _ => return Err(io("unknown Worker row operation")),
                                    },
                                    row: row.into_iter().map(Into::into).collect(),
                                })
                            })
                            .collect::<Result<Vec<_>>>()?;
                        observer.changes(&changes);
                        Ok(())
                    }
                    Event::Metrics(m) => {
                        observer.metrics(&m.into());
                        Ok(())
                    }
                    Event::Checkpoint(p) => {
                        let point = p.decode()?;
                        if let Some(handle) =
                            self.maintenance_handle(index, &attempt_id, &identity, &point.location)
                        {
                            observer.checkpoint_maintenance(handle);
                        }
                        let reported = observer.checkpoint_reported(&point);
                        if plan.is_streaming_changes() {
                            reported
                        } else {
                            reported?;
                            Ok(())
                        }
                    }
                    Event::Cleanup(c) => {
                        observer.checkpoint_cleanup(&c.into());
                        Ok(())
                    }
                    Event::Attempt(a) => {
                        let progress = observer.snapshot_progress(&a.decode()?);
                        if plan.is_streaming_changes() && durable.is_some() {
                            progress
                        } else {
                            progress?;
                            Ok(())
                        }
                    }
                    Event::Decided(p) => observer.checkpoint_decided(&p.decode()?),
                    Event::ExternalReady(p) => observer.checkpoint_external_ready(&p.decode()?),
                    Event::Committed(p) => observer.checkpoint_committed(&p.decode()?),
                    Event::Restored { rows, metrics } => {
                        observer.recovery_ready(&decode_rows(rows), &metrics.into())
                    }
                    Event::Finished(output) => {
                        finished = Some(Ok(output.into()));
                        Ok(())
                    }
                    Event::Failed(error) => {
                        finished = Some(Err(error.into()));
                        Ok(())
                    }
                };
                ack = frame.sequence;
                if let Err(error) = callback {
                    callback_error = Some((ack, (&error).into()));
                }
                if let Some(result) = finished {
                    // For blocking stages, retire reporting bytes before the next
                    // stage competes for the same slot/byte budget. Retry only
                    // cleanup ACKs; the immutable terminal fact is already known.
                    let deadline = Instant::now() + Duration::from_millis(LEASE_MS + 1000);
                    loop {
                        match self.exchange_control(
                            index,
                            &attempt_id,
                            &Exchange {
                                identity: identity.clone(),
                                ack,
                                cancel: false,
                                command: None,
                                callback_error: None,
                            },
                            None,
                        ) {
                            Ok((receipt, _)) => {
                                let _ = self.update(index, receipt.info);
                                break;
                            }
                            Err(error)
                                if (batch.is_some() || relational)
                                    && error.code == ErrorCode::Io
                                    && Instant::now() < deadline =>
                            {
                                std::thread::sleep(Duration::from_millis(50))
                            }
                            Err(_) => break,
                        }
                    }
                    return result;
                }
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}
impl ExecutionRuntime for RemoteRuntime {
    fn checkpoint_lineage(&self, location: &str, roots: &[String]) -> Result<String> {
        lume_engine::disposal::lineage(location, roots)
    }
    fn dispose_savepoint(&self, location: &str, key: &str) -> Result<SavepointDisposal> {
        lume_engine::disposal::dispose(location, key)
    }
    fn disposed_savepoints(&self, context: &ExecutionContext) -> Result<Vec<String>> {
        lume_engine::disposal::disposed(context)
    }

    fn validate_execution(&self, plan: &PhysicalPlan, config: &SessionConfig) -> Result<()> {
        if plan.is_streaming_changes() {
            lume_engine::LocalRuntime.validate_execution(plan, config)?;
            if !self.correlated
                || !self.endpoints.iter().any(|e| {
                    let e = e.lock().unwrap();
                    e.state == "running" && supports_plan(&e, plan)
                })
            {
                return Err(Error::unsupported(
                    "SQL change tasks require a Worker25 whole-plan capability",
                ));
            }
            return Ok(());
        }
        if matches!(plan.source, SourcePlan::Relational(_)) {
            lume_engine::LocalRuntime.validate_execution(plan, config)?;
            if !plan.is_streaming_relational() && config.checkpoint_interval_ms.is_some() {
                return Err(Error::unsupported(
                    "relational batch supports Final decisions only; periodic checkpoints are not supported",
                ));
            }
            if !self.endpoints.iter().any(|e| {
                let e = e.lock().unwrap();
                (if plan.is_streaming_relational() {
                    e.streaming_relational
                } else {
                    e.relational
                }) && (plan.is_streaming_relational()
                    || !plan.contains_union()
                    || plan.contains_shared()
                    || e.rel_union)
                    && (!plan.contains_shared() || e.rel_shared)
                    && supports_plan(&e, plan)
            }) {
                return Err(Error::unsupported(if plan.is_streaming_relational() {
                    "streaming relational SQL requires a v20 Worker with the required Source capabilities"
                } else {
                    "bounded relational SQL requires a v11 Worker (v15 for UNION, v16 for sharing) with the required Source capabilities"
                }));
            }
        }

        if config.parallelism != 1 {
            return Err(Error::unsupported(
                "whole-plan layout supports parallelism 1; use --batch-stages for parallel SQL",
            ));
        }
        self.require_computed(plan, 1)
    }
    fn supports_automatic_restart(&self) -> bool {
        self.correlated
    }
    fn restart_checkpoint(
        &self,
        context: &ExecutionContext,
        control: &dyn ExecutionControl,
    ) -> Result<String> {
        self.restart_cut(context, control)
    }
    fn correlates_snapshots(&self) -> bool {
        self.correlated
    }
    fn reports_deployment(&self) -> bool {
        true
    }
    fn workers(&self) -> Vec<WorkerView> {
        self.endpoints
            .iter()
            .map(|endpoint| {
                let e = endpoint.lock().unwrap();
                WorkerView {
                    id: e.info.instance_id.clone(),
                    endpoint: Some(e.url.clone()),
                    instance_id: Some(e.info.instance_id.clone()),
                    process_id: Some(e.info.process_id),
                    state: e.state.clone(),
                    slots: Some(e.info.slots),
                    active_tasks: Some(e.info.active_tasks),
                    memory_bytes: Some(e.info.memory_bytes),
                    reserved_bytes: Some(e.info.reserved_bytes),
                    observed_at: Some(e.observed_at),
                }
            })
            .collect()
    }
    fn execute(
        &self,
        p: &PhysicalPlan,
        c: &SessionConfig,
        k: &dyn ExecutionControl,
        o: &mut dyn ExecutionObserver,
    ) -> Result<ExecutionResult> {
        self.validate_execution(p, c)?;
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
        self.validate_execution(p, c)?;
        self.run(p, c, x, k, o)
    }
    fn recovery_descriptor(&self, location: &str) -> Result<RecoveryDescriptor> {
        if let Some(index) = self.endpoints.iter().position(|e| {
            let e = e.lock().unwrap();
            e.state == "running" && e.sql_changes
        }) {
            let request = DescriptorRequest {
                worker_instance: self.endpoints[index]
                    .lock()
                    .unwrap()
                    .info
                    .instance_id
                    .clone(),
                location: absolute(location)?,
            };
            let d: crate::change_wire::Descriptor = self.http.call(
                self.url(index, "/recovery/descriptor")
                    .replace("/rpc/v1/", "/rpc/v25/"),
                Some(&request),
            )?;
            if d.version != crate::change_wire::VERSION {
                return Err(Error::validation("invalid SQL change descriptor version"));
            }
            let mut config: SessionConfig = d.config.into();
            config.state = d.state.decode()?;
            let descriptor = RecoveryDescriptor {
                plan: d.plan.decode()?,
                config,
                sql: d.sql,
            };
            self.validate_execution(&descriptor.plan, &descriptor.config)?;
            return Ok(descriptor);
        }
        let index = self
            .endpoints
            .iter()
            .position(|e| {
                let e = e.lock().unwrap();
                e.state == "running" && e.relational
            })
            .unwrap_or_else(|| self.next.load(Ordering::Relaxed) % self.endpoints.len());
        let index = self
            .endpoints
            .iter()
            .position(|e| {
                let e = e.lock().unwrap();
                e.state == "running" && e.rel_union
            })
            .unwrap_or(index);
        let index = self
            .endpoints
            .iter()
            .position(|e| {
                let e = e.lock().unwrap();
                e.state == "running" && e.rel_shared
            })
            .unwrap_or(index);
        let index = self
            .endpoints
            .iter()
            .position(|e| {
                let e = e.lock().unwrap();
                e.state == "running" && e.rel_distinct
            })
            .unwrap_or(index);
        let index = self
            .endpoints
            .iter()
            .position(|e| {
                let e = e.lock().unwrap();
                e.state == "running" && e.cumulate
            })
            .unwrap_or(index);
        let index = self
            .endpoints
            .iter()
            .position(|e| {
                let e = e.lock().unwrap();
                e.state == "running" && e.streaming_relational
            })
            .unwrap_or(index);
        let index = self
            .endpoints
            .iter()
            .position(|e| {
                let e = e.lock().unwrap();
                e.state == "running" && e.relational_time
            })
            .unwrap_or(index);
        let index = self
            .endpoints
            .iter()
            .position(|e| {
                let e = e.lock().unwrap();
                e.state == "running" && e.streaming_join
            })
            .unwrap_or(index);
        let streaming_join = self.endpoints[index].lock().unwrap().streaming_join;
        let relational_time = self.endpoints[index].lock().unwrap().relational_time;
        let streaming = self.endpoints[index].lock().unwrap().streaming_relational;
        let cumulative = self.endpoints[index].lock().unwrap().cumulate;
        let instance = self.endpoints[index]
            .lock()
            .unwrap()
            .info
            .instance_id
            .clone();
        let relational = self.endpoints[index].lock().unwrap().relational;
        let union = self.endpoints[index].lock().unwrap().rel_union;
        let shared = self.endpoints[index].lock().unwrap().rel_shared;
        let distinct = self.endpoints[index].lock().unwrap().rel_distinct;
        let request = DescriptorRequest {
            worker_instance: instance,
            location: absolute(location)?,
        };
        let descriptor = if relational || cumulative || streaming {
            let d: v11::Descriptor = self.http.call(
                self.url(index, "/recovery/descriptor").replace(
                    "/rpc/v1/",
                    if streaming_join {
                        "/rpc/v24/"
                    } else if relational_time {
                        "/rpc/v22/"
                    } else if streaming {
                        "/rpc/v20/"
                    } else if cumulative {
                        "/rpc/v19/"
                    } else if distinct {
                        "/rpc/v17/"
                    } else if shared {
                        "/rpc/v16/"
                    } else if union {
                        "/rpc/v15/"
                    } else {
                        "/rpc/v11/"
                    },
                ),
                Some(&request),
            )?;
            if d.version
                != if streaming_join {
                    24
                } else if relational_time {
                    22
                } else if streaming {
                    20
                } else if cumulative {
                    19
                } else if distinct {
                    17
                } else if shared {
                    16
                } else if union {
                    15
                } else {
                    11
                }
            {
                return Err(Error::validation("invalid relational descriptor version"));
            }
            let mut config: SessionConfig = d.config.into();
            config.state = d.state.decode()?;
            RecoveryDescriptor {
                plan: d.plan.decode()?,
                config,
                sql: d.sql,
            }
        } else {
            let d: Descriptor = self
                .http
                .call(self.url(index, "/recovery/descriptor"), Some(&request))?;
            let mut config: SessionConfig = d.config.into();
            config.state = d.state.decode()?;
            RecoveryDescriptor {
                plan: d.plan.into(),
                config,
                sql: d.sql,
            }
        };
        self.validate_execution(&descriptor.plan, &descriptor.config)?;
        Ok(descriptor)
    }
}
pub(crate) fn needs_computed(plan: &PhysicalPlan) -> bool {
    fn input(node: &RelInput) -> bool {
        match &node.kind {
            RelInputKind::Kernel { plan, .. } => needs_computed(plan),
            RelInputKind::Shared { input: child, .. } => input(child),
            RelInputKind::Join { left, right, .. } | RelInputKind::UnionAll { left, right } => {
                input(left) || input(right)
            }
        }
    }
    match &plan.source {
        SourcePlan::Table(t) => t.schema.iter().any(|f| f.computed.is_some()),
        SourcePlan::Relational(node) => input(node),
        _ => false,
    }
}

struct RemoteMaintenance {
    http: Http,
    url: String,
    attempt: String,
    identity: Identity,
    directory: String,
}
impl CheckpointMaintenance for RemoteMaintenance {
    fn lineage(&self) -> &str {
        &self.directory
    }
    fn dispose(&self, location: &str, key: &str) -> Result<SavepointDisposal> {
        let bytes = self.http.bytes_timeout(
            format!(
                "{}/rpc/v18/tasks/{}/dispose-savepoint",
                self.url, self.attempt
            ),
            Some(&v18::Dispose {
                version: 18,
                identity: self.identity.clone(),
                location: location.into(),
                key: key.into(),
            }),
            Duration::from_secs(30),
        )?;
        let result: v18::Disposed = serde_json::from_slice(&bytes).map_err(io)?;
        let report = result.decode()?;
        if report.key != key
            || std::path::Path::new(&report.location).file_name()
                != std::path::Path::new(location).file_name()
            || std::path::Path::new(&report.location).parent()
                != Some(std::path::Path::new(&self.directory))
            || std::path::Path::new(&report.location)
                .file_name()
                .and_then(|n| n.to_str())
                != Some(format!("checkpoint-{:020}.json", report.checkpoint_id).as_str())
        {
            return Err(Error::validation(
                "savepoint disposal response has a different identity",
            ));
        }
        Ok(report)
    }
}
impl RemoteRuntime {
    pub(crate) fn maintenance_for_context(
        &self,
        index: usize,
        attempt: &str,
        identity: &Identity,
        context: &ExecutionContext,
    ) -> Option<Arc<dyn CheckpointMaintenance>> {
        let location = context.restore_from.clone().or_else(|| {
            context.checkpoint_root.as_ref().map(|r| {
                std::path::Path::new(r)
                    .join(&context.job_id)
                    .join("checkpoint-00000000000000000000.json")
                    .to_string_lossy()
                    .into_owned()
            })
        })?;
        self.maintenance_handle(index, attempt, identity, &location)
    }
    pub(crate) fn maintenance_handle(
        &self,
        index: usize,
        attempt: &str,
        identity: &Identity,
        location: &str,
    ) -> Option<Arc<dyn CheckpointMaintenance>> {
        let e = self.endpoints[index].lock().unwrap();
        if !e.savepoint_disposal {
            return None;
        }
        Some(Arc::new(RemoteMaintenance {
            http: self.http.clone(),
            url: e.url.clone(),
            attempt: attempt.into(),
            identity: identity.clone(),
            directory: std::fs::canonicalize(std::path::Path::new(location).parent()?)
                .unwrap_or_else(|_| std::path::Path::new(location).parent().unwrap().to_owned())
                .to_string_lossy()
                .into_owned(),
        }))
    }
}

pub(crate) fn supports_plan(e: &Endpoint, p: &PhysicalPlan) -> bool {
    if p.is_streaming_changes() {
        return e.sql_changes;
    }
    (!p.is_streaming_join() || e.streaming_join)
        && (!needs_computed(p) || e.computed)
        && (!p.contains_cumulate() || e.cumulate)
        && (!p.is_streaming_relational() || e.streaming_relational)
        && (!matches!(p.source, SourcePlan::Relational(_))
            || p.window.is_none()
            || e.relational_time)
}

#[cfg(test)]
mod relational_tests {
    use super::*;
    use lume_sql::FlinkSqlFrontend;
    #[test]
    fn metadata_rpc_cancels_while_the_only_inflight_request_is_still_held() {
        use std::io::{Read, Write};
        use std::sync::atomic::AtomicBool;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let (arrived, wait_arrival) = mpsc::sync_channel(1);
        let (release, wait_release) = mpsc::sync_channel(1);
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut bytes = [0; 4096];
            assert!(socket.read(&mut bytes).unwrap() > 0);
            arrived.send(()).unwrap();
            wait_release.recv_timeout(Duration::from_secs(5)).unwrap();
            let _ = socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}");
        });
        struct Cancel(Arc<AtomicBool>);
        impl ExecutionControl for Cancel {
            fn cancelled(&self) -> bool {
                self.0.load(Ordering::Acquire)
            }
        }
        let flag = Arc::new(AtomicBool::new(false));
        let control = Cancel(flag.clone());
        let http = Http::new().unwrap();
        let task = std::thread::spawn(move || {
            http.call_timed::<serde_json::Value>(
                format!("http://{address}/metadata"),
                None::<&bool>,
                Duration::from_secs(30),
                &control,
            )
        });
        wait_arrival.recv_timeout(Duration::from_secs(5)).unwrap();
        let now = Instant::now();
        flag.store(true, Ordering::Release);
        assert_eq!(task.join().unwrap().unwrap_err().code, ErrorCode::Cancelled);
        assert!(now.elapsed() < Duration::from_secs(1));
        release.send(()).unwrap();
        server.join().unwrap();
    }
    #[test]
    fn nested_paths_and_computed_capability_include_every_relational_leaf() {
        let mut session = Session::default();
        let mut plan = None;
        let sql = "SET 'execution.runtime-mode'='batch'; CREATE TABLE a(k INT,v AS k+1) WITH ('connector'='filesystem','path'='nested-a.jsonl','format'='json'); CREATE TABLE b(k INT) WITH ('connector'='filesystem','path'='nested-b.jsonl','format'='json'); CREATE TABLE o(k INT,v INT) WITH ('connector'='filesystem','path'='nested-out','format'='json'); INSERT INTO o SELECT a.v,b.k FROM a JOIN (SELECT k FROM b) AS b ON a.v=b.k";
        for statement in FlinkSqlFrontend.parse(sql).unwrap() {
            if let Prepared::Plan(p) = session.prepare(statement).unwrap() {
                plan = Some(p)
            }
        }
        let plan = plan.unwrap();
        assert!(needs_computed(&plan));
        let (p, c, x) = normalize(
            &plan,
            &session.config,
            &ExecutionContext {
                checkpoint_root: Some("checkpoints".into()),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            serde_json::to_vec(&lume_engine::wire::v1::SessionConfig::from(&c)).unwrap(),
            serde_json::to_vec(&lume_engine::wire::v1::SessionConfig::from(&session.config))
                .unwrap()
        );
        assert_eq!(
            p.sink.as_ref().unwrap().options["path"],
            absolute("nested-out").unwrap()
        );
        assert_eq!(
            x.checkpoint_root.as_deref(),
            Some(absolute("checkpoints").unwrap().as_str())
        );
        fn paths(plan: &PhysicalPlan, out: &mut Vec<String>) {
            fn visit(input: &RelInput, out: &mut Vec<String>) {
                match &input.kind {
                    RelInputKind::Kernel { plan, .. } => paths(plan, out),
                    RelInputKind::Shared { input: child, .. } => visit(child, out),
                    RelInputKind::Join { left, right, .. }
                    | RelInputKind::UnionAll { left, right } => {
                        visit(left, out);
                        visit(right, out)
                    }
                }
            }
            match &plan.source {
                SourcePlan::Table(t) => out.push(t.options["path"].clone()),
                SourcePlan::Relational(input) => visit(input, out),
                _ => {}
            }
        }
        let mut found = vec![];
        paths(&p, &mut found);
        assert_eq!(
            found,
            vec![
                absolute("nested-a.jsonl").unwrap(),
                absolute("nested-b.jsonl").unwrap()
            ]
        );
    }
}

mod api;
use clap::{Parser, Subcommand};
use lume_application::*;
use lume_core::*;
use lume_engine::{LocalRuntime, scalar::format_value};
use lume_sql::FlinkSqlFrontend;
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
#[derive(Parser)]
#[command(name = "lume", version, about = "Rust stream and batch SQL engine")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    Checkpoint {
        #[command(subcommand)]
        command: CheckpointCommand,
    },
    Worker {
        #[arg(long, default_value = "127.0.0.1:8082")]
        rpc_address: String,
        #[arg(long, default_value_t=4, value_parser=clap::value_parser!(u16).range(1..=64))]
        slots: u16,
        #[arg(long, default_value_t = 536870912)]
        memory_bytes: u64,
    },
    Session {
        #[command(subcommand)]
        command: SessionCommand,
    },
    Operation {
        #[command(subcommand)]
        command: OperationCommand,
    },
    Job {
        #[command(subcommand)]
        command: JobCommand,
    },
    Start {
        #[arg(long)]
        local: bool,
        /// Independent Worker RPC origin; repeat to configure a pool.
        #[arg(long = "worker", conflicts_with = "local")]
        workers: Vec<String>,
        /// Split each job into Source and Compute tasks on distinct Workers.
        #[arg(long, requires = "workers", conflicts_with = "local")]
        pipeline: bool,
        /// Use multiple stages for supported streaming queries with changing relations.
        #[arg(long,requires="workers",conflicts_with_all=["local","pipeline","batch_stages","pipeline_version"])]
        change_stages: bool,
        /// Select29 for the legacy staged-admission contract; new roots default to30.
        #[arg(long,requires="change_stages",value_parser=clap::value_parser!(u32).range(29..=30))]
        change_stages_version: Option<u32>,
        /// Partition supported changing streaming SQL into real Source/host/Owner tasks.
        #[arg(long,requires="workers",conflicts_with_all=["local","pipeline","batch_stages","change_stages","pipeline_version"])]
        keyed_stages: bool,
        #[arg(long,requires="keyed_stages",default_value_t=8,value_parser=clap::value_parser!(u16).range(1..=32768))]
        key_groups: u16,

        /// Persist job admission, initial Source cut, controls and restart budgets.
        #[arg(long,requires="workers",conflicts_with_all=["local","batch_stages"])]
        durable_jobs: bool,
        /// Materialize bounded input, then schedule Compute with reusable slots.
        #[arg(long,requires="workers",conflicts_with_all=["local","pipeline"])]
        batch_stages: bool,
        /// Broadcast the right relation; globally resolve unmatched RIGHT/FULL rows.
        #[arg(long, requires = "batch_stages")]
        batch_broadcast: bool,
        #[arg(long,requires="batch_stages",default_value_t=2,value_parser=clap::value_parser!(u16).range(0..=100))]
        batch_retries: u16,
        #[arg(long,requires="batch_stages",default_value_t=1,value_parser=clap::value_parser!(u16).range(1..=32))]
        batch_partitions: u16,
        /// Maximum concurrently scheduled partition Compute tasks.
        #[arg(long,requires="batch_stages",default_value_t=1,value_parser=clap::value_parser!(u16).range(1..=32))]
        batch_parallelism: u16,
        #[arg(long, requires = "batch_stages", value_delimiter = ',')]
        batch_hash_key: Vec<String>,
        #[arg(long,requires="pipeline",value_parser=clap::value_parser!(u32).range(2..=3))]
        pipeline_version: Option<u32>,
        #[arg(long, default_value = "127.0.0.1:8081")]
        web_address: String,
        #[arg(long, default_value = ".lume")]
        data_dir: PathBuf,
        /// Number of periodic checkpoints to keep; manual savepoints remain pinned.
        #[arg(long, default_value_t = 3, value_parser = clap::value_parser!(u16).range(1..=1000))]
        checkpoint_retain: u16,
        /// Automatic streaming restarts after I/O failure; zero disables them.
        #[arg(long, default_value_t=0, value_parser=clap::value_parser!(u16).range(0..=100))]
        restart_attempts: u16,
        #[arg(long, default_value_t=1000, value_parser=clap::value_parser!(u64).range(0..=600000))]
        restart_delay_ms: u64,
        /// Optional idle expiry for newly created SQL sessions; jobs keep running.
        #[arg(long,value_parser=clap::value_parser!(u64).range(1..))]
        sql_session_idle_timeout_ms: Option<u64>,
    },
    Sql {
        #[arg(long)]
        file: PathBuf,
        #[arg(long)]
        endpoint: Option<String>,
        #[arg(long)]
        session: Option<String>,
        #[arg(long)]
        request_key: Option<String>,
        #[arg(long)]
        instance_id: Option<String>,
    },
    Explain {
        #[arg(long)]
        file: PathBuf,
        #[arg(long)]
        endpoint: Option<String>,
        #[arg(long, requires = "endpoint")]
        session: Option<String>,
    },
}
#[derive(Subcommand)]
enum CheckpointCommand {
    Dispose {
        #[arg(long)]
        from: PathBuf,
        #[arg(long)]
        endpoint: Option<String>,
        #[arg(long)]
        request_key: Option<String>,
    },
}
#[derive(clap::Args)]
struct Connection {
    #[arg(long, alias = "target", default_value = "http://127.0.0.1:8081")]
    endpoint: String,
}
#[derive(Subcommand)]
enum SessionCommand {
    Status {
        id: String,
        #[command(flatten)]
        connection: Connection,
    },
    Close {
        id: String,
        #[command(flatten)]
        connection: Connection,
        #[arg(long)]
        instance_id: Option<String>,
    },
}
#[derive(Subcommand)]
enum OperationCommand {
    Status {
        id: String,
        #[command(flatten)]
        connection: Connection,
    },
}
#[derive(clap::Args, Default)]
struct ControlOptions {
    #[arg(long)]
    request_key: Option<String>,
    #[arg(long)]
    instance_id: Option<String>,
    #[arg(long)]
    wait: bool,
    #[arg(long,default_value_t=30,value_parser=clap::value_parser!(u64).range(1..=3600))]
    timeout_seconds: u64,
}
#[derive(Subcommand)]
enum JobCommand {
    Status {
        id: String,
        #[command(flatten)]
        connection: Connection,
    },
    Cancel {
        id: String,
        #[command(flatten)]
        connection: Connection,
        #[command(flatten)]
        control: ControlOptions,
    },
    Savepoint {
        id: String,
        #[command(flatten)]
        connection: Connection,
        #[command(flatten)]
        control: ControlOptions,
    },
    Stop {
        id: String,
        #[command(flatten)]
        connection: Connection,
        #[command(flatten)]
        control: ControlOptions,
    },
    Restore {
        #[arg(long)]
        from: PathBuf,
        #[arg(long)]
        endpoint: Option<String>,
        #[command(flatten)]
        control: ControlOptions,
    },
}
struct CancelToken(Arc<AtomicBool>);
impl ExecutionControl for CancelToken {
    fn cancelled(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }
}
struct Printer;
impl ExecutionObserver for Printer {
    fn changes(&mut self, changes: &[Change]) {
        for change in changes {
            println!(
                "{:?}\t{}",
                change.op,
                change
                    .row
                    .iter()
                    .map(format_value)
                    .collect::<Vec<_>>()
                    .join("\t")
            );
        }
    }
    fn metrics(&mut self, _: &Metrics) {}
    fn checkpoint(&mut self, point: &CheckpointInfo) {
        eprintln!(
            "{:?} #{}: {} (source rows {})",
            point.kind, point.id, point.location, point.source_offset
        );
        for partition in &point.source_partitions {
            eprintln!(
                "  {} / {}: next={}, stop={:?}",
                partition.source, partition.partition, partition.next_offset, partition.stop_offset
            );
        }
    }
    fn checkpoint_cleanup(&mut self, cleanup: &CheckpointCleanup) {
        if let Some(error) = &cleanup.error {
            eprintln!("checkpoint cleanup deferred: {error}");
        }
    }
    fn snapshot_attempt(&mut self, attempt: &SnapshotAttempt) {
        if matches!(
            attempt.phase,
            SnapshotAttemptPhase::Failed | SnapshotAttemptPhase::RecoveryRequired
        ) {
            eprintln!(
                "snapshot #{} {:?}; recovery decision: {:?}",
                attempt.id, attempt.phase, attempt.location
            );
        }
    }
}
#[tokio::main]
async fn main() {
    if let Err(e) = run().await {
        eprintln!("{e}");
        std::process::exit(1);
    }
}
async fn run() -> std::result::Result<(), Box<dyn std::error::Error>> {
    match Cli::parse().command {
        Command::Checkpoint {
            command:
                CheckpointCommand::Dispose {
                    from,
                    endpoint,
                    request_key,
                },
        } => {
            let key = request_key.unwrap_or(random_identity()?);
            eprintln!("Disposal request key: {key}");
            let location = from.to_string_lossy().into_owned();
            let value = if let Some(endpoint) = endpoint {
                let client = reqwest::Client::builder()
                    .timeout(std::time::Duration::from_secs(30))
                    .build()?;
                let response = client
                    .post(format!(
                        "{}/api/v1/checkpoints/dispose",
                        endpoint.trim_end_matches('/')
                    ))
                    .header("Idempotency-Key", &key)
                    .json(&serde_json::json!({"location":location}))
                    .send()
                    .await?;
                let status = response.status();
                let body: serde_json::Value = response.json().await?;
                if !status.is_success() {
                    return Err(format!("savepoint disposal failed: {body}").into());
                }
                body
            } else {
                let r = LocalRuntime.dispose_savepoint(&location, &key)?;
                serde_json::json!({"state":"disposed","key":r.key,"location":r.location,"checkpoint_id":r.checkpoint_id.to_string(),"completed_at":r.completed_at,"reclaimed_files":r.reclaimed_files.to_string(),"reclaimed_bytes":r.reclaimed_bytes.to_string(),"retained_files":r.retained_files})
            };
            println!("{}", serde_json::to_string_pretty(&value)?);
        }

        Command::Worker {
            rpc_address,
            slots,
            memory_bytes,
        } => {
            lume_cluster::serve_worker(
                &rpc_address,
                lume_cluster::WorkerConfig {
                    instance_id: random_identity()?,
                    slots: slots as usize,
                    memory_bytes,
                },
            )
            .await?;
        }
        Command::Operation {
            command: OperationCommand::Status { id, connection },
        } => {
            let value = json_request(
                &reqwest::Client::new(),
                format!(
                    "{}/api/v1/operations/{id}",
                    connection.endpoint.trim_end_matches('/')
                ),
                None,
            )
            .await?;
            println!("{}", serde_json::to_string_pretty(&value)?);
        }
        Command::Session { command } => {
            let client = reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(15))
                .build()?;
            let value = match command {
                SessionCommand::Status { id, connection } => {
                    json_request(
                        &client,
                        format!(
                            "{}/api/v1/sql/sessions/{id}",
                            connection.endpoint.trim_end_matches('/')
                        ),
                        None,
                    )
                    .await?
                }
                SessionCommand::Close {
                    id,
                    connection,
                    instance_id,
                } => {
                    let base = connection.endpoint.trim_end_matches('/');
                    let instance = if let Some(i) = instance_id {
                        i
                    } else {
                        json_request(&client,format!("{base}/api/v1/cluster"),None).await?["instance_id"].as_str().ok_or("missing service identity")?.to_owned()
                    };
                    let response = client
                        .delete(format!("{base}/api/v1/sql/sessions/{id}"))
                        .header("Lume-Instance-Id", instance)
                        .send()
                        .await?;
                    let status = response.status();
                    let value: serde_json::Value = response.json().await?;
                    if !status.is_success() {
                        return Err(format!("HTTP {status}: {value}").into());
                    }
                    value
                }
            };
            println!("{}", serde_json::to_string_pretty(&value)?);
        }
        Command::Job { command } => run_job(command).await?,
        Command::Start {
            local,
            workers,
            pipeline,
            change_stages,
            change_stages_version,
            keyed_stages,
            key_groups,
            batch_stages,
            batch_broadcast,
            durable_jobs,
            batch_retries,
            batch_partitions,
            batch_parallelism,
            batch_hash_key,
            pipeline_version,
            web_address,
            data_dir,
            checkpoint_retain,
            restart_attempts,
            restart_delay_ms,
            sql_session_idle_timeout_ms,
        } => {
            if !local && workers.is_empty() {
                return Err("choose --local or configure --worker <RPC origin>".into());
            }
            if keyed_stages && !durable_jobs && restart_attempts != 0 {
                return Err("keyed stages automatic restart requires --durable-jobs".into());
            }
            if change_stages && !durable_jobs && restart_attempts != 0 {
                return Err("--change-stages automatic restart is not enabled yet".into());
            }
            if durable_jobs && pipeline_version == Some(2) {
                return Err("durable jobs require the v3 pipeline".into());
            }
            let instance = random_identity()?;
            let maintenance_root = data_dir.join("checkpoints");
            let maintenance = tokio::task::spawn_blocking(move || {
                lume_engine::cleanup_sort_orphans(&maintenance_root)
            })
            .await?;
            if let Some(error) = maintenance.error {
                eprintln!("sort orphan cleanup deferred: {error}");
            }
            let runtime: Arc<dyn ExecutionRuntime> = if local {
                Arc::new(LocalRuntime)
            } else {
                let owner = instance.clone();
                let batch_root = data_dir.join("checkpoints");
                tokio::task::spawn_blocking(move || -> Result<Arc<dyn ExecutionRuntime>> {
                    if keyed_stages && durable_jobs {
                        Ok(Arc::new(lume_cluster::DurableRuntime::connect_keyed(
                            workers,
                            owner,
                            &batch_root,
                            key_groups,
                        )?))
                    } else if keyed_stages {
                        Ok(Arc::new(lume_cluster::KeyedRuntime::connect(
                            workers, key_groups,
                        )?))
                    } else if change_stages && durable_jobs {
                        Ok(Arc::new(
                            lume_cluster::DurableRuntime::connect_stages_profile(
                                workers,
                                owner,
                                &batch_root,
                                change_stages_version.unwrap_or(30),
                            )?,
                        ))
                    } else if change_stages {
                        Ok(Arc::new(lume_cluster::StagedRuntime::connect_profile(
                            workers,
                            change_stages_version.unwrap_or(30),
                        )?))
                    } else if durable_jobs {
                        Ok(Arc::new(lume_cluster::DurableRuntime::connect(
                            workers,
                            owner,
                            pipeline,
                            &batch_root,
                        )?))
                    } else if batch_stages {
                        Ok(Arc::new(
                            lume_cluster::BatchRuntime::connect_durable(
                                workers,
                                owner,
                                batch_retries,
                                &batch_root,
                            )?
                            .with_hash_partitions(batch_partitions, batch_hash_key)?
                            .with_parallelism(batch_parallelism)?
                            .with_broadcast(batch_broadcast),
                        ))
                    } else if pipeline {
                        Ok(Arc::new(lume_cluster::PipelineRuntime::connect_version(
                            workers,
                            owner,
                            pipeline_version.unwrap_or(3),
                        )?))
                    } else {
                        Ok(Arc::new(lume_cluster::RemoteRuntime::connect(
                            workers, owner,
                        )?))
                    }
                })
                .await??
            };
            let service = Arc::new(
                JobService::new(
                    Arc::new(FlinkSqlFrontend),
                    runtime,
                    Arc::new(TokioBackground),
                    Arc::new(SystemClock),
                    instance,
                )
                .with_sql_session_idle_timeout(sql_session_idle_timeout_ms)?
                .with_checkpoint_root(data_dir.join("checkpoints").to_string_lossy().into_owned())
                .with_checkpoint_retention(CheckpointRetention {
                    periodic: std::num::NonZeroUsize::new(checkpoint_retain as usize).unwrap(),
                })
                .with_restart_policy(
                    RestartPolicy {
                        attempts: restart_attempts,
                        delay_ms: restart_delay_ms,
                    },
                    Arc::new(SystemClock),
                )?,
            );
            let recovered = service.clone();
            tokio::task::spawn_blocking(move || recovered.recover_durable_jobs()).await??;
            let weak = Arc::downgrade(&service);
            let reaper = tokio::spawn(async move {
                let mut tick = tokio::time::interval(std::time::Duration::from_secs(1));
                loop {
                    tick.tick().await;
                    let Some(service) = weak.upgrade() else {
                        break;
                    };
                    match tokio::task::spawn_blocking(move || service.expire_sql_sessions()).await {
                        Ok(Ok(_)) => {}
                        result => {
                            eprintln!(
                                "SQL session expiry stopped after a publication failure: {result:?}"
                            );
                            break;
                        }
                    }
                }
            });
            let served = api::serve(&web_address, service).await;
            reaper.abort();
            served?;
        }
        Command::Sql {
            file,
            endpoint,
            session,
            request_key,
            instance_id,
        } => {
            let sql = std::fs::read_to_string(&file)?;
            if let Some(endpoint) = endpoint {
                let client = reqwest::Client::new();
                if request_key.is_some() && (instance_id.is_none() || session.is_none()) {
                    return Err(
                        "SQL --request-key requires original --instance-id and --session".into(),
                    );
                }
                let cluster = json_request(
                    &client,
                    format!("{}/api/v1/cluster", endpoint.trim_end_matches('/')),
                    None,
                )
                .await?;
                let current = cluster["instance_id"]
                    .as_str()
                    .ok_or("missing service identity")?;
                let instance = instance_id.as_deref().unwrap_or(current);
                if instance != current && cluster["capabilities"]["durable_sql"] != true {
                    return Err("service instance changed; refusing to replay SQL".into());
                }
                let session = if let Some(id) = session {
                    id
                } else {
                    let value = json_request(
                        &client,
                        format!("{}/api/v1/sql/sessions", endpoint.trim_end_matches('/')),
                        Some(serde_json::json!({})),
                    )
                    .await?;
                    value["id"].as_str().ok_or("missing session ID")?.to_owned()
                };
                let key = request_key.unwrap_or(random_identity()?);
                eprintln!("session-id: {session}\nrequest-key: {key}\ninstance-id: {instance}");
                let response = client
                    .post(format!(
                        "{}/api/v1/sql/sessions/{}/statements",
                        endpoint.trim_end_matches('/'),
                        session
                    ))
                    .header("Idempotency-Key", &key)
                    .header("Lume-Instance-Id", instance)
                    .json(&serde_json::json!({"sql":sql}))
                    .send()
                    .await?;
                let status = response.status();
                let result: serde_json::Value = response.json().await?;
                println!("{}", serde_json::to_string_pretty(&result)?);
                if !status.is_success() {
                    return Err("SQL submission failed".into());
                }
            } else {
                if session.is_some() || request_key.is_some() || instance_id.is_some() {
                    return Err("SQL session/retry options require --endpoint".into());
                }
                let token = Arc::new(AtomicBool::new(false));
                let cancel = token.clone();
                tokio::spawn(async move {
                    let _ = tokio::signal::ctrl_c().await;
                    cancel.store(true, Ordering::Relaxed);
                });
                tokio::task::spawn_blocking(move || {
                    execute_script(&sql, false, &CancelToken(token))
                })
                .await??;
            }
        }
        Command::Explain {
            file,
            endpoint,
            session,
        } => {
            let sql = std::fs::read_to_string(file)?;
            if let Some(endpoint) = endpoint {
                let client = reqwest::Client::builder()
                    .timeout(std::time::Duration::from_secs(15))
                    .build()?;
                let value = json_request(
                    &client,
                    format!("{}/api/v1/sql/explain", endpoint.trim_end_matches('/')),
                    Some(serde_json::json!({"sql":sql,"session_id":session})),
                )
                .await?;
                println!("{}", serde_json::to_string_pretty(&value)?);
            } else {
                execute_script(&sql, true, &CancelToken(Arc::new(AtomicBool::new(false))))?;
            }
        }
    }
    Ok(())
}
fn execute_script(sql: &str, explain: bool, control: &dyn ExecutionControl) -> Result<()> {
    let mut session = Session::default();
    for statement in FlinkSqlFrontend.parse(sql)? {
        let prepared = session.prepare(statement)?;
        match prepared {
            Prepared::Acknowledged(message) => eprintln!("{message}"),
            Prepared::Data { schema, rows } => {
                println!(
                    "{}",
                    schema
                        .iter()
                        .map(|f| f.name.clone())
                        .collect::<Vec<_>>()
                        .join("\t")
                );
                for row in rows {
                    println!(
                        "{}",
                        row.iter().map(format_value).collect::<Vec<_>>().join("\t")
                    );
                }
            }
            Prepared::Explain(plan) => print_plan(&plan, &session.config)?,
            Prepared::Plan(plan) if explain => print_plan(&plan, &session.config)?,
            Prepared::Plan(plan) => {
                let context = ExecutionContext {
                    job_id: format!(
                        "local-{}-{}",
                        std::process::id(),
                        std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_nanos()
                    ),
                    checkpoint_root: Some(".lume/checkpoints".into()),
                    retention: CheckpointRetention::default(),
                    restore_from: None,
                    sql: sql.into(),
                };
                let result = LocalRuntime.execute_with_context(
                    &plan,
                    &session.config,
                    &context,
                    control,
                    &mut Printer,
                )?;
                eprintln!(
                    "FINISHED: input={} changes={} result_rows={} files={:?}",
                    result.metrics.input_rows,
                    result.metrics.output_rows,
                    result.rows.len(),
                    result.output_files
                );
            }
        }
    }
    Ok(())
}
fn print_plan(plan: &PhysicalPlan, config: &SessionConfig) -> Result<()> {
    let physical = LocalRuntime.explain_execution(plan, config)?;
    println!(
        "Mode: {:?}\nInput: {:?}\nChangelog: {:?}",
        plan.mode, plan.boundedness, plan.changelog
    );
    println!("Physical layout: {}", physical.layout);
    for node in &physical.nodes {
        println!("  {}. {} [{}]", node.id, node.label, node.detail);
    }
    for edge in &physical.edges {
        println!(
            "  {} → {} / port {} / {}",
            edge.producer, edge.consumer, edge.input_port, edge.distribution
        );
    }
    println!("Logical operators:");
    for node in &plan.nodes {
        println!(
            "  {}. {} [{}] ← {:?}",
            node.id, node.label, node.detail, node.inputs
        );
    }
    Ok(())
}

struct TokioBackground;
impl BackgroundExecutor for TokioBackground {
    fn spawn(&self, task: Box<dyn FnOnce() + Send>) {
        tokio::task::spawn_blocking(task);
    }
}
struct SystemClock;
fn random_identity() -> std::result::Result<String, Box<dyn std::error::Error>> {
    let mut nonce = [0u8; 16];
    getrandom::fill(&mut nonce)
        .map_err(|error| format!("instance identity unavailable: {error}"))?;
    Ok(nonce.iter().map(|byte| format!("{byte:02x}")).collect())
}
impl Clock for SystemClock {
    fn now_millis(&self) -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }
}
impl RestartTimer for SystemClock {
    fn wait(&self, milliseconds: u64, control: &dyn ExecutionControl) -> bool {
        let until = std::time::Instant::now() + std::time::Duration::from_millis(milliseconds);
        while !control.cancelled() {
            let remaining = until.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                return true;
            }
            std::thread::sleep(remaining.min(std::time::Duration::from_millis(20)));
        }
        false
    }
}

async fn json_request(
    client: &reqwest::Client,
    url: String,
    body: Option<serde_json::Value>,
) -> std::result::Result<serde_json::Value, Box<dyn std::error::Error>> {
    let response = if let Some(body) = body {
        client.post(url).json(&body).send().await?
    } else {
        client.get(url).send().await?
    };
    let status = response.status();
    let value: serde_json::Value = response.json().await?;
    if !status.is_success() {
        return Err(format!("HTTP {status}: {value}").into());
    }
    Ok(value)
}
async fn control_request(
    client: &reqwest::Client,
    endpoint: &str,
    path: &str,
    body: serde_json::Value,
    options: &ControlOptions,
) -> std::result::Result<serde_json::Value, Box<dyn std::error::Error>> {
    if options.request_key.is_some() && options.instance_id.is_none() {
        return Err("--request-key requires --instance-id so a retry cannot target a different service instance".into());
    }
    let endpoint = endpoint.trim_end_matches('/');
    let cluster = json_request(client, format!("{endpoint}/api/v1/cluster"), None).await?;
    let current = cluster["instance_id"]
        .as_str()
        .ok_or("service did not provide an instance identity")?;
    let instance = options.instance_id.as_deref().unwrap_or(current);
    if instance != current && cluster["capabilities"]["durable_controls"] != true {
        return Err("service instance changed; refusing to replay the old command".into());
    }
    let key = if let Some(key) = &options.request_key {
        key.clone()
    } else {
        let mut nonce = [0u8; 16];
        getrandom::fill(&mut nonce)
            .map_err(|error| format!("request identity unavailable: {error}"))?;
        nonce
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    };
    eprintln!("request-key: {key}\ninstance-id: {instance}");
    let response = client
        .post(format!("{endpoint}/api/v1{path}"))
        .header("Idempotency-Key", &key)
        .header("Lume-Instance-Id", instance)
        .json(&body)
        .send()
        .await?;
    let status = response.status();
    let mut value: serde_json::Value = response.json().await?;
    if !status.is_success() {
        return Err(format!("HTTP {status}: {value}").into());
    }
    if options.wait {
        let until =
            std::time::Instant::now() + std::time::Duration::from_secs(options.timeout_seconds);
        let id = value["id"]
            .as_str()
            .ok_or("operation identity missing")?
            .to_owned();
        while matches!(value["state"].as_str(), Some("accepted" | "running")) {
            if std::time::Instant::now() >= until {
                return Err(format!("operation {id} is still pending; query it with lume operation status; request-key {key}, instance-id {instance}").into());
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            value =
                json_request(client, format!("{endpoint}/api/v1/operations/{id}"), None).await?;
        }
        if value["state"] != "succeeded" {
            return Err(format!("control operation did not succeed: {value}").into());
        }
    }
    Ok(value)
}
async fn run_job(command: JobCommand) -> std::result::Result<(), Box<dyn std::error::Error>> {
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(15))
        .build()?;
    let response = match command {
        JobCommand::Restore {
            from,
            endpoint: Some(endpoint),
            control,
        } => {
            control_request(
                &client,
                &endpoint,
                "/jobs/restore",
                serde_json::json!({"location":from.to_string_lossy()}),
                &control,
            )
            .await?
        }
        JobCommand::Restore {
            from,
            endpoint: None,
            control,
        } => {
            if control.request_key.is_some() || control.instance_id.is_some() || control.wait {
                return Err("control-operation options require --endpoint; offline restore has no operation registry".into());
            }
            let location = from.to_string_lossy().into_owned();
            let descriptor = LocalRuntime.recovery_descriptor(&location)?;
            let token = Arc::new(AtomicBool::new(false));
            let signal = token.clone();
            tokio::spawn(async move {
                let _ = tokio::signal::ctrl_c().await;
                signal.store(true, Ordering::Release);
            });
            let result = tokio::task::spawn_blocking(move || {
                let context = ExecutionContext {
                    job_id: format!("restore-{}", std::process::id()),
                    checkpoint_root: Some(".lume/checkpoints".into()),
                    retention: CheckpointRetention::default(),
                    restore_from: Some(location),
                    sql: descriptor.sql,
                };
                LocalRuntime.execute_with_context(
                    &descriptor.plan,
                    &descriptor.config,
                    &context,
                    &CancelToken(token),
                    &mut Printer,
                )
            })
            .await??;
            serde_json::json!({"state":if result.stopped{"stopped"}else{"succeeded"},"input_rows":result.metrics.input_rows.to_string(),"output_files":result.output_files})
        }
        JobCommand::Status { id, connection } => {
            json_request(
                &client,
                format!(
                    "{}/api/v1/jobs/{id}",
                    connection.endpoint.trim_end_matches('/')
                ),
                None,
            )
            .await?
        }
        JobCommand::Cancel {
            id,
            connection,
            control,
        } => {
            control_request(
                &client,
                &connection.endpoint,
                &format!("/jobs/{id}/actions"),
                serde_json::json!({"action":"cancel"}),
                &control,
            )
            .await?
        }
        JobCommand::Savepoint {
            id,
            connection,
            control,
        } => {
            control_request(
                &client,
                &connection.endpoint,
                &format!("/jobs/{id}/actions"),
                serde_json::json!({"action":"savepoint"}),
                &control,
            )
            .await?
        }
        JobCommand::Stop {
            id,
            connection,
            control,
        } => {
            control_request(
                &client,
                &connection.endpoint,
                &format!("/jobs/{id}/actions"),
                serde_json::json!({"action":"stop"}),
                &control,
            )
            .await?
        }
    };
    println!("{}", serde_json::to_string_pretty(&response)?);
    Ok(())
}

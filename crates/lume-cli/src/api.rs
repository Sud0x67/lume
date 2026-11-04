//! Native HTTP adapter. Lifecycle decisions belong to JobService.
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, State},
    http::{HeaderMap, StatusCode, Uri, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use lume_application::*;
use lume_core::*;
use serde::Deserialize;
use serde_json::{Value as JsonValue, json};
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
fn json_value(value: &Value) -> JsonValue {
    match value {
        Value::Null => JsonValue::Null,
        Value::Boolean(v) => (*v).into(),
        Value::Int(v) => v.to_string().into(),
        Value::Float(v) => {
            serde_json::Number::from_f64(*v).map_or_else(|| v.to_string().into(), JsonValue::Number)
        }
        Value::String(v) => v.clone().into(),
        Value::Timestamp(t) => chrono::DateTime::from_timestamp_millis(*t)
            .map(|t| t.format("%Y-%m-%d %H:%M:%S%.3f").to_string())
            .unwrap_or_else(|| t.to_string())
            .into(),
        Value::Decimal(v, s) => {
            let digits = v.unsigned_abs().to_string();
            if *s == 0 {
                return v.to_string().into();
            }
            let padded = format!("{:0>width$}", digits, width = *s as usize + 1);
            let split = padded.len() - *s as usize;
            format!(
                "{}{}.{}",
                if *v < 0 { "-" } else { "" },
                &padded[..split],
                &padded[split..]
            )
            .into()
        }
    }
}
struct ApiError(Error);
impl From<Error> for ApiError {
    fn from(error: Error) -> Self {
        Self(error)
    }
}
fn error_status(e: &Error) -> StatusCode {
    match e.code {
        ErrorCode::Conflict => StatusCode::CONFLICT,
        ErrorCode::NotFound => StatusCode::NOT_FOUND,
        ErrorCode::Syntax | ErrorCode::Validation => StatusCode::BAD_REQUEST,
        ErrorCode::UnsupportedFeature => StatusCode::UNPROCESSABLE_ENTITY,
        ErrorCode::ResourceExhausted => StatusCode::TOO_MANY_REQUESTS,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    }
}
fn request_key(headers: &HeaderMap) -> Result<Option<&str>> {
    headers
        .get("idempotency-key")
        .map(|value| {
            value
                .to_str()
                .map_err(|_| Error::validation("invalid Idempotency-Key header"))
        })
        .transpose()
}
fn instance_header(headers: &HeaderMap) -> Result<Option<&str>> {
    headers
        .get("lume-instance-id")
        .map(|value| {
            value
                .to_str()
                .map_err(|_| Error::validation("invalid Lume-Instance-Id header"))
        })
        .transpose()
}
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (error_status(&self.0), Json(error_json(&self.0))).into_response()
    }
}
fn error_json(e: &Error) -> JsonValue {
    json!({"code":format!("{:?}",e.code),"message":e.message,"span":e.span.as_ref().map(|s|json!({"offset":s.offset,"line":s.line,"column":s.column}))})
}
fn schema_json(schema: &Schema) -> JsonValue {
    json!(
        schema
            .iter()
            .map(|f| json!({"name":f.name,"type":f.data_type.to_string(),"nullable":f.nullable,"computed":f.computed.is_some()}))
            .collect::<Vec<_>>()
    )
}
fn rows_json(rows: &[Vec<Value>]) -> JsonValue {
    json!(
        rows.iter()
            .map(|r| r.iter().map(json_value).collect::<Vec<_>>())
            .collect::<Vec<_>>()
    )
}
fn metrics_json(m: &Metrics) -> JsonValue {
    json!({"input_rows":m.input_rows.to_string(),"output_rows":m.output_rows.to_string(),"late_rows":m.late_rows.to_string(),"batches":m.batches,"state_bytes":m.state_bytes,"state_logical_bytes":m.state_logical_bytes.to_string(),"state_disk_bytes":m.state_disk_bytes.to_string(),"watermark":m.watermark,"observed_at":now()})
}
fn graph_json(plan: &PhysicalPlan) -> JsonValue {
    json!({"version":1,"mode":format!("{:?}",plan.mode).to_lowercase(),"boundedness":format!("{:?}",plan.boundedness).to_lowercase(),"changelog":format!("{:?}",plan.changelog),"schema":schema_json(&plan.output_schema),"nodes":plan.nodes.iter().map(|n|json!({"id":n.id.to_string(),"label":n.label,"detail":n.detail,"inputs":n.inputs.iter().map(usize::to_string).collect::<Vec<_>>()})).collect::<Vec<_>>()})
}
fn explained_graph_json(p: &ExplainedPlan) -> JsonValue {
    let mut graph = graph_json(&p.plan);
    graph["logical_nodes"] = graph["nodes"].clone();
    graph["plan_kind"] = "physical".into();
    let e = &p.execution;
    graph["nodes"]=json!(e.nodes.iter().map(|n|json!({"id":n.id,"label":n.label,"detail":format!("{}{}",n.partition.map(|p|format!("分区 {p} · ")).unwrap_or_default(),n.detail),"inputs":e.edges.iter().filter(|e|e.consumer==n.id).map(|e|e.producer.clone()).collect::<std::collections::BTreeSet<_>>(),"partition":n.partition,"input_schemas":n.inputs.iter().map(schema_json).collect::<Vec<_>>(),"output_schema":schema_json(&n.output),"operator_ids":n.operator_ids})).collect::<Vec<_>>());
    graph["execution"] = json!({"version":1,"layout":e.layout,"parallelism":e.parallelism,"task_memory_bytes":e.task_memory_bytes.to_string(),"notes":e.notes,"edges":e.edges.iter().map(|e|json!({"id":e.id,"producer":e.producer,"consumer":e.consumer,"input_port":e.input_port,"distribution":e.distribution,"partition":e.partition,"blocking":e.blocking,"schema":schema_json(&e.schema)})).collect::<Vec<_>>()});
    graph
}
fn job_graph_json(view: &JobView) -> JsonValue {
    let mut graph = graph_json(&view.plan);
    if let Some(rel) = &view.relational_graph {
        graph["nodes"]=json!(rel.stages.iter().filter(|s|view.restored_from.is_none()||s.label=="Finalize").map(|s|json!({"id":format!("rel-{}",s.id),"label":s.label,"detail":format!("{}{} · {} rows · {} bytes",s.phase,s.partition.map(|p|format!(" · 分区 {p}")).unwrap_or_default(),s.rows,s.bytes),"inputs":if view.restored_from.is_some(){vec![]}else{rel.graph.edges.iter().filter(|e|e.consumer==s.id).map(|e|format!("rel-{}",e.producer)).collect::<Vec<_>>()},"worker_pid":s.process_id,"worker_id":s.worker_id})).collect::<Vec<_>>());
        return graph;
    }

    if matches!(
        view.checkpoint_scope,
        "multi_stage_change_aligned" | "keyed_stage_aligned"
    ) {
        if view.restored_from.is_some() && view.state.terminal() && view.placements.is_empty() {
            graph["nodes"] = json!([{"id":"reconcile-staged-output","label":"Reconcile","detail":"协调已决定的关系输出","inputs":[]}]);
            return graph;
        }
        if let Ok(execution) = if view.checkpoint_scope == "keyed_stage_aligned" {
            view.key_groups
                .ok_or_else(|| lume_core::Error::validation("missing fixed key groups"))
                .and_then(|groups| {
                    lume_application::ExecutionExplanation::keyed_stages(
                        &view.plan,
                        &view.config,
                        groups,
                    )
                })
        } else {
            lume_application::ExecutionExplanation::changing_stages(&view.plan, &view.config)
        } {
            let explained = lume_application::ExplainedPlan {
                plan: view.plan.as_ref().clone(),
                execution,
            };
            let mut planned = explained_graph_json(&explained);
            if let Some(nodes) = planned["nodes"].as_array_mut() {
                for node in nodes.iter_mut() {
                    if let Some(id) = node["id"]
                        .as_str()
                        .and_then(|s| s.strip_prefix("task-"))
                        .and_then(|s| s.split("-route-").next()?.parse::<usize>().ok())
                        && let Some(p) = view.placements.iter().find(|p| p.task_id == Some(id))
                    {
                        node["worker_pid"] = p.process_id.into();
                        node["worker_id"] = p.worker_id.clone().into();
                    }
                }
                for edge in &explained.execution.edges {
                    for node in nodes.iter_mut().filter(|n| n["id"] == edge.consumer) {
                        if let Some(inputs) = node["inputs"].as_array_mut() {
                            for input in inputs {
                                if *input == edge.producer {
                                    *input = edge.id.clone().into();
                                }
                            }
                        }
                    }
                    let producer = explained
                        .execution
                        .nodes
                        .iter()
                        .find(|n| n.id == edge.producer);
                    let label = if view.checkpoint_scope == "keyed_stage_aligned" {
                        if edge.distribution == "hash_stream"
                            || producer.is_some_and(|n| n.label.contains("Owner"))
                        {
                            "Hash RowOp Exchange"
                        } else if producer.is_some_and(|n| n.label.starts_with("Source")) {
                            "Arrow Exchange"
                        } else {
                            "RowOp Exchange"
                        }
                    } else if producer.is_some_and(|n| n.label.starts_with("Compute")) {
                        "RowOp Exchange"
                    } else {
                        "Arrow Exchange"
                    };
                    nodes.push(json!({"id":edge.id,"label":label,"detail":edge.distribution,"inputs":[edge.producer],"output_schema":schema_json(&edge.schema)}));
                }
            }
            return planned;
        }
    }
    let source = view.placements.iter().find(|p| p.role == TaskRole::Source);
    let compute = view.placements.iter().find(|p| p.role == TaskRole::Compute);
    let blocking = view.checkpoint_scope == "batch_final_commit";
    if view.checkpoint_scope == "multi_source_change_aligned"
        && view.placements.len() == 1
        && let Some(p) = compute.filter(|p| p.task_id.is_none())
    {
        graph["nodes"] = json!([{"id":"reconcile-output","label":"Reconcile",
            "detail":"协调已决定的关系输出","inputs":[],"worker_pid":p.process_id,"worker_id":p.worker_id}]);
        return graph;
    }
    if (view.plan.is_streaming_relational() && view.checkpoint_scope == "multi_source_aligned"
        || view.plan.is_streaming_changes()
            && view.checkpoint_scope == "multi_source_change_aligned")
        && let Ok(topology) = if view.plan.is_streaming_changes() {
            ExecutionGraph::changing_inputs(&view.plan)
        } else {
            ExecutionGraph::streaming_inputs(&view.plan)
        }
    {
        let anchors = topology
            .exchanges
            .iter()
            .filter_map(|e| {
                topology
                    .tasks
                    .iter()
                    .find(|t| t.id == e.producer)
                    .and_then(|t| t.operator_ids.last())
                    .map(|id| (id.to_string(), e.id.clone()))
            })
            .collect::<Vec<_>>();
        let original = graph["nodes"].as_array().expect("logical nodes");
        let mut nodes = vec![];
        for original in original {
            let mut node = original.clone();
            let id = node["id"].as_str().unwrap_or("").parse::<usize>().ok();
            let task = topology
                .tasks
                .iter()
                .find(|t| id.is_some_and(|id| t.operator_ids.contains(&id)));
            if let Some(p) = task.and_then(|t| {
                view.placements
                    .iter()
                    .find(|p| p.task_id == Some(t.id) && p.role == t.role)
            }) {
                node["worker_pid"] = p.process_id.into();
                node["worker_id"] = p.worker_id.clone().into();
            }
            if let Some(inputs) = node["inputs"].as_array_mut() {
                for parent in inputs {
                    if let Some((_, edge)) = anchors
                        .iter()
                        .find(|(anchor, _)| parent.as_str() == Some(anchor))
                    {
                        *parent = edge.clone().into();
                    }
                }
            }
            let anchor = node["id"].as_str().unwrap_or("").to_owned();
            nodes.push(node);
            if let Some((_, edge)) = anchors.iter().find(|(id, _)| id == &anchor) {
                nodes.push(json!({"id":edge,"label":"Arrow Exchange","detail":"Forward · global epoch · 2 MiB credit","inputs":[anchor]}));
            }
        }
        graph["nodes"] = json!(nodes);
        return graph;
    }
    if view.plan.mode == ExecutionMode::Batch
        && matches!(view.plan.source, SourcePlan::Relational(_))
        && view.restored_from.is_some()
    {
        let whole = view.placements.iter().find(|p| p.role == TaskRole::Whole);
        graph["nodes"] = json!([{"id":"restore-final","label":"Finalize","detail":"恢复已决定的多输入批结果","inputs":[],"worker_pid":whole.map(|p|p.process_id),"worker_id":whole.map(|p|p.worker_id.clone())}]);
        return graph;
    }
    if blocking && view.restored_from.is_some() && view.stages.len() == 1 {
        graph["nodes"] = json!([{"id":"restore-final","label":"Finalize","detail":"恢复已决定输出","inputs":[],"worker_pid":compute.map(|p|p.process_id),"worker_id":compute.map(|p|p.worker_id.clone())}]);
    } else if blocking || source.is_some() && compute.is_some() {
        let nodes = graph["nodes"].as_array_mut().expect("graph nodes");
        let source_ids = ExecutionGraph::source_operator_ids(&view.plan)
            .iter()
            .map(usize::to_string)
            .collect::<Vec<_>>();
        let anchor = source_ids.last().cloned().unwrap_or_else(|| "0".into());
        let after = nodes
            .iter()
            .position(|n| n["id"] == anchor)
            .map_or(1, |i| i + 1);
        for node in nodes.iter_mut() {
            let is_source = source_ids.iter().any(|id| node["id"] == *id);
            if let Some(placement) = if is_source { source } else { compute } {
                node["worker_pid"] = placement.process_id.into();
                node["worker_id"] = placement.worker_id.clone().into();
            }
            if !is_source && let Some(inputs) = node["inputs"].as_array_mut() {
                for input in inputs {
                    if *input == anchor {
                        *input = "exchange-0".into();
                    }
                }
            }
        }
        nodes.insert(after,if blocking{json!({"id":"exchange-0","label":"Blocking Shuffle","detail":view.hash_shuffle.as_ref().map_or("封存 Arrow · Stage 顺序调度".to_owned(),|p|format!("Hash v{} · {} 分区 · 1 个消费者",p.routing.version,p.routing.partitions)),"inputs":[anchor]})}else{json!({"id":"exchange-0","label":"Arrow Exchange","detail":"Forward · ordered byte credit · 2 MiB","inputs":[anchor]})});
    }
    if let Some(whole) = view.placements.iter().find(|p| p.role == TaskRole::Whole) {
        for node in graph["nodes"].as_array_mut().expect("graph nodes") {
            node["worker_pid"] = whole.process_id.into();
            node["worker_id"] = whole.worker_id.clone().into();
        }
    }
    if let Some(f) = &view.batch_fanout {
        let node_id = |stage: &BatchStage| match stage.kind {
            BatchStageKind::Source => "source".to_owned(),
            BatchStageKind::Compute { partition: Some(p) } => format!("partition-{p}"),
            BatchStageKind::Compute { partition: None } => format!("stage-{}", stage.id),
            BatchStageKind::Finalize => "finalize".to_owned(),
        };
        let mut nodes = vec![];
        for stage in &f.graph.stages {
            let inputs = f
                .graph
                .edges
                .iter()
                .filter(|e| e.consumer == stage.id)
                .map(|e| match e.kind {
                    BatchEdgeKind::HashMember { .. } => "exchange".into(),
                    BatchEdgeKind::Forward | BatchEdgeKind::PartitionMember { .. } => node_id(
                        f.graph
                            .stages
                            .iter()
                            .find(|s| s.id == e.producer)
                            .expect("validated DAG producer"),
                    ),
                })
                .collect::<Vec<String>>();
            match stage.kind {
                BatchStageKind::Source=>{
                    nodes.push(json!({"id":node_id(stage),"label":"Source","detail":"固定有界输入","inputs":inputs,"worker_pid":source.map(|p|p.process_id)}));
                    nodes.push(json!({"id":"exchange","label":"Blocking Shuffle","detail":format!("{} Hash 分区",f.partitions),"inputs":[node_id(stage)]}));
                },
                BatchStageKind::Compute{partition}=>{
                    let task=partition.and_then(|p|f.tasks.iter().find(|t|t.partition==p));
                    nodes.push(json!({"id":node_id(stage),"label":partition.map_or("Compute".into(),|p|format!("Compute {p}")),"detail":task.map_or("待部署".into(),|t|format!("{} · {} 行",t.phase,t.input_rows)),"inputs":inputs,"worker_pid":task.and_then(|t|t.process_id),"worker_id":task.and_then(|t|t.worker_id.as_ref())}));
                },
                BatchStageKind::Finalize=>nodes.push(json!({"id":node_id(stage),"label":"Finalize","detail":"全局计算与唯一输出提交","inputs":inputs,"worker_pid":compute.map(|p|p.process_id),"worker_id":compute.map(|p|p.worker_id.clone())})),
            }
        }
        graph["nodes"] = json!(nodes);
    }

    graph
}
async fn index(uri: Uri) -> Response {
    if uri.path().starts_with("/api/") {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({"code":"NotFound","message":"unknown Lume API resource"})),
        )
            .into_response();
    }
    let root =
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../web/lume-console/dist");
    let relative = uri.path().trim_start_matches('/');
    if relative.split('/').any(|part| part == "..") {
        return StatusCode::NOT_FOUND.into_response();
    }
    let path = if relative.is_empty() || !relative.contains('.') {
        root.join("index.html")
    } else {
        root.join(relative)
    };
    let mime = match path.extension().and_then(|e| e.to_str()) {
        Some("js") => "text/javascript",
        Some("css") => "text/css",
        Some("svg") => "image/svg+xml",
        Some("html") => "text/html; charset=utf-8",
        _ => "application/octet-stream",
    };
    match tokio::fs::read(path).await {
        Ok(body) => (
            [
                (header::CONTENT_TYPE, mime),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            body,
        )
            .into_response(),
        Err(_) => (
            StatusCode::NOT_FOUND,
            "Console bundle not found. Run npm install && npm run build in web/lume-console.",
        )
            .into_response(),
    }
}
fn job_json(view: &JobView, detail: bool) -> JsonValue {
    let mut value = json!({"id":view.id,"state":format!("{:?}",view.state).to_lowercase(),"mode":format!("{:?}",view.plan.mode).to_lowercase(),"name":view.plan.sink.as_ref().map_or("SQL query",|t|t.name.as_str()),"created_at":view.created_at,"finished_at":view.finished_at,"metrics":metrics_json(&view.metrics),"error":view.error.as_ref().map(error_json)});
    value["key_groups"] = view.key_groups.into();
    value["state_backend"] = match view.config.state.backend {
        StateBackend::Memory => "memory",
        StateBackend::Disk => "disk",
    }
    .into();
    value["restart_policy"] =
        json!({"attempts":view.restart_policy.attempts,"delay_ms":view.restart_policy.delay_ms});
    value["restart_count"] = view.restarts.len().into();
    if detail {
        value["batch_recovery"]=view.batch_recovery.as_ref().map_or(JsonValue::Null,|r|json!({"location":r.location,"revision":r.revision.to_string(),"phase":r.phase,"generation":r.generation,"retries":r.retries,"retry_limit":r.retry_limit,"coordinator_recoveries":r.coordinator_recoveries,"cancellation_requested":r.cancellation_requested}));
        value["durable_recovery"]=view.durable_recovery.as_ref().map_or(JsonValue::Null,|r|json!({"revision":r.revision.to_string(),"phase":r.phase,"coordinator_recoveries":r.coordinator_recoveries,"attempts_used":r.attempts_used,"attempt_limit":r.attempt_limit,"cancellation_requested":r.cancellation_requested,"stop_requested":r.stop_requested,"last_decision":r.last_decision}));
        value["distinct"] = view.plan.distinct.into();
        value["stage_failures"]=json!(view.stage_failures.iter().map(|s|json!({"stage":s.stage,"generation":s.generation,"phase":s.phase,"attempt":s.attempt,"error":s.error.as_ref().map(error_json)})).collect::<Vec<_>>());
        value["stages"]=json!(view.stages.iter().map(|s|json!({"stage":s.stage,"generation":s.generation,"phase":s.phase,"attempt":s.attempt,"partition":s.partition,"rows":s.rows.to_string(),"bytes":s.bytes.to_string(),"error":s.error.as_ref().map(error_json)})).collect::<Vec<_>>());
        value["batch_dag"]=view.batch_fanout.as_ref().map_or(JsonValue::Null,|f|json!({"version":1,"stages":f.graph.stages.iter().map(|s|json!({"id":s.id,"kind":match s.kind{BatchStageKind::Source=>"source",BatchStageKind::Compute{..}=>"compute",BatchStageKind::Finalize=>"finalize"},"input_schemas":s.inputs.iter().map(schema_json).collect::<Vec<_>>(),"output_schema":schema_json(&s.output)})).collect::<Vec<_>>(),"edges":f.graph.edges.iter().map(|e|json!({"id":e.id,"producer":e.producer,"consumer":e.consumer,"input_port":e.input_port,"distribution":match e.kind{BatchEdgeKind::Forward=>"forward",BatchEdgeKind::HashMember{..}=>"hash_member",BatchEdgeKind::PartitionMember{..}=>"partition_member"}})).collect::<Vec<_>>()}));
        value["batch_fanout"]=view.batch_fanout.as_ref().map_or(JsonValue::Null,|f|json!({"parallelism":f.parallelism,"partitions":f.partitions,"mode":f.mode,"tasks":f.tasks.iter().map(|t|json!({"partition":t.partition,"phase":t.phase,"attempt":t.attempt,"worker_id":t.worker_id,"process_id":t.process_id,"input_rows":t.input_rows.to_string(),"bytes":t.bytes.to_string(),"error":t.error.as_ref().map(error_json)})).collect::<Vec<_>>()}));
        value["hash_shuffle"]=view.hash_shuffle.as_ref().map_or(JsonValue::Null,|p|json!({"phase":p.phase,"hash_version":p.routing.version,"partition_count":p.routing.partitions,"keys":p.routing.keys,"consumer_tasks":view.batch_fanout.as_ref().map_or(1,|f|f.partitions),"partitions":p.partitions.iter().map(|part|json!({"partition":part.partition,"rows":part.rows.to_string(),"bytes":part.bytes.to_string(),"frames":part.frames.to_string()})).collect::<Vec<_>>()}));
        value["shuffle"]=view.shuffle.as_ref().map_or(JsonValue::Null,|p|json!({"phase":p.phase,"rows":p.rows.to_string(),"frames":p.frames.to_string(),"bytes":p.bytes.to_string()}));
        value["relational_stages"]=view.relational_graph.as_ref().map_or(JsonValue::Null,|g|json!(g.stages.iter().filter(|s|view.restored_from.is_none()||s.label=="Finalize").map(|s|json!({"id":s.id,"label":s.label,"partition":s.partition,"phase":s.phase,"attempt":s.attempt,"worker_id":s.worker_id,"process_id":s.process_id,"rows":s.rows.to_string(),"bytes":s.bytes.to_string()})).collect::<Vec<_>>()));
        value["joins"] = json!(view.joins.iter().map(|p|json!({"path":p.path,"kind":p.kind,"phase":p.phase,"algorithm":p.algorithm,"left_rows":p.left_rows.to_string(),"right_rows":p.right_rows.to_string(),"output_rows":p.output_rows.to_string(),"partitions":p.partitions,"spill_bytes":p.spill_bytes.to_string(),"peak_build_bytes":p.peak_build_bytes.to_string()})).collect::<Vec<_>>());
        value["sort"] = view.sort.as_ref().map_or(JsonValue::Null,|s|json!({"phase":s.phase,"input_rows":s.input_rows.to_string(),"output_rows":s.output_rows.to_string(),"buffer_budget_bytes":s.buffer_budget_bytes.to_string(),"peak_buffer_bytes":s.peak_buffer_bytes.to_string(),"spill_bytes":s.spill_bytes.to_string(),"spill_runs":s.spill_runs.to_string(),"merge_passes":s.merge_passes.to_string(),"active_spill_bytes":s.active_spill_bytes.to_string()}));
        value["restarts"] = json!(view.restarts.iter().map(|r|json!({"number":r.number,"phase":r.phase,"scheduled_at":r.scheduled_at,"started_at":r.started_at,"ready_at":r.ready_at,"restore_from":r.restore_from,"failure":error_json(&r.failure),"previous_placements":r.previous_placements.iter().map(|p|json!({"role":p.role.as_str(),"task_id":p.task_id,"worker_id":p.worker_id,"attempt_id":p.attempt_id,"process_id":p.process_id})).collect::<Vec<_>>()})).collect::<Vec<_>>());
        value["placement"]=view.placement.as_ref().map_or(JsonValue::Null,|p|json!({"worker_id":p.worker_id,"attempt_id":p.attempt_id,"process_id":p.process_id}));
        value["recovery_supported"] = view.recovery_supported.into();
        value["checkpoint_scope"] = view.checkpoint_scope.into();
        value["placements"]=json!(view.placements.iter().map(|p|json!({"role":p.role.as_str(),"task_id":p.task_id,"worker_id":p.worker_id,"attempt_id":p.attempt_id,"process_id":p.process_id})).collect::<Vec<_>>());
        value["exchanges"]=json!(view.exchanges.iter().map(|m|json!({"edge_id":m.edge_id,"pending_bytes":m.pending_bytes.to_string(),"capacity_bytes":m.capacity_bytes.to_string(),"granted_bytes":m.granted_bytes.to_string(),"produced_frames":m.produced_frames.to_string(),"acknowledged_frames":m.acknowledged_frames.to_string(),"backpressure_ms":m.backpressure_ms.to_string()})).collect::<Vec<_>>());
        value["sql"] = view.sql.clone().into();
        value["graph"] = job_graph_json(view);
        value["schema"] = schema_json(&view.plan.output_schema);
        value["rows"] = rows_json(&view.rows);
        value["output_files"] = json!(view.output_files);
        value["preview_truncated"] = view.preview_truncated.into();
        value["checkpoints"] = json!(
            view.checkpoints
                .iter()
                .map(|point| {
                    let mut value = checkpoint_json(point);
                    if !view.recovery_supported {
                        value["restorable"] = false.into();
                    }
                    value
                })
                .collect::<Vec<_>>()
        );
        value["restored_from"] = json!(view.restored_from);
        value["checkpoint_retention"] = json!(view.checkpoint_retention);
        value["snapshot_attempts"] = json!(
            view.snapshot_attempts
                .iter()
                .map(snapshot_attempt_json)
                .collect::<Vec<_>>()
        );
        value["checkpoint_cleanup"] = cleanup_json(view.checkpoint_cleanup.as_ref());
    }
    value
}
fn snapshot_attempt_json(attempt: &SnapshotAttempt) -> JsonValue {
    let phase = match attempt.phase {
        SnapshotAttemptPhase::Preparing => "preparing",
        SnapshotAttemptPhase::CommitDecided => "commit_decided",
        SnapshotAttemptPhase::Completed => "completed",
        SnapshotAttemptPhase::Failed => "failed",
        SnapshotAttemptPhase::RecoveryRequired => "recovery_required",
    };
    json!({"id":attempt.id,"kind":format!("{:?}",attempt.kind).to_lowercase(),"phase":phase,"started_at":attempt.started_at,"finished_at":attempt.finished_at,"location":attempt.location,"error":attempt.error.as_ref().map(error_json)})
}
fn cleanup_json(cleanup: Option<&CheckpointCleanup>) -> JsonValue {
    cleanup.map_or(JsonValue::Null, |cleanup| {
        json!({"unlinked_files":cleanup.unlinked_files.to_string(),"unlinked_bytes":cleanup.unlinked_bytes.to_string(),"error":cleanup.error.as_ref().map(error_json)})
    })
}
fn submission_json(s: &Submission) -> JsonValue {
    let results = s
        .results
        .iter()
        .map(|r| match r {
            StatementResult::Acknowledged(message) => {
                json!({"kind":"acknowledged","message":message})
            }
            StatementResult::Data { schema, rows } => {
                json!({"kind":"rows","schema":schema_json(schema),"rows":rows_json(rows)})
            }
            StatementResult::Explain(plan) => json!({"kind":"explain","graph":graph_json(plan)}),
            StatementResult::ExecutionExplain(plan) => {
                json!({"kind":"explain","graph":explained_graph_json(plan)})
            }
        })
        .collect::<Vec<_>>();
    let mut value = json!({"id":s.id,"job_ids":s.job_ids,"results":results});
    if let Some(error) = &s.error {
        let object = value.as_object_mut().unwrap();
        object.extend(error_json(error).as_object().unwrap().clone());
    }
    value
}
fn sql_response(s: &Submission, service: &JobService, request_instance: Option<&str>) -> JsonValue {
    let mut value = submission_json(s);
    value["persistent"] = service.sql_persistent().into();
    value["instance_id"] = service.instance_id().into();
    value["origin_instance_id"] = service.sql_origin(&s.id).into();
    value["request_instance_id"] = request_instance.unwrap_or(service.instance_id()).into();
    value
}
fn control_json(op: &ControlOperation, instance: &str) -> JsonValue {
    let state = match op.state {
        OperationState::RecoveryRequired => "recovery_required".into(),
        other => format!("{other:?}").to_lowercase(),
    };
    let outcome = op.outcome.map(|outcome| match outcome {
        ControlOutcome::SnapshotCreated => "snapshot_created".into(),
        ControlOutcome::AlreadyTerminal => "already_terminal".into(),
        ControlOutcome::RecoveryRequired => "recovery_required".into(),
        other => format!("{other:?}").to_lowercase(),
    });
    let snapshot = op.snapshot.as_ref().map(|info| {
        let mut value = checkpoint_json(info);
        // This immutable receipt describes the completed action. Current
        // retention/latest eligibility belongs to the job's live snapshot view.
        value.as_object_mut().unwrap().remove("restorable");
        value
    });
    json!({"revision":op.revision.to_string(),"id":op.id,"operation_id":op.id,"instance_id":instance,"kind":format!("{:?}",op.kind).to_lowercase(),"action":format!("{:?}",op.kind).to_lowercase(),"state":state,"job_id":op.job_id,"job_ids":[op.job_id],"results":[],"created_at":op.created_at,"started_at":op.started_at,"finished_at":op.finished_at,"snapshot_id":op.snapshot_id,"snapshot":snapshot,"attempt":op.attempt.as_ref().map(snapshot_attempt_json),"restore_from":op.restore_from,"outcome":outcome,"job_state_at_completion":op.job_state.map(|s|format!("{s:?}").to_lowercase()),"error":op.error.as_ref().map(error_json)})
}
pub async fn serve(
    address: &str,
    service: Arc<JobService>,
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    let app = Router::new()
        .route("/api/v1/cluster", get(cluster))
        .route("/api/v1/workers", get(workers))
        .route("/api/v1/sql/sessions", post(create_session))
        .route(
            "/api/v1/sql/sessions/{id}",
            get(session_info).delete(close_session),
        )
        .route("/api/v1/sql/sessions/{id}/statements", post(statements))
        .route("/api/v1/checkpoints/dispose", post(dispose_savepoint))
        .route("/api/v1/sql/explain", post(explain))
        .route("/api/v1/jobs", get(jobs))
        .route("/api/v1/jobs/restore", post(restore))
        .route("/api/v1/jobs/{id}", get(job))
        .route("/api/v1/jobs/{id}/graph", get(graph))
        .route("/api/v1/jobs/{id}/metrics", get(metrics))
        .route("/api/v1/jobs/{id}/checkpoints", get(checkpoints))
        .route("/api/v1/jobs/{id}/actions", post(action))
        .route("/api/v1/operations/{id}", get(operation))
        .route("/api/v1/operations/{id}/results", get(operation_results))
        .fallback(index)
        .layer(DefaultBodyLimit::max(512 * 1024))
        .with_state(service.clone());
    let listener = tokio::net::TcpListener::bind(address).await?;
    println!("Lume Console http://{}", listener.local_addr()?);
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = tokio::signal::ctrl_c().await;
            service.cancel_all();
        })
        .await?;
    Ok(())
}
fn control_response(
    op: &ControlOperation,
    service: &JobService,
    request_instance: Option<&str>,
) -> JsonValue {
    let mut value = control_json(op, service.instance_id());
    value["persistent"] = service.controls_persistent().into();
    value["origin_instance_id"] = service
        .control_origin(&op.id)
        .map_or(JsonValue::Null, Into::into);
    value["request_instance_id"] = request_instance.unwrap_or(service.instance_id()).into();
    value
}
async fn cluster(State(service): State<Arc<JobService>>) -> Json<JsonValue> {
    let jobs = service.jobs();
    let external = service.external_workers();
    let restart = service.restart_policy();
    let mut value = json!({"name":"Lume","version":env!("CARGO_PKG_VERSION"),"mode":if external {"coordinator"}else{"local"},"instance_id":service.instance_id(),"workers":service.workers().len(),"jobs":jobs.len(),"running_jobs":jobs.iter().filter(|j|!j.state.terminal()).count(),"capabilities":{"sql_dialect":"flink-2.0-subset","checkpoint":service.recovery_enabled(),"savepoint":service.recovery_enabled(),"checkpoint_scope":service.checkpoint_scope(),"external_workers":external,"execution_layout":service.execution_layout(),"distributed":matches!(service.execution_layout(),"source_compute"|"batch_stages"|"change_stages"|"keyed_stages")}});
    value["restart_policy"] = json!({"attempts":restart.attempts,"delay_ms":restart.delay_ms});
    value["capabilities"]["restore"] = service.restore_enabled().into();
    value["capabilities"]["key_groups"] = service.state_key_groups().into();
    value["capabilities"]["durable_jobs"] = service.durable_jobs().into();
    value["capabilities"]["admission_fencing"] = service.fences_admission().into();
    value["capabilities"]["durable_controls"] = service.controls_persistent().into();
    value["capabilities"]["durable_sql"] = service.sql_persistent().into();
    value["capabilities"]["sql_session_lifecycle"] = true.into();
    value["capabilities"]["savepoint_disposal"] =
        (!matches!(service.execution_layout(), "change_stages" | "keyed_stages")).into();
    let (active, retained_closed) = service.sql_session_counts();
    value["sql_sessions"] = json!({"active":active,"retained_closed":retained_closed});
    Json(value)
}
async fn workers(State(service): State<Arc<JobService>>) -> Json<JsonValue> {
    Json(
        json!({"items":service.workers().iter().map(|w|json!({"id":w.id,"state":w.state,"parallelism":1,"endpoint":w.endpoint,"instance_id":w.instance_id,"process_id":w.process_id,"slots":w.slots,"active_tasks":w.active_tasks,"memory_bytes":w.memory_bytes.map(|b|b.to_string()),"reserved_bytes":w.reserved_bytes.map(|b|b.to_string()),"observed_at":w.observed_at})).collect::<Vec<_>>()}),
    )
}
fn session_json(view: &SqlSessionView, service: &JobService) -> JsonValue {
    json!({"id":view.id,"persistent":service.sql_persistent(),"instance_id":service.instance_id(),
        "state":if view.closed.is_some(){"closed"}else{"open"},"created_at":view.lease.created_at,"last_activity_at":view.lease.last_activity_at,"idle_timeout_ms":view.lease.idle_timeout_ms,"expires_at":view.lease.expires_at(),
        "closed_at":view.closed.as_ref().map(|c|c.closed_at),"close_reason":view.closed.as_ref().map(|c|match c.reason {SqlSessionCloseReason::Manual=>"manual",SqlSessionCloseReason::IdleTimeout=>"idle_timeout"}),
        "mode":view.session.as_ref().map(|s|format!("{:?}",s.config.mode).to_lowercase()),
        "tables":view.session.as_ref().map(|s|s.catalog.tables().iter().map(|t|json!({"name":t.name,"schema":schema_json(&t.schema)})).collect::<Vec<_>>()).unwrap_or_default()})
}
async fn create_session(
    State(service): State<Arc<JobService>>,
) -> std::result::Result<Json<JsonValue>, ApiError> {
    let id = service.create_session()?;
    Ok(Json(session_json(
        &service.sql_session_view(&id)?,
        &service,
    )))
}
async fn session_info(
    State(service): State<Arc<JobService>>,
    Path(id): Path<String>,
) -> std::result::Result<Json<JsonValue>, ApiError> {
    Ok(Json(session_json(
        &service.sql_session_view(&id)?,
        &service,
    )))
}
async fn close_session(
    State(service): State<Arc<JobService>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> std::result::Result<Json<JsonValue>, ApiError> {
    let closed = service.close_sql_session(&id, instance_header(&headers)?)?;
    let view = SqlSessionView {
        id,
        lease: closed.lease.clone(),
        session: None,
        closed: Some(closed),
    };
    Ok(Json(session_json(&view, &service)))
}
#[derive(Deserialize)]
struct SqlRequest {
    sql: String,
    session_id: Option<String>,
}
async fn statements(
    State(service): State<Arc<JobService>>,
    Path(session_id): Path<String>,
    headers: HeaderMap,
    Json(request): Json<SqlRequest>,
) -> std::result::Result<(StatusCode, Json<JsonValue>), ApiError> {
    let key = request_key(&headers)?;
    service.check_sql_instance(instance_header(&headers)?, &session_id, &request.sql, key)?;
    let s = service.submit(&session_id, &request.sql, key)?;
    Ok((
        s.error.as_ref().map_or(StatusCode::ACCEPTED, error_status),
        Json(sql_response(&s, &service, instance_header(&headers)?)),
    ))
}
async fn explain(
    State(service): State<Arc<JobService>>,
    Json(request): Json<SqlRequest>,
) -> std::result::Result<Json<JsonValue>, ApiError> {
    Ok(Json(
        json!({"plans":service.explain(request.session_id.as_deref(),&request.sql)?.iter().map(explained_graph_json).collect::<Vec<_>>()}),
    ))
}
async fn jobs(State(service): State<Arc<JobService>>) -> Json<JsonValue> {
    Json(json!({"items":service.jobs().iter().map(|view|job_json(view,false)).collect::<Vec<_>>()}))
}
async fn job(
    State(service): State<Arc<JobService>>,
    Path(id): Path<String>,
) -> std::result::Result<Json<JsonValue>, ApiError> {
    Ok(Json(job_json(&service.job(&id)?, true)))
}
async fn graph(
    State(service): State<Arc<JobService>>,
    Path(id): Path<String>,
) -> std::result::Result<Json<JsonValue>, ApiError> {
    Ok(Json(job_graph_json(&service.job(&id)?)))
}
async fn metrics(
    State(service): State<Arc<JobService>>,
    Path(id): Path<String>,
) -> std::result::Result<Json<JsonValue>, ApiError> {
    Ok(Json(metrics_json(&service.job(&id)?.metrics)))
}
#[derive(Deserialize)]
struct ActionRequest {
    action: String,
}
async fn action(
    State(service): State<Arc<JobService>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(request): Json<ActionRequest>,
) -> std::result::Result<(StatusCode, Json<JsonValue>), ApiError> {
    let kind = match request.action.as_str() {
        "cancel" => OperationKind::Cancel,
        "checkpoint" => OperationKind::Checkpoint,
        "savepoint" => OperationKind::Savepoint,
        "stop" => OperationKind::Stop,
        _ => {
            return Err(Error::unsupported(format!(
                "job action '{}' is not implemented",
                request.action
            ))
            .into());
        }
    };
    service.check_control_instance(
        instance_header(&headers)?,
        &format!("job:{id}"),
        &format!("{kind:?}"),
        request_key(&headers)?,
    )?;
    let operation = service.control(&id, kind, request_key(&headers)?)?;
    Ok((
        StatusCode::ACCEPTED,
        Json(control_response(
            &operation,
            &service,
            instance_header(&headers)?,
        )),
    ))
}
fn checkpoint_json(info: &CheckpointInfo) -> JsonValue {
    json!({"id":info.id,"location":info.location,"kind":format!("{:?}",info.kind).to_lowercase(),"source_offset":info.source_offset.to_string(),"source_partitions":info.source_partitions.iter().map(|partition|json!({"source":partition.source,"partition":partition.partition,"next_offset":partition.next_offset.to_string(),"stop_offset":partition.stop_offset.map(|offset|offset.to_string())})).collect::<Vec<_>>(),"bytes":info.bytes,"metadata_bytes":info.metadata_bytes,"state_bytes":info.state_bytes,"sink_bytes":info.sink_bytes,"created_at":info.created_at,"state":"completed","is_latest":info.is_latest,"restorable":info.is_latest})
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DisposalRequest {
    location: String,
}
async fn dispose_savepoint(
    State(service): State<Arc<JobService>>,
    headers: HeaderMap,
    Json(request): Json<DisposalRequest>,
) -> std::result::Result<Json<JsonValue>, ApiError> {
    let key = request_key(&headers)?
        .ok_or_else(|| Error::validation("savepoint disposal requires an Idempotency-Key"))?;
    let (sender, receiver) = tokio::sync::oneshot::channel();
    service.dispatch_disposal(
        request.location,
        key.into(),
        Box::new(move |result| {
            let _ = sender.send(result);
        }),
    )?;
    let r = receiver.await.map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "checkpoint disposal background task ended without a result",
        )
    })??;
    Ok(Json(
        json!({"state":"disposed","key":r.key,"location":r.location,"checkpoint_id":r.checkpoint_id.to_string(),"completed_at":r.completed_at,"reclaimed_files":r.reclaimed_files.to_string(),"reclaimed_bytes":r.reclaimed_bytes.to_string(),"retained_files":r.retained_files}),
    ))
}
async fn checkpoints(
    State(service): State<Arc<JobService>>,
    Path(id): Path<String>,
) -> std::result::Result<Json<JsonValue>, ApiError> {
    let view = service.job(&id)?;
    Ok(Json(json!({
        "items":view.checkpoints.iter().map(|p|{let mut value=checkpoint_json(p);if !view.recovery_supported{value["restorable"]=false.into();}value}).collect::<Vec<_>>(),
        "attempts":view.snapshot_attempts.iter().map(snapshot_attempt_json).collect::<Vec<_>>(),
        "retain_periodic":view.checkpoint_retention,
        "cleanup":cleanup_json(view.checkpoint_cleanup.as_ref()),
    })))
}
#[derive(Deserialize)]
struct RestoreRequest {
    location: String,
    parallelism: Option<u16>,
}
async fn restore(
    State(service): State<Arc<JobService>>,
    headers: HeaderMap,
    Json(request): Json<RestoreRequest>,
) -> std::result::Result<(StatusCode, Json<JsonValue>), ApiError> {
    service.check_control_instance(
        instance_header(&headers)?,
        "restore",
        &restore_payload(&request.location, request.parallelism),
        request_key(&headers)?,
    )?;
    Ok((
        StatusCode::ACCEPTED,
        Json(control_response(
            &service.restore_control_with_parallelism(
                &request.location,
                request_key(&headers)?,
                request.parallelism,
            )?,
            &service,
            instance_header(&headers)?,
        )),
    ))
}
async fn operation(
    State(service): State<Arc<JobService>>,
    Path(id): Path<String>,
) -> std::result::Result<Json<JsonValue>, ApiError> {
    let op = service.operation(&id)?;
    if let Some(control) = op.control {
        return Ok(Json(control_response(&control, &service, None)));
    }
    let mut value = sql_response(&op.submission, &service, None);
    value["state"] = format!("{:?}", op.state).to_lowercase().into();
    value["kind"] = "sql".into();
    value["instance_id"] = service.instance_id().into();
    Ok(Json(value))
}
async fn operation_results(
    State(service): State<Arc<JobService>>,
    Path(id): Path<String>,
) -> std::result::Result<Json<JsonValue>, ApiError> {
    let op = service.operation(&id)?;
    let values = op
        .submission
        .job_ids
        .iter()
        .map(|id| service.job(id).map(|j| job_json(&j, true)))
        .collect::<Result<Vec<_>>>()?;
    Ok(Json(
        json!({"results":submission_json(&op.submission)["results"],"jobs":values,"operation":op.control.as_ref().map(|control|control_json(control,service.instance_id()))}),
    ))
}

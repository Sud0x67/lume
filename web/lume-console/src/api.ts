export type SchemaField = { name: string; type: string; nullable: boolean; computed?: boolean };
export type Metrics = {
  input_rows: string;
  output_rows: string;
  late_rows: string;
  batches: number;
  state_bytes: number;
  state_logical_bytes?: string;
  state_disk_bytes?: string;
  watermark: number | null;
  observed_at: number;
};
export type PlanNode = {
  worker_pid?:number;
  worker_id?:string;
  id: string;
  label: string;
  detail: string;
  inputs: string[];
};
export type Graph = {
  version: number;
  mode: string;
  boundedness: string;
  changelog: string;
  schema: SchemaField[];
  nodes: PlanNode[];
  logical_nodes?: PlanNode[];
  plan_kind?: "physical";
  execution?: {
    version: number;
    layout: string;
    parallelism: number;
    task_memory_bytes: string;
    notes: string[];
    edges: { id: string; producer: string; consumer: string; input_port: number; distribution: string; partition: number|null; blocking: boolean; schema: SchemaField[] }[];
  };
};
export type Diagnostic = {
  code: string;
  message: string;
  span?: { line: number; column: number; offset: number } | null;
};
export type Checkpoint = {
  id: number;
  location: string;
  kind: string;
  source_offset: string;
  source_partitions?: {
    source: string;
    partition: number;
    next_offset: string;
    stop_offset: string | null;
  }[];
  bytes: number;
  metadata_bytes?: number;
  state_bytes?: number;
  sink_bytes?: number;
  created_at: number;
  state: string;
  restorable?: boolean;
  is_latest?: boolean;
};
export type SnapshotAttempt = {
  id: number;
  kind: string;
  phase: "preparing" | "commit_decided" | "completed" | "failed" | "recovery_required";
  started_at: number;
  finished_at: number | null;
  location: string | null;
  error: Diagnostic | null;
};
export type Job = {
  durable_recovery?:{revision:string;phase:string;coordinator_recoveries:number;attempts_used:number;attempt_limit:number;cancellation_requested:boolean;stop_requested:boolean;last_decision:string|null}|null;
  batch_recovery?:{location:string;revision:string;phase:string;generation:number;retries:number;retry_limit:number;coordinator_recoveries:number;cancellation_requested:boolean}|null;
  stage_failures?:{stage:number;generation:number;phase:string;attempt:string|null;error:Diagnostic|null}[];
  stages?:{stage:number;generation:number;phase:string;attempt:string|null;partition:string|null;rows:string;bytes:string;error:Diagnostic|null}[];
  batch_fanout?:{parallelism:number;partitions:number;mode:string;tasks:{partition:number;phase:string;attempt:string|null;worker_id:string|null;process_id:number|null;input_rows:string;bytes:string;error:{code:string;message:string}|null}[]}|null;
  hash_shuffle?:{phase:string;hash_version:number;partition_count:number;consumer_tasks:number;keys:number[];partitions:{partition:number;rows:string;bytes:string;frames:string}[]}|null;
  shuffle?:{phase:string;rows:string;frames:string;bytes:string}|null;
  distinct?: boolean;
  relational_stages?:{id:number;partition?:number|null;label:string;phase:string;attempt:string|null;worker_id:string|null;process_id:number|null;rows:string;bytes:string}[]|null;
  joins?:{path:string;kind:string;phase:string;algorithm:string;left_rows:string;right_rows:string;output_rows:string;partitions:number;spill_bytes:string;peak_build_bytes:string}[];
  sort?:{phase:string;input_rows:string;output_rows:string;buffer_budget_bytes:string;peak_buffer_bytes:string;spill_bytes:string;spill_runs:string;merge_passes:string;active_spill_bytes:string}|null;
  restart_count?:number;
  restart_policy?:{attempts:number;delay_ms:number};
  restarts?:{number:number;phase:string;scheduled_at:number;started_at:number|null;ready_at:number|null;restore_from:string|null;failure:Diagnostic;previous_placements:{role:string;worker_id:string;attempt_id:string;process_id:number}[]}[];
  placements?:{role:string;worker_id:string;attempt_id:string;process_id:number}[];
  recovery_supported?:boolean;
  checkpoint_scope?:string;
  key_groups?:number|null;
  exchanges?:{edge_id:string;pending_bytes:string;capacity_bytes:string;granted_bytes:string;produced_frames:string;acknowledged_frames:string;backpressure_ms:string}[];
  placement?: {worker_id:string;attempt_id:string;process_id:number}|null;
  id: string;
  name: string;
  state: string;
  mode: string;
  state_backend?: "memory" | "disk";
  created_at: number;
  finished_at: number | null;
  metrics: Metrics;
  error: Diagnostic | null;
  sql?: string;
  graph?: Graph;
  schema?: SchemaField[];
  rows?: unknown[][];
  output_files?: string[];
  preview_truncated?: boolean;
  checkpoints?: Checkpoint[];
  checkpoint_retention?: number;
  snapshot_attempts?: SnapshotAttempt[];
  checkpoint_cleanup?: {
    unlinked_files: string;
    unlinked_bytes: string;
    error: Diagnostic | null;
  } | null;
  restored_from?: string | null;
};
export type Cluster = {
  instance_id: string;
  name: string;
  version: string;
  mode: string;
  workers: number;
  jobs: number;
  running_jobs: number;
  capabilities: {
    checkpoint: boolean;
    savepoint: boolean;
    restore?:boolean;
    key_groups?:number|null;
    durable_jobs?:boolean;
    durable_controls?:boolean;
    durable_sql?:boolean;
    sql_session_lifecycle?:boolean;
    savepoint_disposal?:boolean;
    distributed: boolean;
    sql_dialect: string;
  };
};
export type Worker = {
  id:string;state:string;endpoint:string|null;instance_id:string|null;process_id:number|null;
  slots:number|null;active_tasks:number|null;memory_bytes:string|null;reserved_bytes:string|null;observed_at:number|null;
};
export type Submission = {
  persistent?:boolean;
  instance_id?:string;
  request_instance_id?:string;
  code?:string;
  message?:string;
  span?:Diagnostic["span"];
  id: string;
  job_ids: string[];
  results: {
    kind: string;
    message?: string;
    graph?: Graph;
    schema?: SchemaField[];
    rows?: unknown[][];
  }[];
};
export class ApiError extends Error {
  diagnostic: Diagnostic;
  status: number;
  payload:unknown;
  constructor(diagnostic: Diagnostic,status=0,payload:unknown=diagnostic) {
    super(diagnostic.message);
    this.diagnostic = diagnostic;
    this.status=status;
    this.payload=payload;
  }
}
export async function request<T>(
  path: string,
  body?: unknown,
  key?: string,
  instance?: string,
  timeoutMs?: number,
  method?: "GET" | "POST" | "DELETE",
): Promise<T> {
  const response = await fetch(`/api/v1${path}`, {
    ...(timeoutMs ? {signal:AbortSignal.timeout(timeoutMs)} : {}),
    method: method ?? (body === undefined ? "GET" : "POST"),
    headers: {
      "Content-Type": "application/json",
      ...(key ? { "Idempotency-Key": key } : {}),
      ...(instance ? {"Lume-Instance-Id":instance} : {}),
    },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  const data = await response.json();
  if (!response.ok) throw new ApiError(data,response.status,data);
  return data as T;
}
export type SqlSessionInfo = {
  id: string;
  state?: "open" | "closed";
  created_at?: number;
  last_activity_at?: number;
  idle_timeout_ms?: number | null;
  expires_at?: number | null;
  closed_at?: number | null;
  close_reason?: "manual" | "idle_timeout" | null;
  tables?: { name: string; schema: SchemaField[] }[];
};
export function closeSqlSession(id: string, instance: string) {
  return request<SqlSessionInfo>(`/sql/sessions/${id}`, undefined, undefined, instance, 15000, "DELETE");
}
export const terminal = (state: string) =>
  ["succeeded", "failed", "cancelled", "stopped"].includes(state);
export type ControlOperation = {
  persistent?:boolean;
  origin_instance_id?:string|null;
  request_instance_id?:string;
  revision:string;
  id:string;
  instance_id:string;
  kind:"cancel"|"checkpoint"|"savepoint"|"stop"|"restore";
  state:"accepted"|"running"|"succeeded"|"failed"|"cancelled"|"superseded"|"recovery_required";
  job_id:string;
  job_ids:string[];
  created_at:number;
  started_at:number|null;
  finished_at:number|null;
  snapshot:Checkpoint|null;
  attempt:SnapshotAttempt|null;
  outcome:string|null;
  error:Diagnostic|null;
};
export const operationTerminal=(state:string)=>!["accepted","running"].includes(state);

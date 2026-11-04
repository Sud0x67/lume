#!/usr/bin/env bash
# Sequential local acceptance driver: standard (non-Kafka, non-Flink) suites first.
# Results appended to test-results/local-acceptance-run.jsonl
set -u
cd /home/bobo/code/lume
mkdir -p test-results
LOG=test-results/local-acceptance-run.jsonl
: > "$LOG"

SCRIPTS=(
  acceptance.py
  recovery_acceptance.py
  disk_state_acceptance.py
  retention_acceptance.py
  control_acceptance.py
  durable_controls_acceptance.py
  durable_controls_browser.py
  sql_journal_acceptance.py
  sql_journal_browser.py
  cluster_acceptance.py
  pipeline_acceptance.py
  barrier_acceptance.py
  input_gate_acceptance.py
  cumulate_acceptance.py
  cumulate_browser.py
  interval_acceptance.py
  interval_browser.py
  stream_union_acceptance.py
  multi_source_network_acceptance.py
  network_checkpoint_compatibility.py
  network_control_recovery.py
  relational_time_acceptance.py
  relational_time_browser.py
  batch_relational_time_acceptance.py
  batch_relational_time_browser.py
  stream_join_acceptance.py
  stream_join_browser.py
  restart_acceptance.py
  sort_acceptance.py
  batch_acceptance.py
  batch_coordinator_acceptance.py
  hash_shuffle_acceptance.py
  parallel_batch_acceptance.py
  automatic_batch_acceptance.py
  join_acceptance.py
  worker_join_acceptance.py
  relational_batch_acceptance.py
  parallel_join_acceptance.py
  broadcast_join_acceptance.py
  concurrent_relational_acceptance.py
  coordinator_acceptance.py
  distinct_acceptance.py
  computed_acceptance.py
  browser_acceptance.py
  file_staging_acceptance.py
  disposal_acceptance.py
  disposal_browser.py
  admission_fencing_acceptance.py
  keyed_worker_acceptance.py
  keyed_sql_acceptance.py
  owner_exchange_acceptance.py
  keyed_stages_acceptance.py
  change_graph_acceptance.py
  change_task_acceptance.py
  change_sql_acceptance.py
  worker_changes_acceptance.py
  durable_changes_acceptance.py
  network_changes_acceptance.py
  worker_stages_acceptance.py
  durable_stages_acceptance.py
  global_change_stages_acceptance.py
  mixed_stages_acceptance.py
  retract_join_kernel_acceptance.py
  retract_aggregate_acceptance.py
  change_stages_acceptance.py
  sql_session_acceptance.py
  explain_acceptance.py
  cte_acceptance.py
  shared_cte_acceptance.py
  union_acceptance.py
  using_join_acceptance.py
)

for s in "${SCRIPTS[@]}"; do
  echo "RUN $s" >&2
  out=$(timeout 900 python3 "scripts/$s" 2>&1)
  rc=$?
  status="failed"
  # Most scripts emit a JSON with "status": "passed"
  if [ $rc -eq 0 ] && echo "$out" | grep -qE '"status": *"passed"'; then
    status="passed"
  fi
  printf '{"script":"%s","status":"%s","rc":%d}\n' "$s" "$status" "$rc" >> "$LOG"
  if [ "$status" != "passed" ]; then
    echo "$out" > "test-results/failed-$s.log"
  fi
  echo "DONE $s -> $status" >&2
done
echo "ALL_STANDARD_DONE" >&2

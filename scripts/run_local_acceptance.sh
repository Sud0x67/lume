#!/usr/bin/env bash
# Sequential local acceptance driver for the standard (non-Kafka, non-Flink)
# suites. Each suite is judged by its process exit code: the acceptance scripts
# use assertions internally, so rc==0 means every assertion held. Output of a
# failed suite is kept under test-results/failed-<script>.log; successful
# suites only log start/duration to keep the tree small.
#
# Usage: scripts/run_local_acceptance.sh
# Writes: test-results/local-acceptance-run.jsonl (one JSON row per suite)
# Exit:   0 only when all suites pass
set -u
cd "$(dirname "$0")/.." || exit 1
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
  durable_keyed_acceptance.py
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
  sql_session_acceptance.py
  explain_acceptance.py
  cte_acceptance.py
  shared_cte_acceptance.py
  union_acceptance.py
  using_join_acceptance.py
  keyed_disposal_acceptance.py
)

FAIL=0
for s in "${SCRIPTS[@]}"; do
  if [ ! -f "scripts/$s" ]; then
    printf '{"script":"%s","status":"missing","rc":127}\n' "$s" | tee -a "$LOG" >&2
    FAIL=1
    continue
  fi
  echo "RUN $s" >&2
  start=$(date +%s)
  out=$(timeout 1800 python3 "scripts/$s" 2>&1)
  rc=$?
  duration=$(( $(date +%s) - start ))
  if [ "$rc" -eq 0 ]; then
    status="passed"
  else
    status="failed"
    FAIL=1
    printf '%s\n' "$out" > "test-results/failed-$s.log"
  fi
  printf '{"script":"%s","status":"%s","rc":%d,"duration_s":%d}\n' \
    "$s" "$status" "$rc" "$duration" >> "$LOG"
  echo "DONE $s -> $status (${duration}s)" >&2
done
echo "ALL_STANDARD_DONE" >&2
exit "$FAIL"

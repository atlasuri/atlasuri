#!/usr/bin/env bash
set -euo pipefail

RUN_CHAOS=1
if [ "${1:-}" = "--no-chaos" ]; then
  RUN_CHAOS=0
elif [ "${1:-}" = "--chaos" ] || [ -z "${1:-}" ]; then
  RUN_CHAOS=1
else
  echo "Usage: $0 [--chaos|--no-chaos]" >&2
  exit 1
fi

LOCAL_PORT="${EVENTO_PORT_FORWARD_PORT:-18080}"
BASE_URL="http://127.0.0.1:${LOCAL_PORT}"
PF_PID=""

require_cmd() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "ERROR: Required command '$1' was not found in PATH." >&2
    exit 1
  fi
}

require_cmd kubectl
require_cmd curl
require_cmd python3

cleanup() {
  if [ -n "${PF_PID}" ] && kill -0 "${PF_PID}" 2>/dev/null; then
    kill "${PF_PID}" 2>/dev/null || true
    wait "${PF_PID}" 2>/dev/null || true
  fi
}
trap cleanup EXIT

start_port_forward() {
  cleanup
  kubectl -n evento port-forward svc/evento-manager "${LOCAL_PORT}:8080" >/tmp/evento-kind-pf.log 2>&1 &
  PF_PID=$!
  for _ in $(seq 1 30); do
    if curl -fsS "${BASE_URL}/api/status" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "ERROR: Port-forward to svc/evento-manager did not become ready." >&2
  cat /tmp/evento-kind-pf.log >&2 || true
  exit 1
}

wait_for_workers_available() {
  local expected="$1"
  for _ in $(seq 1 40); do
    if curl -fsS "${BASE_URL}/api/v1/cluster/topology" | python3 -c "
import json, sys
d = json.load(sys.stdin)
workers = [w for m in d['managers'] for w in m['workers'] if w['availability_state'] == 'available']
sys.exit(0 if len(workers) >= int(sys.argv[1]) else 1)
" "${expected}"; then
      return 0
    fi
    sleep 2
  done
  echo "ERROR: Expected at least ${expected} available workers in cluster topology." >&2
  curl -sS "${BASE_URL}/api/v1/cluster/topology" >&2 || true
  exit 1
}

wait_for_online_leader() {
  for _ in $(seq 1 20); do
    if curl -fsS "${BASE_URL}/api/v1/cluster/topology" | python3 -c "
import json, sys
t = json.load(sys.stdin)
online_mgrs = [m for m in t['managers'] if m['liveness'] == 'online']
leaders = [m for m in online_mgrs if m['is_scheduler_leader']]
sys.exit(0 if len(online_mgrs) >= 2 and len(leaders) == 1 else 1)
"; then
      return 0
    fi
    sleep 2
  done
  echo "ERROR: Expected >= 2 online managers with exactly 1 online leader." >&2
  curl -sS "${BASE_URL}/api/v1/cluster/topology" >&2 || true
  exit 1
}

wait_for_workers_exact() {
  local expected="$1"
  for _ in $(seq 1 30); do
    if curl -fsS "${BASE_URL}/api/v1/cluster/topology" | python3 -c "
import json, sys
d = json.load(sys.stdin)
sys.exit(0 if d['summary']['workers_online'] == int(sys.argv[1]) else 1)
" "${expected}"; then
      return 0
    fi
    sleep 2
  done
  echo "ERROR: Expected workers_online == ${expected} in cluster topology." >&2
  curl -sS "${BASE_URL}/api/v1/cluster/topology" >&2 || true
  exit 1
}

submit_yaml_run() {
  local yaml_content="$1"
  python3 -c '
import json, sys, urllib.request
payload = json.dumps({"yaml_content": sys.argv[1]}).encode()
req = urllib.request.Request(
    sys.argv[2] + "/api/v1/tests/run",
    data=payload,
    headers={"Content-Type": "application/json"},
    method="POST",
)
with urllib.request.urlopen(req, timeout=15) as resp:
    data = json.load(resp)
    print(data["run_id"])
' "${yaml_content}" "${BASE_URL}"
}

wait_for_run_terminal() {
  local run_id="$1"
  for _ in $(seq 1 90); do
    local state
    state="$(curl -fsS "${BASE_URL}/api/v1/tests/runs/${run_id}" | python3 -c '
import json, sys
d = json.load(sys.stdin)
s = d.get("state")
print(s if isinstance(s, str) else list(s.keys())[0])
')"
    if [ "${state}" = "Completed" ] || [ "${state}" = "Failed" ] || [ "${state}" = "Cancelled" ]; then
      echo "${state}"
      return 0
    fi
    sleep 1
  done
  echo "Timeout"
  return 1
}

echo "==> Starting port-forward to svc/evento-manager on ${LOCAL_PORT}..."
start_port_forward

echo "==> Verifying /api/status..."
curl -fsS "${BASE_URL}/api/status" | python3 -c '
import json, sys
s = json.load(sys.stdin)
print("Status:", s)
assert s["cluster_mode"] in ("manager_only", "hybrid", "distributed"), s
assert s["storage_backend"] == "PostgreSQL", s
assert s["managers_online"] >= 2, s
assert s["workers_online"] >= 3, s
'

echo "==> Verifying /api/v1/cluster/topology..."
wait_for_workers_available 3
wait_for_online_leader
curl -fsS "${BASE_URL}/api/v1/cluster/topology" | python3 -c '
import json, sys
t = json.load(sys.stdin)
online_mgrs = [m for m in t["managers"] if m["liveness"] == "online"]
print("Online Managers:", len(online_mgrs), "Workers online:", t["summary"]["workers_online"])
assert len(online_mgrs) >= 2, t
leaders = [m for m in online_mgrs if m["is_scheduler_leader"]]
assert len(leaders) == 1, t
'

echo "==> Submitting distributed multi-VU live test against in-cluster SUT..."
LIVE_YAML=$'test: kind_smoke_live_sut\nconfig:\n  virtual_users: 12\n  mock_strategy: disabled\n  trace_mode: failures_only\nscenario:\n  - name: hit_sut_ok\n    protocol: http\n    method: GET\n    endpoint: http://evento-sut.evento.svc.cluster.local/ok\n    validate:\n      - response.status == 200\n      - json.status == "ok"'
RUN_ID="$(submit_yaml_run "${LIVE_YAML}")"
echo "    Submitted run_id=${RUN_ID}"
FINAL_STATE="$(wait_for_run_terminal "${RUN_ID}")"
echo "    Final state: ${FINAL_STATE}"
test "${FINAL_STATE}" = "Completed"

curl -fsS "${BASE_URL}/api/v1/tests/runs/${RUN_ID}/shards" | python3 -c '
import json, sys
shards = json.load(sys.stdin)
print(f"    Shards executed: {len(shards)}")
assert len(shards) >= 2, shards
workers = {s["worker_id"] for s in shards}
print(f"    Distinct workers used: {workers}")
assert len(workers) >= 2, shards
'
curl -fsS "${BASE_URL}/api/v1/tests/runs/${RUN_ID}/summary" | python3 -c '
import json, sys
s = json.load(sys.stdin)
print("    Summary total_steps:", s["total_steps"], "passed:", s["passed_steps"], "failed:", s["failed_steps"])
assert s["passed_steps"] >= 12 and s["failed_steps"] == 0, s
'

echo "==> Verifying dataset:// upload, HA lease_batch_size execution, and /metrics..."
CSV_DATA=$'id,tier\n001,gold\n002,silver\n003,bronze\n004,platinum\n'
curl -fsS -X POST "${BASE_URL}/api/v1/data-sources?name=kind_smoke_users&namespace=smoke&format=csv" \
  --data-binary "${CSV_DATA}" >/dev/null
DATASET_YAML=$'test: smoke.kind_dataset_lease\nconfig:\n  virtual_users: 2\n  duration: 10s\n  mock_strategy: disabled\n  trace_mode: failures_only\ndata_sources:\n  - name: customers\n    source: csv\n    path: "dataset://kind_smoke_users"\n    sampling: shuffle\n    sample_size: 3\n    max_uses: 2\n    lease_batch_size: 2\n    on_exhausted: stop_vu\nscenario:\n  - name: hit_sut_with_feed\n    protocol: http\n    method: GET\n    endpoint: http://evento-sut.evento.svc.cluster.local/ok?id=${$customers.id}\n    validate:\n      - response.status == 200'
DS_RUN_ID="$(submit_yaml_run "${DATASET_YAML}")"
DS_STATE="$(wait_for_run_terminal "${DS_RUN_ID}")"
echo "    dataset:// run ${DS_RUN_ID} finished with state: ${DS_STATE}"
test "${DS_STATE}" = "Completed"
curl -fsS "${BASE_URL}/metrics" | python3 -c '
import sys
body = sys.stdin.read()
for metric in (
    "evento_data_feed_rows_leased_total",
    "evento_data_feed_cache_requests_total",
    "evento_data_feed_lease_duration_seconds",
    "evento_data_feed_stream_bytes_total",
):
    assert metric in body, f"Missing metric {metric} in /metrics"
print("    Verified all 4 evento_data_feed_* Prometheus metrics on /metrics")
'
curl -fsS -X DELETE "${BASE_URL}/api/v1/data-sources/kind_smoke_users" >/dev/null

if [ "${RUN_CHAOS}" -eq 1 ]; then
  echo "==> Chaos Drill 1: Scale Workers to 5 and verify 5 available pills, then back to 3..."
  kubectl -n evento scale deployment/evento-worker --replicas=5
  kubectl -n evento rollout status deployment/evento-worker --timeout=120s
  wait_for_workers_available 5
  kubectl -n evento scale deployment/evento-worker --replicas=3
  kubectl -n evento rollout status deployment/evento-worker --timeout=120s
  wait_for_workers_exact 3

  echo "==> Chaos Drill 2: Kill 1 Worker pod mid-run and verify failure detection..."
  CHAOS_YAML=$'test: kind_smoke_worker_crash\nconfig:\n  virtual_users: 9\n  duration: 45s\n  mock_strategy: disabled\n  trace_mode: off\nscenario:\n  - name: steady_sut\n    protocol: http\n    method: GET\n    endpoint: http://evento-sut.evento.svc.cluster.local/ok\n    validate:\n      - response.status == 200'
  CRASH_RUN_ID="$(submit_yaml_run "${CHAOS_YAML}")"
  sleep 4
  VICTIM_POD="$(kubectl -n evento get pods -l app=evento-worker -o jsonpath='{.items[0].metadata.name}')"
  echo "    Deleting Worker pod ${VICTIM_POD} mid-run (${CRASH_RUN_ID})..."
  kubectl -n evento delete pod "${VICTIM_POD}" --wait=false
  CRASH_STATE="$(wait_for_run_terminal "${CRASH_RUN_ID}")"
  echo "    Run after worker termination finished with state: ${CRASH_STATE}"
  if [ "${CRASH_STATE}" != "Failed" ] && [ "${CRASH_STATE}" != "Cancelled" ]; then
    echo "ERROR: Expected Failed or Cancelled after Worker pod loss, got ${CRASH_STATE}" >&2
    exit 1
  fi
  kubectl -n evento rollout status deployment/evento-worker --timeout=120s
  wait_for_workers_exact 3
  wait_for_workers_available 3

  echo "==> Chaos Drill 3: Rolling restart of Managers (leader failover & API continuity)..."
  kubectl -n evento rollout restart deployment/evento-manager
  kubectl -n evento rollout status deployment/evento-manager --timeout=180s
  start_port_forward
  wait_for_online_leader
  curl -fsS "${BASE_URL}/api/v1/cluster/topology" | python3 -c '
import json, sys
t = json.load(sys.stdin)
leaders = [m for m in t["managers"] if m["liveness"] == "online" and m["is_scheduler_leader"]]
assert len(leaders) == 1, t
print("    Leader elected after restart:", leaders[0]["manager_id"])
'

  echo "==> Chaos Drill 4: Scale Managers to 0 during load run (dead-man switch) and recover..."
  DEADMAN_YAML=$'test: kind_smoke_deadman\nconfig:\n  virtual_users: 6\n  duration: 45s\n  mock_strategy: disabled\n  trace_mode: off\nscenario:\n  - name: hit_sut\n    protocol: http\n    method: GET\n    endpoint: http://evento-sut.evento.svc.cluster.local/ok\n    validate:\n      - response.status == 200'
  DEADMAN_RUN_ID="$(submit_yaml_run "${DEADMAN_YAML}")"
  sleep 4
  cleanup
  kubectl -n evento scale deployment/evento-manager --replicas=0
  sleep 36
  echo "    Verifying worker dead-man's switch triggered during manager outage..."
  DEADMAN_LOGS="$(kubectl -n evento logs -l app=evento-worker --since=90s)"
  echo "${DEADMAN_LOGS}" | grep -F "manager dead-man's switch triggered"
  kubectl -n evento scale deployment/evento-manager --replicas=2
  kubectl -n evento rollout status deployment/evento-manager --timeout=180s
  start_port_forward
  wait_for_workers_available 3
fi

echo "==> ALL kind smoke checks passed!"

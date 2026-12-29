#!/usr/bin/env bash
# Runs a single k6 benchmark case (15s warmup + 60s measured) against the live
# local Compose stack, seeding 50 temporary tenants x 20 sessions, capturing
# user-read cache hit/miss deltas, tx_retries delta, docker stats, and cleaning
# up all benchmark tenants/keys/Redis entries afterward.
#
# Usage:
#   ./scripts/run_single_bench.sh <label> <pattern> <profile> [duration] [warmup]
set -euo pipefail

LABEL="${1:?label required (e.g. baseline_before_versioned)}"
PATTERN="${2:-skewed}"
PROFILE="${3:-fixed1000}"
DURATION="${4:-60s}"
WARMUP="${5:-15s}"

ADMIN_URL="postgresql://root@127.0.0.1:26257/defaultdb?sslmode=disable"
STAMP="$(date -u +%Y%m%d_%H%M%S)"
COMMIT="$(git rev-parse --short HEAD)"
TMP_DIR="$(mktemp -d)"
FIXTURE="${TMP_DIR}/tenants.json"
OUT_JSON="results/bench_${LABEL}_${PATTERN}_${PROFILE}_${STAMP}_${COMMIT}.json"
OUT_TXT="results/bench_${LABEL}_${PATTERN}_${PROFILE}_${STAMP}_${COMMIT}.txt"
mkdir -p results

SUFFIX="$(python3 -c 'import uuid; print(uuid.uuid4().hex[:8])')"
TENANT_PREFIX="bench-${SUFFIX}-"

cleanup() {
  # Remove both old (session:*) and new (session:v2:*) cache entries for this prefix.
  docker compose exec -T redis sh -c "redis-cli --scan --pattern 'session:*${TENANT_PREFIX}*' | xargs -r redis-cli DEL" >/dev/null 2>&1 || true
  docker compose exec -T cockroachdb ./cockroach sql --insecure --user=root --database=defaultdb -e "DELETE FROM agent_sessions WHERE tenant_id LIKE '${TENANT_PREFIX}%'; DELETE FROM api_keys WHERE tenant_id LIKE '${TENANT_PREFIX}%';" >/dev/null 2>&1 || true
  rm -rf "${TMP_DIR}"
}
trap cleanup EXIT

# Seed 50 tenants x 20 sessions directly via Go/Python without printing API keys.
echo "Seeding 50 tenants x 20 sessions (prefix=${TENANT_PREFIX})..."
BENCH_PREFIX="${TENANT_PREFIX}" FIXTURE_PATH="${FIXTURE}" DATABASE_URL_ADMIN="${ADMIN_URL}" mcp_server/venv/bin/python - <<'PY'
import json, os, subprocess, grpc, sys
sys.path.insert(0, "mcp_server")
from statestore import statestore_pb2, statestore_pb2_grpc
from google.protobuf.struct_pb2 import Struct

prefix = os.environ["BENCH_PREFIX"]
fixture_path = os.environ["FIXTURE_PATH"]
ch = grpc.insecure_channel("127.0.0.1:50051")
stub = statestore_pb2_grpc.StateStoreServiceStub(ch)

tenants = []
for i in range(50):
    tid = f"{prefix}{i:02d}"
    out = subprocess.check_output(
        ["go", "run", "./cmd/apikeys", "create", "-tenant", tid, "-label", "bench"],
        text=True,
    )
    key = [line.split()[1] for line in out.splitlines() if line.startswith("Key:")][0]
    md = [("authorization", f"bearer {key}")]
    sessions = []
    for s in range(20):
        st = Struct()
        st.update({"bench": True, "tenant_idx": i, "session_idx": s})
        resp = stub.CreateSession(
            statestore_pb2.CreateSessionRequest(agent_id="bench-agent", state=st),
            metadata=md,
        )
        sessions.append(resp.session.id)
    tenants.append({"tenant_id": tid, "api_key": key, "sessions": sessions})

with open(fixture_path, "w") as f:
    json.dump(tenants, f)
print(f"Seeded {len(tenants)} tenants x 20 sessions.")
PY

# Clear session cache keys before the run (both old session: and new session:v2: prefixes).
docker compose exec -T redis sh -c "redis-cli --scan --pattern 'session:*' | xargs -r redis-cli DEL" >/dev/null 2>&1 || true

# Helper to read Prometheus counter value (0 if absent).
prom_val() {
  local name="$1"
  curl -s http://127.0.0.1:2112/metrics | awk -v n="${name}" '$1 == n {print $2; found=1} END {if (!found) print 0}'
}

echo "Warming up (${WARMUP})..."
BENCH_DATA_FILE="${FIXTURE}" PATTERN="${PATTERN}" PROFILE="${PROFILE}" DURATION="${WARMUP}" \
  k6 run --quiet scripts/bench.js >/dev/null

HITS_BEFORE="$(prom_val nexus_cache_hits_total)"
MISSES_BEFORE="$(prom_val nexus_cache_misses_total)"
RETRIES_BEFORE="$(prom_val nexus_db_tx_retries_total)"

echo "Running measured benchmark (${DURATION}, pattern=${PATTERN}, profile=${PROFILE})..."
BENCH_DATA_FILE="${FIXTURE}" PATTERN="${PATTERN}" PROFILE="${PROFILE}" DURATION="${DURATION}" \
  k6 run --summary-export="${OUT_JSON}" scripts/bench.js | tee "${OUT_TXT}"

HITS_AFTER="$(prom_val nexus_cache_hits_total)"
MISSES_AFTER="$(prom_val nexus_cache_misses_total)"
RETRIES_AFTER="$(prom_val nexus_db_tx_retries_total)"
STATS="$(docker stats --no-stream --format 'table {{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}')"

python3 - "${OUT_JSON}" "${HITS_BEFORE}" "${HITS_AFTER}" "${MISSES_BEFORE}" "${MISSES_AFTER}" "${RETRIES_BEFORE}" "${RETRIES_AFTER}" "${OUT_TXT}" "${LABEL}" "${PATTERN}" "${PROFILE}" "${COMMIT}" <<'PY'
import json, sys
json_path, hb, ha, mb, ma, rb, ra, out_txt, label, pattern, profile, commit = sys.argv[1:]
d = json.load(open(json_path))["metrics"]
dh = float(ha) - float(hb)
dm = float(ma) - float(mb)
dr = float(ra) - float(rb)
hit_rate = (dh / (dh + dm) * 100.0) if (dh + dm) > 0 else 0.0
dur = d.get("grpc_req_duration", {})
reqs = d.get("iterations", {})
dropped = d.get("dropped_iterations", {}).get("count", 0)
errs = d.get("nexus_bench_errors", {}).get("count", 0)
reads = d.get("nexus_bench_reads", {}).get("count", 0)
writes = d.get("nexus_bench_writes", {}).get("count", 0)
total = reqs.get("count", 0)
rps = reqs.get("rate", 0.0)
err_pct = (errs / total * 100.0) if total > 0 else 0.0

summary = f"""
=== BENCH SUMMARY: {label} (commit={commit}, pattern={pattern}, profile={profile}) ===
total_requests:     {total}
actual_rps:         {rps:.1f}
dropped_iterations: {dropped}
reads:              {reads}
writes:             {writes}
errors:             {errs} ({err_pct:.2f}%)
latency_p50_ms:     {dur.get('med', 0):.2f}
latency_p95_ms:     {dur.get('p(95)', 0):.2f}
latency_p99_ms:     {dur.get('p(99)', 0):.2f}
latency_max_ms:     {dur.get('max', 0):.2f}
cache_hits:         {dh:.0f}
cache_misses:       {dm:.0f}
user_read_hit_rate: {hit_rate:.2f}%
db_tx_retries:      {dr:.0f}
"""
for label_rw, key in [("read_latency", "nexus_read_latency_ms"), ("write_latency", "nexus_write_latency_ms")]:
    if key in d:
        rw = d[key]
        summary += f"{label_rw}_ms:   p50={rw.get('med', 0):.2f} p95={rw.get('p(95)', 0):.2f} p99={rw.get('p(99)', 0):.2f} max={rw.get('max', 0):.2f}\n"
print(summary)
with open(out_txt, "a") as f:
    f.write(summary)
PY

echo "=== DOCKER STATS ===" | tee -a "${OUT_TXT}"
echo "${STATS}" | tee -a "${OUT_TXT}"
echo "Saved: ${OUT_TXT} and ${OUT_JSON} (no API keys)"

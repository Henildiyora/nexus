#!/usr/bin/env bash
# Runs the full 24-run Nexus benchmark matrix with unchanged locked workload:
#   - 2 cache states (off / on, alternated every pair)
#   - 2 patterns (skewed 80/20 hot-set / uniform)
#   - 2 profiles (fixed1000 / max 200 VUs)
#   - 3 rounds x 60s measured (after 15s discarded warmup)
#
# Never commits or prints API keys. Keeps failed/unusual runs in results/.
set -uo pipefail

ADMIN_URL="postgresql://root@127.0.0.1:26257/defaultdb?sslmode=disable"
STAMP="$(date -u +%Y%m%d_%H%M%S)"
COMMIT="$(git rev-parse --short HEAD)"
RUN_DIR="results/matrix_${STAMP}_${COMMIT}"
REPORT_TXT="results/matrix_${STAMP}_${COMMIT}_summary.txt"
TMP_DIR="$(mktemp -d)"
FIXTURE="${TMP_DIR}/tenants.json"
RAW_JSONL="${RUN_DIR}/runs.jsonl"
mkdir -p "${RUN_DIR}"

SUFFIX="$(python3 -c 'import uuid; print(uuid.uuid4().hex[:8])')"
TENANT_PREFIX="benchm-${SUFFIX}-"

cleanup() {
  echo "Cleaning up benchmark tenants, keys, and Redis entries..."
  SESSION_CACHE_ENABLED=true docker compose up -d statestore >/dev/null 2>&1 || true
  docker compose exec -T redis sh -c "redis-cli --scan --pattern 'session:*${TENANT_PREFIX}*' | xargs -r redis-cli DEL" >/dev/null 2>&1 || true
  docker compose exec -T cockroachdb ./cockroach sql --insecure --user=root --database=defaultdb \
    -e "DELETE FROM agent_sessions WHERE tenant_id LIKE '${TENANT_PREFIX}%'; DELETE FROM api_keys WHERE tenant_id LIKE '${TENANT_PREFIX}%';" >/dev/null 2>&1 || true
  rm -rf "${TMP_DIR}"
}
trap cleanup EXIT

# Record metadata (no API keys).
{
  echo "Nexus Full Benchmark Matrix"
  echo "timestamp_utc: ${STAMP}"
  echo "commit:        ${COMMIT}"
  echo "host_cpu:      $(sysctl -n machdep.cpu.brand_string) ($(sysctl -n hw.ncpu) cores)"
  echo "host_mem:      $(sysctl -n hw.memsize) bytes"
  echo "docker:        $(docker info --format 'CPUs={{.NCPU}} MemBytes={{.MemTotal}} OS={{.OperatingSystem}} Arch={{.Architecture}}')"
  echo "k6_version:    $(k6 version)"
  echo "compose_limits: cockroachdb=1536m (--cache=256MiB --max-sql-memory=256MiB) redis=256m statestore=256m prometheus=512m grafana=512m"
  echo "workload:      50 tenants x 20 sessions, 90% GetSession / 10% UpdateSession, writes match read pattern, 15s warmup + 60s measured, 3 rounds alternating cache off/on"
  echo "command:       caffeinate -dimsu ./scripts/run_bench_matrix.sh"
  echo ""
} | tee "${REPORT_TXT}"

# Seed 50 tenants x 20 sessions once so all 24 runs share the exact same dataset.
echo "Seeding 50 tenants x 20 sessions (prefix=${TENANT_PREFIX})..."
BENCH_PREFIX="${TENANT_PREFIX}" FIXTURE_PATH="${FIXTURE}" DATABASE_URL_ADMIN="${ADMIN_URL}" mcp_server/venv/bin/python - <<'PY' || exit 1
import json, os, subprocess, sys, grpc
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
        ["go", "run", "./cmd/apikeys", "create", "-tenant", tid, "-label", "bench-matrix"],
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

wait_for_statestore() {
  for _ in $(seq 1 30); do
    if curl -sf http://127.0.0.1:2112/metrics >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.5
  done
  return 1
}

set_cache_enabled() {
  local enabled="$1"
  SESSION_CACHE_ENABLED="${enabled}" docker compose up -d statestore >/dev/null 2>&1
  wait_for_statestore
}

clear_session_cache() {
  docker compose exec -T redis sh -c "redis-cli --scan --pattern 'session:*' | xargs -r redis-cli DEL" >/dev/null 2>&1 || true
}

prom_val() {
  local name="$1"
  curl -s http://127.0.0.1:2112/metrics | awk -v n="${name}" '$1 == n {print $2; found=1} END {if (!found) print 0}'
}

run_case() {
  local round="$1"
  local cache_state="$2"
  local enabled="$3"
  local pattern="$4"
  local profile="$5"
  local tag="r${round}_cache-${cache_state}_${pattern}_${profile}"
  local out_json="${RUN_DIR}/${tag}.json"
  local out_log="${RUN_DIR}/${tag}.log"

  echo "[$(date -u +%H:%M:%S)] START ${tag}"
  set_cache_enabled "${enabled}"
  clear_session_cache

  # Warmup (discarded).
  BENCH_DATA_FILE="${FIXTURE}" PATTERN="${pattern}" PROFILE="${profile}" DURATION="15s" \
    k6 run --quiet scripts/bench.js >/dev/null 2>&1

  local hb mb rb
  hb="$(prom_val nexus_cache_hits_total)"
  mb="$(prom_val nexus_cache_misses_total)"
  rb="$(prom_val nexus_db_tx_retries_total)"

  # Measured 60s run; do not abort matrix if a run exits non-zero.
  BENCH_DATA_FILE="${FIXTURE}" PATTERN="${pattern}" PROFILE="${profile}" DURATION="60s" \
    k6 run --summary-export="${out_json}" scripts/bench.js >"${out_log}" 2>&1
  local exit_code=$?

  local ha ma ra stats
  ha="$(prom_val nexus_cache_hits_total)"
  ma="$(prom_val nexus_cache_misses_total)"
  ra="$(prom_val nexus_db_tx_retries_total)"
  stats="$(docker stats --no-stream --format '{{.Name}}={{.MemUsage}}/{{.CPUPerc}}' | tr '\n' ' ')"

  python3 - "${RAW_JSONL}" "${tag}" "${round}" "${cache_state}" "${pattern}" "${profile}" "${exit_code}" "${out_json}" "${hb}" "${ha}" "${mb}" "${ma}" "${rb}" "${ra}" "${stats}" <<'PY'
import json, os, sys
jsonl_path, tag, round_n, cache_state, pattern, profile, ec, out_json, hb, ha, mb, ma, rb, ra, stats = sys.argv[1:]
ec = int(ec)
dh = float(ha) - float(hb)
dm = float(ma) - float(mb)
dr = float(ra) - float(rb)
hit_rate = (dh / (dh + dm) * 100.0) if (dh + dm) > 0 else 0.0
row = {
    "tag": tag, "round": int(round_n), "cache": cache_state, "pattern": pattern,
    "profile": profile, "exit_code": ec, "rps": 0.0, "total": 0, "dropped": 0,
    "reads": 0, "writes": 0, "errors": 0, "err_pct": 0.0,
    "p50_ms": 0.0, "p95_ms": 0.0, "p99_ms": 0.0, "max_ms": 0.0,
    "cache_hits": int(dh), "cache_misses": int(dm), "hit_rate_pct": hit_rate,
    "tx_retries": int(dr), "docker_stats": stats.strip(),
}
if os.path.exists(out_json):
    try:
        m = json.load(open(out_json))["metrics"]
        dur = m.get("grpc_req_duration", {})
        it = m.get("iterations", {})
        total = it.get("count", 0)
        errs = m.get("nexus_bench_errors", {}).get("count", 0)
        row.update({
            "rps": it.get("rate", 0.0),
            "total": int(total),
            "dropped": int(m.get("dropped_iterations", {}).get("count", 0)),
            "reads": int(m.get("nexus_bench_reads", {}).get("count", 0)),
            "writes": int(m.get("nexus_bench_writes", {}).get("count", 0)),
            "errors": int(errs),
            "err_pct": (errs / total * 100.0) if total > 0 else 0.0,
            "p50_ms": dur.get("med", 0.0),
            "p95_ms": dur.get("p(95)", 0.0),
            "p99_ms": dur.get("p(99)", 0.0),
            "max_ms": dur.get("max", 0.0),
        })
    except Exception as e:
        row["parse_error"] = str(e)
with open(jsonl_path, "a") as f:
    f.write(json.dumps(row) + "\n")
print(f"  DONE {tag}: ec={ec} rps={row['rps']:.1f} drop={row['dropped']} err={row['errors']} ({row['err_pct']:.2f}%) p50={row['p50_ms']:.2f}ms p95={row['p95_ms']:.2f}ms p99={row['p99_ms']:.2f}ms hit={row['hit_rate_pct']:.2f}% retries={row['tx_retries']}")
PY
}

# 3 rounds, strictly alternating cache off and on for every (pattern, profile) pair.
for round in 1 2 3; do
  for pattern in skewed uniform; do
    for profile in fixed1000 max; do
      run_case "${round}" "off" "false" "${pattern}" "${profile}"
      run_case "${round}" "on"  "true"  "${pattern}" "${profile}"
    done
  done
done

# Generate median table and raw run listing.
python3 - "${RAW_JSONL}" "${REPORT_TXT}" <<'PY'
import json, statistics, sys
from collections import defaultdict

jsonl_path, report_path = sys.argv[1:]
rows = [json.loads(line) for line in open(jsonl_path) if line.strip()]
groups = defaultdict(list)
for r in rows:
    groups[(r["cache"], r["pattern"], r["profile"])].append(r)

lines = []
lines.append("=== MEDIAN OF 3 RUNS ===")
lines.append(f"{'cache':<5} {'pattern':<8} {'profile':<10} {'rps':>8} {'drop':>6} {'err%':>6} {'p50ms':>7} {'p95ms':>7} {'p99ms':>7} {'hit%':>7} {'retries':>8}")
order = [
    ("off", "skewed", "fixed1000"), ("on", "skewed", "fixed1000"),
    ("off", "skewed", "max"),       ("on", "skewed", "max"),
    ("off", "uniform", "fixed1000"),("on", "uniform", "fixed1000"),
    ("off", "uniform", "max"),      ("on", "uniform", "max"),
]
for k in order:
    g = groups.get(k, [])
    if not g:
        continue
    med = lambda field: statistics.median(x[field] for x in g)
    lines.append(
        f"{k[0]:<5} {k[1]:<8} {k[2]:<10} {med('rps'):>8.1f} {med('dropped'):>6.0f} {med('err_pct'):>5.2f}% "
        f"{med('p50_ms'):>7.2f} {med('p95_ms'):>7.2f} {med('p99_ms'):>7.2f} {med('hit_rate_pct'):>6.2f}% {med('tx_retries'):>8.0f}"
    )

lines.append("")
lines.append("=== ALL 24 RAW RUNS ===")
lines.append(f"{'tag':<32} {'ec':>2} {'rps':>8} {'drop':>6} {'err':>5} {'p50ms':>7} {'p95ms':>7} {'p99ms':>7} {'maxms':>8} {'hit%':>7} {'hits':>6} {'miss':>6} {'ret':>5}")
for r in rows:
    lines.append(
        f"{r['tag']:<32} {r['exit_code']:>2} {r['rps']:>8.1f} {r['dropped']:>6} {r['errors']:>5} "
        f"{r['p50_ms']:>7.2f} {r['p95_ms']:>7.2f} {r['p99_ms']:>7.2f} {r['max_ms']:>8.2f} "
        f"{r['hit_rate_pct']:>6.2f}% {r['cache_hits']:>6} {r['cache_misses']:>6} {r['tx_retries']:>5}"
    )

lines.append("")
lines.append("=== DOCKER STATS SNAPSHOTS PER RUN ===")
for r in rows:
    lines.append(f"{r['tag']}: {r.get('docker_stats', '')}")

text = "\n".join(lines) + "\n"
print("\n" + text)
with open(report_path, "a") as f:
    f.write(text)
PY

echo "Full matrix report saved to: ${REPORT_TXT}"
echo "Per-run JSON/logs saved in:  ${RUN_DIR}"

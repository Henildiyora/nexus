# Nexus

**Multi-tenant memory service for AI agents** — backed by CockroachDB (Row-Level Security, time travel, vector search), Redis (versioned write-through cache), gRPC (Go), MCP (Python), and Prometheus/Grafana.

Agents call tools like `memory_store`, `memory_retrieve`, `memory_search_semantic`, and `memory_forget` through MCP. Each API key maps to one tenant, enforced at both the gRPC auth layer and the database level via Row-Level Security (RLS).

---

## Architecture

```text
  LangGraph / Claude Desktop (MCP clients)
                     │  stdio (MCP)
                     ▼
           Python MCP Server (mcp_server/server.py)
           - reads NEXUS_API_KEY from env
           - computes 384-dim embeddings (all-MiniLM-L6-v2)
                     │  gRPC + bearer API key
                     ▼
              Go gRPC Server (:50051, :2112/metrics)
              - metrics interceptor → cached auth interceptor
              - derives tenant_id from key (rejects mismatches)
              - runs as non-owner nexus_app role (RLS enforced)
              - crdbpgxv5 retries on SQLSTATE 40001
                 │                       │
                 ▼                       ▼
     Redis 8.10.5 (:6379)     CockroachDB v26.4.3 (:26257)
     - hash cache session:v2: - RLS (forced, fail-closed)
     - atomic Lua SetIfNewer  - tenant-partitioned VECTOR(384)
     - 10s delete marker      - AS OF SYSTEM TIME history
                 │                       │
                 └───────────┬───────────┘
                             ▼
               Prometheus (:9090) → Grafana (:3000)
               (auto-provisioned "Nexus Memory Service" dashboard)
```

---

## Quick Start (fresh clone)

### Prerequisites
- **Docker (with Compose v2):** needed for `docker compose up --build -d`, `make demo`, `make load`, and `./scripts/run_proofs.sh`.
- **Go 1.26+:** needed for `go run ./cmd/apikeys`, `make demo`, `make load`, and `./scripts/run_proofs.sh`.
- **Python 3.11+ (with `venv`):** needed for `make demo` and `make load` (auto-creates `mcp_server/venv` from `mcp_server/requirements.txt`).
- **k6:** needed only for `make load` and the benchmark scripts (`brew install k6`).

All published ports bind to `127.0.0.1` because local CockroachDB runs in `--insecure` mode.

```bash
git clone https://github.com/Henildiyora/nexus.git
cd nexus
docker compose up --build -d
```

No `.env` file is required for local use (Compose has safe local defaults; see [.env.example](.env.example) to override them).

| Service | URL / Address | Notes |
|---|---|---|
| gRPC API | `127.0.0.1:50051` | Requires `authorization: bearer <api_key>` |
| Metrics | `http://127.0.0.1:2112/metrics` | Scraped by Prometheus |
| CockroachDB UI | `http://127.0.0.1:8080` | Single-node `--insecure`, SQL on `127.0.0.1:26257` |
| Prometheus | `http://127.0.0.1:9090` | Scrape interval `5s` |
| Grafana | `http://127.0.0.1:3000` | Login `admin`/`admin`, dashboard auto-loaded |

### Managing API keys

Only SHA-256 hashes are stored in `api_keys`. Raw keys are printed once on creation:

```bash
export DATABASE_URL_ADMIN="postgresql://root@127.0.0.1:26257/defaultdb?sslmode=disable"
go run ./cmd/apikeys create -tenant my-tenant -label local-dev
go run ./cmd/apikeys list
go run ./cmd/apikeys revoke -id <key_uuid>
```

---

## Interview Demo & Live Load

```bash
# Starts Compose + creates mcp_server/venv from pinned requirements if needed,
# runs every capability in plain English, and cleans up all temporary data.
make demo

# Sends 2 minutes of 1,000 req/s traffic so Grafana panels have live data,
# then cleans up all temporary benchmark data. (Requires k6.)
make load

# Runs the isolation, concurrency, canary, and time-travel proof suite,
# saving output to results/.
./scripts/run_proofs.sh
```

`make demo` walks through:
1. Storing a memory (and semantic memories with real `all-MiniLM-L6-v2` embeddings) via MCP
2. Recalling it in a fresh **LangGraph** session connected through MCP (`langchain-mcp-adapters`)
3. Searching by meaning (`"login problems"` matching `"authentication token expiration"`)
4. Blocking another tenant (`NotFound`) and rejecting a spoofed `tenant_id` (`PermissionDenied`)
5. Showing a cache miss then a cache hit (clearing that single session's Redis entry first because new memories are cached on create)
6. Updating a memory and reading the old version back via `AS OF SYSTEM TIME`
7. Forgetting a memory via MCP `memory_forget` and confirming recall returns `NotFound`

---

## Measured Results

All numbers below were measured on the local stack — never estimated.

- **Machine:** Apple M1 (8 cores, 8 GiB RAM)
- **Docker Desktop:** `aarch64`, 5 CPUs, ~4.80 GiB RAM allocated
- **Compose limits:** `cockroachdb=1536m` (`--cache=256MiB --max-sql-memory=256MiB`), `redis=256m`, `statestore=256m`, `prometheus=512m`, `grafana=512m`
- **Workload (`k6 v2.4.0`):** 50 tenants × 20 sessions (`1,000` rows), **90% `GetSession` / 10% `UpdateSession`**, writes follow the same key pattern as reads (`skewed`: 80% on 2 hot keys / 20% on 18 cold keys; `uniform`: equal across all 20), 15s discarded warmup + 60s measured, 3 rounds alternating cache `off`/`on`, session cache cleared before each run.

### Before vs. After: Versioned Cache Fix (`skewed`, `1,000 req/s`)
Replacing a 10s post-update invalidation marker with a monotonic `version` column + atomic Redis Lua `SetIfNewer` (`session:v2:` hash) kept hot updated keys cached continuously:

| Metric | 10s marker (`9175bbd`) | Versioned Lua (`cfc2b7e`) |
|---|---:|---:|
| User-read cache hit rate | `14.27%` | **`99.52%`** |
| p50 latency | `1.47 ms` | **`0.50 ms`** |
| p95 latency | `5.33 ms` | **`3.09 ms`** |
| p99 latency | `14.86 ms` | **`5.28 ms`** |

### Full 24-Run Matrix (median of 3 × 60s runs, `0.00%` errors across all runs)

| Cache | Pattern | Profile | Actual RPS | Dropped | p50 (ms) | p95 (ms) | p99 (ms) | Hit rate | DB retries |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| off | skewed | 1,000/s | 997.9 | 98 | 1.30 | 6.13 | 136.77 | 0.00% | 1 |
| **on** | **skewed** | **1,000/s** | **999.9** | **0** | **0.48** | **3.33** | **8.97** | **99.56%** | **1** |
| off | skewed | max (200 VU) | 2,934.3 | 0 | 65.25 | 93.57 | 120.62 | 0.00% | 33 |
| on | skewed | max (200 VU) | 6,853.6 | 0 | 7.06 | 219.58 | 274.36 | 100.00% | 678 |
| off | uniform | 1,000/s | 999.6 | 0 | 1.42 | 8.75 | 36.56 | 0.00% | 0 |
| **on** | **uniform** | **1,000/s** | **1,000.0** | **0** | **0.49** | **3.09** | **6.27** | **99.98%** | **0** |
| off | uniform | max (200 VU) | 2,359.3 | 0 | 70.36 | 153.54 | 250.59 | 0.00% | 4 |
| on | uniform | max (200 VU) | 7,158.2 | 0 | 7.33 | 201.48 | 253.98 | 100.00% | 89 |

Full raw output and per-run JSON live in [results/](results/).

### Read vs. write latency at `max` throughput (`skewed`, `cache=on`)
Two runs are kept in `results/` — the first overlapped with Grafana restarting, and the second ran with nothing restarting:

| Run | Actual RPS | Hit rate | Read p50 / p95 / p99 (ms) | Write p50 / p95 / p99 (ms) | Combined p95 (ms) | DB retries |
|---|---:|---:|---:|---:|---:|---:|
| [With Grafana restarting](results/bench_rw_split_max_skewed_max_20261229_020818_063c232.txt) | 3,016.2 | 99.98% | 9.00 / 38.00 / 260.30 | 441.00 / 1,082.00 / 1,634.86 | 457.54 | 264 |
| **[Clean run (nothing restarting)](results/bench_rw_split_max_clean_skewed_max_20261229_021623_bcbc14b.txt)** | **6,529.7** | **100.00%** | **7.00 / 17.00 / 30.00** | **216.00 / 328.00 / 415.00** | **217.41** | **644** |

Writes are slower than reads under load, so the 10% `UpdateSession` share dominates the combined `p95`. Single-node CockroachDB queuing behind `MaxConns=20` and transaction retries are likely causes, though not individually confirmed.

### Proof Suite Summary
Saved in [results/proof_20261229_021802_bcbc14b.txt](results/proof_20261229_021802_bcbc14b.txt) (commit `bcbc14b`):
- **10,000 cross-tenant attempts** across 50 tenants (all 8 RPCs, half cached in Redis): `blocked=10000`, `leaks=0`, `failures=0`, `victim_rows_unchanged=100/100`.
- **Strengthened canary** (throwaway DB, tenant enforcement OFF + RLS OFF): detected `5/5` leaks.
- **50 simultaneous writers** on shared + separate rows: failed `42/50` (`SQLSTATE 40001`) before `crdbpgxv5` retries; **`0` failures** after (398 retried transactions in the latest run).
- **Direct SQL as `nexus_app` with no `WHERE` filter:** tenant A saw only A (1 row), tenant B saw only B (1 row), unset tenant saw `0` rows.
- **Deterministic stale-cache race tests:** failed on update and delete before the fix; pass with `version` + `SetIfNewer` / `MarkDeleted` Lua scripts.
- **Time travel:** read pre-update and pre-delete versions; another tenant received `NotFound` for both.

---

## Known Limits

- **Local CockroachDB runs in `--insecure` mode** (no TLS, no password on `nexus_app`). All ports bind to `127.0.0.1`. For production, run CockroachDB with TLS, set `NEXUS_APP_PASSWORD`, and use `sslmode=verify-full`.
- **Redis unreachable during an update:** If Redis fails after a committed update, the error is logged; an older cached entry can be served until its `60s` TTL expires or a newer version overwrites it.
- **Ambiguous write/delete commit:** Writes a `10s` delete marker defensively (`DeletedTTL`), temporarily preventing caching of that key.
- **API key cache TTL:** Valid key hashes stay cached in memory for `API_KEY_CACHE_TTL` (default `30s`), so a revoked key can keep working until that TTL expires.
- **Redis outage fallback:** Short timeouts (`200ms`, `DialerRetries: 1`) fail fast to CockroachDB (~`245 ms` in a stopped-Redis test on Docker DNS) and log errors instead of stalling requests.
- **LangGraph demo agent** uses a deterministic response template so it runs without an LLM API key.
- **Single-node local benchmark:** Numbers reflect one CockroachDB node on an 8 GB M1 Mac, not a multi-region cluster.

---

## Project Layout

```text
cmd/
  statestore/   gRPC server (graceful shutdown, auth, metrics)
  apikeys/      CLI to create, list, and revoke SHA-256 hashed API keys
  testclient/   Basic gRPC smoke client (uses NEXUS_API_KEY)
  loadtest/     Concurrent Go load test (uses NEXUS_API_KEYS)
internal/
  cache/        Versioned Redis hash cache + Lua scripts (session:v2:)
  db/           CockroachDB access, RLS, retries, vector search, API keys
  server/       gRPC handlers, auth interceptor, metrics, error mapping
  metrics/      Prometheus metric definitions
mcp_server/
  server.py           MCP server (reads NEXUS_API_KEY, exposes 6 tools)
  langgraph_agent.py  LangGraph agent connected through MCP stdio
  requirements.txt    Pinned Python dependencies
grafana/              Auto-provisioned Prometheus datasource + dashboard
scripts/              demo.py, bench.js, run_single_bench.sh, run_bench_matrix.sh, run_proofs.sh
results/              Saved proof and benchmark outputs (no API keys)
Makefile              make up, make demo, make load
```

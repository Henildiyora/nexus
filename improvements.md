# Nexus — Production Improvements

This document tracks known gaps between the current implementation and a production-hardened version of Nexus. Each item was identified during development, not after the fact — flagged in the moment a tradeoff or shortcut was made, then deferred deliberately to keep the build moving. Organized by category.

---

## Data & Schema

**Backfill migration for schema changes**
When `state_embedding VECTOR(384)` was added in Phase 4, all pre-existing rows got `NULL` embeddings. `SearchSimilarSessions` currently works around this with `WHERE state_embedding IS NOT NULL`, silently excluding old data from semantic search rather than making it searchable. A production version would run a backfill job: generate embeddings for existing rows against whatever `text_to_embed` equivalent can be reconstructed from their `state`, or explicitly document that pre-embedding data is permanently unsearchable by meaning.

**No deduplication on semantic writes**
`memory_store_semantic` creates a new row every time, even with identical `text_to_embed` content. A production version would either hash content and upsert on match, or use a similarity threshold (e.g. cosine distance < 0.05 = treat as duplicate) before inserting.

**Soft delete vs. hard delete**
`DeleteSession` permanently removes rows. For audit/compliance/recovery purposes, a production system would likely use a `deleted_at TIMESTAMPTZ NULL` column instead, filtering `WHERE deleted_at IS NULL` everywhere, with a separate periodic hard-delete/archival job.

**Embedding model versioning**
If the embedding model (`all-MiniLM-L6-v2`) is ever swapped or upgraded, previously stored vectors become incomparable to newly generated ones (different model = different vector space). No versioning/migration strategy currently exists for this.

**Type fidelity loss in `google.protobuf.Struct`**
State values pass through `structpb.Struct`, which represents all numbers as `double` — so `42` (int) round-trips as `42.0` (float). Acceptable for a flexible JSON-like blob, but any consumer expecting strict integer types should be aware. A stricter schema (defined proto messages instead of generic `Struct`) would fix this at the cost of losing schema flexibility — a real, deliberate tradeoff, not an oversight.

**Unbounded memory growth in agent loops**
Demonstrated in the LangGraph integration (Phase 9): `generate_response` embeds `memory_context` into `response`, which `save_memory` then persists — so each interaction's stored content recursively contains an increasingly nested echo of all prior responses. A production agent-memory pattern would summarize, truncate, or cap stored context rather than persisting full prior responses verbatim indefinitely.

---

## Security & Access Control

**MCP layer trusts caller-provided `tenant_id` with no authentication**
The MCP server (`server.py`) accepts whatever `tenant_id` string a calling client provides and passes it straight through to gRPC. There's no verification that the caller is actually authorized to act as that tenant. Fine for a personal dev tool talking to your own DB; a real multi-user deployment would need the MCP layer itself to authenticate callers and derive `tenant_id` from a verified identity, not trust a client-supplied parameter.

**Secrets management via `.env` files**
Credentials (`DATABASE_URL_ADMIN`, `NEXUS_APP_PASSWORD`, etc.) currently live in plaintext `.env` files. Production would use a real secrets manager (AWS Secrets Manager, HashiCorp Vault, etc.) with rotation policies, not flat files — even with `.env` correctly gitignored.

**No rate limiting per tenant**
A single noisy or malicious tenant could currently exhaust database/connection-pool resources for every other tenant sharing the service. No per-tenant quota or rate limiting exists at the gRPC or application layer.

**No audit logging**
There's no record of who accessed or modified what, when. Ties directly into the soft-delete point above — real compliance requirements typically need both.

---

## Caching

**Vector search results are not cached**
`SearchSimilarSessions` always hits CockroachDB directly. Unlike `GetSession`, exact-match caching doesn't naturally apply here since query embeddings rarely repeat exactly. A production version might cache by rounded/quantized embedding buckets, or cache the top-N results for frequently-repeated query patterns.

**Cache hit/miss metric attribution is imprecise**
`CreateSession` internally calls `db.GetSession` directly (a Go function call, not a separate gRPC method), so its cache hit/miss activity shares the same Prometheus counters as externally-triggered `GetSession` RPCs. This muddies the signal for understanding real external cache effectiveness vs. internal read-after-write patterns. Would need separate metric labels to distinguish internal vs. external cache activity.

**No cache pre-warming on insert**
New sessions aren't proactively cached on `CreateSession` — the first real read is guaranteed to be a cache miss, relying on the subsequent internal `GetSession` fetch to populate it. Acceptable given the 60s TTL, but a genuinely "hot" system might pre-populate.

---

## Reliability & Operations

**No graceful shutdown**
The gRPC server has no `SIGTERM`/`SIGINT` signal handling to drain in-flight requests before exiting. A production deployment (especially behind a load balancer or orchestrator like Kubernetes) needs this to avoid dropping requests mid-flight during deploys/restarts.

**Connection pool settings are static, not load-informed**
`MaxConns=20, MinConns=5` were chosen empirically from one load test, not derived from a formal capacity model. Production tuning would be ongoing, informed by real traffic patterns and monitored via the Prometheus metrics already in place.

**No per-tenant memory eviction/TTL policy**
Unlike tools such as Mem0, Nexus currently retains all memory indefinitely. A production version would need a deliberate policy: auto-expire old memories, periodically summarize/compress them, or archive to cold storage — rather than unbounded growth in the primary table.

**CockroachDB Serverless free-tier latency is a real, measured constraint**
Baseline load testing (Phase 5) showed p50 ~320-400ms / p99 ~780-910ms for writes — driven by network distance to the cluster and the multi-round-trip `SET LOCAL` transaction pattern required for RLS. This is inherent to the current tier/architecture, not a bug; Redis caching (Phase 6) addresses read latency specifically but writes remain bound by this cost. A production deployment might use a dedicated/self-hosted cluster closer to the application, or explore CockroachDB's regional configuration options.

---

## Testing & Validation

**Concurrency testing is limited in scope**
The Phase 5 load test validates correctness (isolation holds) and basic throughput/latency under a fixed, modest concurrency level (10 tenants × 20 requests). It hasn't been tested at significantly higher scale (hundreds of simulated agents, as the original project pitch describes), nor under sustained/soak-test conditions.

**No automated test suite**
All verification so far has been manual (running load tests, checking Grafana panels, inspecting gRPC responses). A production-grade version would have a proper `go test` / `pytest` suite covering the CRUD operations, RLS enforcement, and cache behavior as repeatable, CI-runnable tests rather than one-off manual verification.

---

## Architecture Notes (Deliberate, Documented Tradeoffs)

These aren't bugs to fix — they're conscious decisions worth being able to explain if asked:

- **CockroachDB stays cloud-hosted, not containerized** — the Docker Compose setup (Phase 8) intentionally excludes CockroachDB since it's already a managed cloud service; only the application layer (Go, Redis, Prometheus, Grafana) is containerized.
- **Python MCP server stays local, not containerized** — Claude Desktop launches it directly via stdio transport; containerizing it would break that specific integration pattern.
- **Vector search and CRUD share one table** rather than a separate vector-store service — deliberate, following the "one source of truth" pattern CockroachDB's own vector search documentation recommends, rather than syncing data across two systems.

package db

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"regexp"
	"strings"
	"time"

	"github.com/Henildiyora/nexus/internal/cache"
	"github.com/Henildiyora/nexus/internal/metrics"
	"github.com/cockroachdb/cockroach-go/v2/crdb/crdbpgxv5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Sentinel errors returned by the db layer so the gRPC server can map them
// to clean status codes without exposing SQL or driver details to callers.
var (
	ErrNotFound     = errors.New("session not found")
	ErrInvalidInput = errors.New("invalid input")
)

// cacheReadDeadline starts before the CockroachDB read and also covers the
// Redis SetIfNewer write. It must stay strictly shorter than cache.DeletedTTL
// (10s) so a slow reader cannot outlive a delete marker.
const cacheReadDeadline = 5 * time.Second

// markDeletedCache writes a short-lived delete/invalidation marker using a
// detached context so a client disconnect right after commit cannot skip it.
func markDeletedCache(rdb *cache.Cache, tenantID, id string) {
	if rdb == nil {
		return
	}
	invCtx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if err := rdb.MarkDeleted(invCtx, tenantID, id); err != nil {
		log.Printf("cache mark deleted failed (tenant=%s id=%s): %v", tenantID, id, err)
	}
}

// writeThroughCache updates Redis with a committed versioned session using a
// detached context so a client disconnect right after commit cannot skip it.
func writeThroughCache(rdb *cache.Cache, s *AgentSession) {
	if rdb == nil {
		return
	}
	wCtx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if err := rdb.SetIfNewer(wCtx, s.TenantID, s.ID.String(), s.Version, s); err != nil {
		log.Printf("cache write-through failed (tenant=%s id=%s v=%d): %v", s.TenantID, s.ID, s.Version, err)
	}
}

// AgentSession mirrors a row in the agent_sessions table.
type AgentSession struct {
	ID        uuid.UUID
	AgentID   string
	TenantID  string
	State     map[string]interface{} // decoded JSONB
	Version   int64
	CreatedAt time.Time
	UpdatedAt time.Time
}

func ConnectDB(ctx context.Context, connString string) (*pgxpool.Pool, error) {
	poolConfig, err := pgxpool.ParseConfig(connString)
	if err != nil {
		return nil, fmt.Errorf("failed to parse connection string: %w", err)
	}

	// Tune pool size for concurrent load. Defaults are conservative (based
	// on CPU core count), which under-provisions for I/O-bound workloads
	// like ours where connections spend most of their time waiting on
	// network round trips to CockroachDB, not doing local CPU work.
	poolConfig.MaxConns = 20
	poolConfig.MinConns = 5

	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return nil, fmt.Errorf("unable to create connection pool: %w", err)
	}
	return pool, nil
}

// InitSchema creates the agent_sessions table if it does't exist.
// NOTE: gen_random_uuid() -> random primary keys, NOT sequential.
// Why: CockroachDB distributes rows across nodes by key range. Sequential IDs
// (1,2,3...) all land in the same range at the same time = "hotspot" = one node
// gets hammered while others sit idle. Random UUIDs spread writes evenly across
// the cluster. This is THE classic CockroachDB schema-design rule.
func InitSchema(ctx context.Context, pool *pgxpool.Pool) error {
	query := `
	CREATE TABLE IF NOT EXISTS agent_sessions (
		id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
		agent_id   STRING NOT NULL,
		tenant_id  STRING NOT NULL,
		state      JSONB NOT NULL DEFAULT '{}',
		version    INT8 NOT NULL DEFAULT 1,
		created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
		updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
	);
	`

	if _, err := pool.Exec(ctx, query); err != nil {
		return fmt.Errorf("failed to create schema: %w", err)
	}

	// Ensure existing tables created before versioned caching get the column,
	// backfilling existing rows to version = 1.
	alterStmts := []struct {
		sql         string
		ignoreExist bool
	}{
		{`ALTER TABLE agent_sessions SET (schema_locked = false)`, false},
		{`ALTER TABLE agent_sessions ADD COLUMN version INT8 NOT NULL DEFAULT 1`, true},
		{`ALTER TABLE agent_sessions SET (schema_locked = true)`, false},
	}
	for _, s := range alterStmts {
		if _, err := pool.Exec(ctx, s.sql); err != nil {
			if s.ignoreExist && isAlreadyExistsErr(err) {
				continue
			}
			return fmt.Errorf("failed to migrate version column on statement %q: %w", s.sql, err)
		}
	}

	return nil
}

// InsertSession inserts a new agent session and returns its generated UUID.
// We marshal the Go map -> JSON bytes -> pass as the JSONB value.
// pgx handles []byte -> JSONB conversion automatically.
func InsertSession(ctx context.Context, pool *pgxpool.Pool, agentID string, tenantID string, state map[string]interface{}) (uuid.UUID, error) {

	stateJSON, err := json.Marshal(state)
	if err != nil {
		return uuid.Nil, fmt.Errorf("failed to marshal state: %w", err)
	}

	var newID uuid.UUID

	err = WithTenantContext(ctx, pool, tenantID, func(tx pgx.Tx) error {

		query := `
		INSERT INTO agent_sessions (agent_id, tenant_id, state)
		VALUES ($1,$2,$3)
		RETURNING id;
		`
		// RETURNING id lets us get the DB-generated UUID back in the same round trip
		// instead of doing a separate SELECT after inserting.
		return tx.QueryRow(ctx, query, agentID, tenantID, stateJSON).Scan(&newID)
	})

	if err != nil {
		return uuid.Nil, fmt.Errorf("failed to insert session: %w", err)
	}
	return newID, nil
}

// GetSession now relies on RLS as the real guarantee — the WHERE tenant_id
// clause stays as defense-in-depth (belt and suspenders), but even without
// it, RLS would block cross-tenant rows at the database level.
// GetSession reads a session for a user RPC and records cache hit/miss stats.
func GetSession(ctx context.Context, pool *pgxpool.Pool, rdb *cache.Cache, id uuid.UUID, tenantID string) (*AgentSession, error) {
	return getSession(ctx, pool, rdb, id, tenantID, true, nil)
}

// GetSessionInternal fetches a session after an internal write without
// counting toward user-read cache hit/miss metrics.
func GetSessionInternal(ctx context.Context, pool *pgxpool.Pool, rdb *cache.Cache, id uuid.UUID, tenantID string) (*AgentSession, error) {
	return getSession(ctx, pool, rdb, id, tenantID, false, nil)
}

func getSession(ctx context.Context, pool *pgxpool.Pool, rdb *cache.Cache, id uuid.UUID, tenantID string, countStats bool, afterDBRead func()) (*AgentSession, error) {
	// cache hit
	if rdb != nil {
		if cached, hit := rdb.Get(ctx, tenantID, id.String()); hit {
			var s AgentSession
			if err := json.Unmarshal(cached, &s); err == nil {
				if countStats {
					metrics.CacheHits.Inc()
				}
				return &s, nil
			}
		}
	}
	if countStats {
		metrics.CacheMisses.Inc()
	}

	// Deadline starts before the DB read and also covers SetIfNewer below so a
	// slow reader finishes or cancels well before cache.DeletedTTL (10s) ends.
	readCtx, cancel := context.WithTimeout(ctx, cacheReadDeadline)
	defer cancel()

	// cache miss
	var s AgentSession
	var stateJSON []byte

	err := WithTenantContext(readCtx, pool, tenantID, func(tx pgx.Tx) error {
		query := `
			SELECT id, agent_id, tenant_id, state, version, created_at, updated_at
			FROM agent_sessions
			WHERE id = $1 AND tenant_id = $2;
		`
		return tx.QueryRow(readCtx, query, id, tenantID).Scan(
			&s.ID, &s.AgentID, &s.TenantID, &stateJSON, &s.Version, &s.CreatedAt, &s.UpdatedAt,
		)
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("%w: id=%s", ErrNotFound, id)
		}
		return nil, fmt.Errorf("failed to get session: %w", err)
	}

	if err := json.Unmarshal(stateJSON, &s.State); err != nil {
		return nil, fmt.Errorf("failed to unmarshal state: %w", err)
	}

	if afterDBRead != nil {
		afterDBRead()
	}

	// Only replace the cached entry if this version is strictly newer and no
	// delete marker is present.
	if rdb != nil && readCtx.Err() == nil {
		if err := rdb.SetIfNewer(readCtx, tenantID, id.String(), s.Version, s); err != nil {
			log.Printf("cache populate skipped/failed (tenant=%s id=%s v=%d): %v", tenantID, id, s.Version, err)
		}
	}

	return &s, nil
}

// ListSessionsByTenant returns ALL sessions belonging to one tenant,
// across all of that tenant's agents. Useful for admin/debug views.
//
// Note: row scanning happens INSIDE the WithTenantContext closure, not after —
// because rows are tied to the transaction (tx), and that transaction commits
// and closes as soon as the closure returns. If we tried to iterate rows
// after WithTenantContext returned, the underlying connection would already
// be released back to the pool.
func ListSessionsByTenant(ctx context.Context, pool *pgxpool.Pool, tenantID string) ([]AgentSession, error) {
	var sessions []AgentSession // declared outside so it survives after the closure returns

	err := WithTenantContext(ctx, pool, tenantID, func(tx pgx.Tx) error {
		sessions = sessions[:0] // reset on transaction retry
		query := `
			SELECT id, agent_id, tenant_id, state, created_at, updated_at
			FROM agent_sessions
			WHERE tenant_id = $1
			ORDER BY created_at DESC;
		`
		rows, err := tx.Query(ctx, query, tenantID)
		if err != nil {
			return fmt.Errorf("failed to list sessions: %w", err)
		}
		defer rows.Close() // ALWAYS close rows — leaking these exhausts pool connections

		for rows.Next() {
			var s AgentSession
			var stateJSON []byte
			if err := rows.Scan(&s.ID, &s.AgentID, &s.TenantID, &stateJSON, &s.CreatedAt, &s.UpdatedAt); err != nil {
				return fmt.Errorf("failed to scan row: %w", err)
			}
			if err := json.Unmarshal(stateJSON, &s.State); err != nil {
				return fmt.Errorf("failed to unmarshal state: %w", err)
			}
			sessions = append(sessions, s)
		}

		// rows.Err() catches errors that happened DURING iteration
		// (e.g. connection dropped mid-scan) — easy to forget, easy bug source.
		if err := rows.Err(); err != nil {
			return fmt.Errorf("row iteration error: %w", err)
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	return sessions, nil
}

// ListSessionsByAgent narrows further: one specific agent within one tenant.
// This is the query pattern an agent itself would use to load its own history.
//
// Note: row scanning happens INSIDE the WithTenantContext closure, not after —
// because rows are tied to the transaction (tx), and that transaction commits
// and closes as soon as the closure returns.
func ListSessionsByAgent(ctx context.Context, pool *pgxpool.Pool, tenantID string, agentID string) ([]AgentSession, error) {
	var sessions []AgentSession // declared outside so it survives after the closure returns

	// IMPORTANT: WithTenantContext gets tenantID here, NOT agentID —
	// this is what sets app.current_tenant for RLS. Mixing these up would
	// either set the wrong RLS context or silently return zero rows.
	err := WithTenantContext(ctx, pool, tenantID, func(tx pgx.Tx) error {
		sessions = sessions[:0] // reset on transaction retry
		query := `
			SELECT id, agent_id, tenant_id, state, created_at, updated_at
			FROM agent_sessions
			WHERE tenant_id = $1 AND agent_id = $2
			ORDER BY created_at DESC;
		`
		rows, err := tx.Query(ctx, query, tenantID, agentID)
		if err != nil {
			return fmt.Errorf("failed to list sessions: %w", err)
		}
		defer rows.Close()

		for rows.Next() {
			var s AgentSession
			var stateJSON []byte
			if err := rows.Scan(&s.ID, &s.AgentID, &s.TenantID, &stateJSON, &s.CreatedAt, &s.UpdatedAt); err != nil {
				return fmt.Errorf("failed to scan row: %w", err)
			}
			if err := json.Unmarshal(stateJSON, &s.State); err != nil {
				return fmt.Errorf("failed to unmarshal state: %w", err)
			}
			sessions = append(sessions, s)
		}

		if err := rows.Err(); err != nil {
			return fmt.Errorf("row iteration error: %w", err)
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	return sessions, nil
}

// UpdateSession overwrites the state blob for an existing session, atomically
// increments version, returns the updated row directly from RETURNING (so
// callers never re-read a potentially stale cache), and writes the new version
// to Redis via SetIfNewer.
func UpdateSession(ctx context.Context, pool *pgxpool.Pool, rdb *cache.Cache, id uuid.UUID, tenantID string, newState map[string]interface{}) (*AgentSession, error) {
	stateJSON, err := json.Marshal(newState)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal state: %w", err)
	}

	var updated AgentSession
	var returnedState []byte
	notFound := false
	writeAttempted := false

	err = WithTenantContext(ctx, pool, tenantID, func(tx pgx.Tx) error {
		notFound = false
		updated = AgentSession{}
		returnedState = nil

		query := `
			UPDATE agent_sessions
			SET state = $1, version = version + 1, updated_at = now()
			WHERE id = $2 AND tenant_id = $3
			RETURNING id, agent_id, tenant_id, state, version, created_at, updated_at;
		`
		writeAttempted = true
		err := tx.QueryRow(ctx, query, stateJSON, id, tenantID).Scan(
			&updated.ID, &updated.AgentID, &updated.TenantID, &returnedState, &updated.Version, &updated.CreatedAt, &updated.UpdatedAt,
		)
		if errors.Is(err, pgx.ErrNoRows) {
			notFound = true
			return nil
		}
		return err
	})
	if err != nil {
		// Ambiguous commit/exec error: we don't know the committed version, so
		// place a short-lived marker to prevent stale cache fills.
		if writeAttempted {
			markDeletedCache(rdb, tenantID, id.String())
		}
		return nil, fmt.Errorf("failed to update session: %w", err)
	}

	if notFound {
		return nil, fmt.Errorf("%w: id=%s", ErrNotFound, id)
	}

	if err := json.Unmarshal(returnedState, &updated.State); err != nil {
		return nil, fmt.Errorf("failed to unmarshal updated state: %w", err)
	}

	// Write the new version straight into Redis; Lua ensures an older write or
	// slow reader cannot overwrite it, and hot keys stay cached continuously.
	writeThroughCache(rdb, &updated)

	return &updated, nil
}

// DeleteSession hard-deletes a session row. Tenant-scoped like everything else,
// now running inside the tenant transaction context so RLS enforces it too.
func DeleteSession(ctx context.Context, pool *pgxpool.Pool, rdb *cache.Cache, id uuid.UUID, tenantID string) error {
	var rowsAffected int64
	writeAttempted := false

	err := WithTenantContext(ctx, pool, tenantID, func(tx pgx.Tx) error {
		rowsAffected = 0 // reset on transaction retry
		query := `
			DELETE FROM agent_sessions
			WHERE id = $1 AND tenant_id = $2;
		`
		writeAttempted = true
		tag, err := tx.Exec(ctx, query, id, tenantID)
		if err != nil {
			return err
		}
		rowsAffected = tag.RowsAffected()
		return nil
	})
	if err != nil {
		// Ambiguous commit/exec error: write the delete marker defensively.
		if writeAttempted {
			markDeletedCache(rdb, tenantID, id.String())
		}
		return fmt.Errorf("failed to delete session: %w", err)
	}

	if rowsAffected == 0 {
		return fmt.Errorf("%w: id=%s", ErrNotFound, id)
	}

	// Leave a short-lived delete marker so slow readers or late writers cannot
	// resurrect the deleted row via SetIfNewer.
	markDeletedCache(rdb, tenantID, id.String())

	return nil
}

// GetSessionAsOf fetches what a session's state looked like at a past point in time.
//
// This function CANNOT use WithTenantContext's transaction pattern — AS OF
// SYSTEM TIME pins a query to a past timestamp, which conflicts with a
// transaction that's already been pinned to "now" by SET LOCAL inside BEGIN.
// Instead, we acquire a raw connection directly from the pool, set the
// session variable with plain SET (session-scoped, not transaction-scoped),
// run the query, then manually reset the setting before releasing the
// connection — since pooled connections get reused by other requests, and
// a leftover session variable would leak tenant context to the next caller.
func GetSessionAsOf(ctx context.Context, pool *pgxpool.Pool, id uuid.UUID, tenantID string, interval string) (*AgentSession, error) {
	if !isSafeIdentifier(tenantID) {
		return nil, fmt.Errorf("%w: invalid tenant id format: %q", ErrInvalidInput, tenantID)
	}

	conn, err := pool.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to acquire connection: %w", err)
	}

	// Plain SET (session-scoped) since there's no transaction wrapping this.
	setQuery := fmt.Sprintf("SET app.current_tenant = %s", quoteLiteral(tenantID))
	if _, err := conn.Exec(ctx, setQuery); err != nil {
		conn.Release()
		return nil, fmt.Errorf("failed to set tenant context: %w", err)
	}
	// Always reset app.current_tenant using a detached context so a cancelled
	// request cannot leave tenant context on a pooled connection. If RESET
	// fails, close the underlying connection so it is discarded, not reused.
	defer func() {
		resetCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if _, err := conn.Exec(resetCtx, "RESET app.current_tenant"); err != nil {
			log.Printf("failed to reset app.current_tenant, closing connection: %v", err)
			_ = conn.Conn().Close(resetCtx)
		}
		conn.Release()
	}()

	query := fmt.Sprintf(`
		SELECT id, agent_id, tenant_id, state, created_at, updated_at
		FROM agent_sessions AS OF SYSTEM TIME '-%s'
		WHERE id = $1 AND tenant_id = $2;
	`, interval)

	var s AgentSession
	var stateJSON []byte

	err = conn.QueryRow(ctx, query, id, tenantID).Scan(
		&s.ID, &s.AgentID, &s.TenantID, &stateJSON, &s.CreatedAt, &s.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("%w: id=%s", ErrNotFound, id)
		}
		return nil, fmt.Errorf("failed to get historical session: %w", err)
	}

	if err := json.Unmarshal(stateJSON, &s.State); err != nil {
		return nil, fmt.Errorf("failed to unmarshal state: %w", err)
	}

	return &s, nil
}

// SetupRowLevelSecurity enables and configures Row-Level Security on
// agent_sessions. Safe to run multiple times (idempotent) — CockroachDB
// will error on "already enabled" / "policy already exists" cases, which
// we catch and ignore so this can run on every app startup without failing.
func SetupRowLevelSecurity(ctx context.Context, pool *pgxpool.Pool) error {
	statements := []struct {
		sql         string
		ignoreExist bool // if true, "already exists"-type errors are OK
	}{
		{`ALTER TABLE agent_sessions SET (schema_locked = false)`, false},
		{`ALTER TABLE agent_sessions ENABLE ROW LEVEL SECURITY`, true},
		{`ALTER TABLE agent_sessions FORCE ROW LEVEL SECURITY`, true},
		{
			`CREATE POLICY tenant_isolation_policy ON agent_sessions
				USING (tenant_id = current_setting('app.current_tenant', true))
				WITH CHECK (tenant_id = current_setting('app.current_tenant', true))`,
			true,
		},
		{`ALTER TABLE agent_sessions SET (schema_locked = true)`, false},
	}

	for _, s := range statements {
		_, err := pool.Exec(ctx, s.sql)
		if err != nil {
			// If this statement is allowed to "already exist", check the error
			// message loosely and skip it rather than failing the whole setup.
			if s.ignoreExist && isAlreadyExistsErr(err) {
				continue
			}
			return fmt.Errorf("RLS setup failed on statement %q: %w", s.sql, err)
		}
	}

	return nil
}

// isAlreadyExistsErr does a simple substring check on common Postgres/CockroachDB
// "already exists" / "already enabled" error phrasing. Not bulletproof, but
// good enough for idempotent startup migrations in a project this size.
func isAlreadyExistsErr(err error) bool {
	msg := err.Error()
	return strings.Contains(msg, "already exists") ||
		strings.Contains(msg, "already enabled")
}

// SetupAppRole creates a dedicated, non-owner role (nexus_app) for runtime
// queries. Because it does not own agent_sessions, Row-Level Security policies
// always apply to it.
//
// Pass an empty appPassword when running CockroachDB in insecure mode, which
// forbids setting or updating role passwords. When appPassword is non-empty
// (secure/TLS clusters), the password is set on create and updated if the role
// already exists.
func SetupAppRole(ctx context.Context, pool *pgxpool.Pool, appPassword string) error {
	// Create/alter role statements do not accept $1 parameters, so escape any
	// single quotes when interpolating a password.
	escapedPassword := strings.ReplaceAll(appPassword, "'", "''")

	createRoleSQL := `CREATE ROLE nexus_app WITH LOGIN`
	if appPassword != "" {
		createRoleSQL = fmt.Sprintf(`CREATE ROLE nexus_app WITH LOGIN PASSWORD '%s'`, escapedPassword)
	}

	if _, err := pool.Exec(ctx, createRoleSQL); err != nil {
		if !isAlreadyExistsErr(err) {
			return fmt.Errorf("failed to create nexus_app role: %w", err)
		}
		// Role already exists. Only update the password when one is provided,
		// because insecure CockroachDB rejects PASSWORD statements.
		if appPassword != "" {
			alterSQL := fmt.Sprintf(`ALTER ROLE nexus_app WITH LOGIN PASSWORD '%s'`, escapedPassword)
			if _, err := pool.Exec(ctx, alterSQL); err != nil {
				return fmt.Errorf("failed to update nexus_app password: %w", err)
			}
		}
	}

	// Step 2: grant least-privilege runtime permissions — data CRUD on
	// agent_sessions and read-only lookup on api_keys. Deliberately NOT
	// granting DROP, ALTER, ownership, or writes to api_keys.
	grants := []string{
		`GRANT SELECT, INSERT, UPDATE, DELETE ON agent_sessions TO nexus_app`,
		`GRANT SELECT ON api_keys TO nexus_app`,
	}
	for _, grantSQL := range grants {
		if _, err := pool.Exec(ctx, grantSQL); err != nil {
			return fmt.Errorf("failed to grant permissions to nexus_app: %w", err)
		}
	}

	return nil
}

// WithTenantContext runs fn inside a CockroachDB transaction with automatic
// retries for SQLSTATE 40001 serialization errors via crdbpgxv5.ExecuteTx.
// app.current_tenant is set with SET LOCAL on every attempt so pooled
// connections never leak tenant context between requests.
func WithTenantContext(ctx context.Context, pool *pgxpool.Pool, tenantID string, fn func(tx pgx.Tx) error) error {
	if !isSafeIdentifier(tenantID) {
		return fmt.Errorf("%w: invalid tenant id format: %q", ErrInvalidInput, tenantID)
	}

	setQuery := fmt.Sprintf("SET LOCAL app.current_tenant = %s", quoteLiteral(tenantID))
	attempt := 0
	return crdbpgx.ExecuteTx(ctx, pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		if attempt > 0 {
			metrics.TxRetries.Inc()
		}
		attempt++

		if _, err := tx.Exec(ctx, setQuery); err != nil {
			return fmt.Errorf("failed to set tenant context: %w", err)
		}
		return fn(tx)
	})
}

var safeIdentifierPattern = regexp.MustCompile(`^[a-zA-Z0-9_\-]+$`)

func isSafeIdentifier(s string) bool {
	return safeIdentifierPattern.MatchString(s) && len(s) < 128
}

func quoteLiteral(s string) string {
	return "'" + s + "'"
}

// SetupVectorSearch adds a VECTOR column for semantic memory and creates a
// tenant-partitioned vector index. Using tenant_id as a "prefix column"
// means CockroachDB maintains a SEPARATE vector index per tenant internally —
// so a similarity search for tenant A only ever scans tenant A's vectors,
// no matter how large other tenants' data grows. This is the same isolation
// principle as RLS, applied to vector search specifically.
func SetupVectorSearch(ctx context.Context, pool *pgxpool.Pool) error {
	statements := []struct {
		sql         string
		ignoreExist bool
	}{
		{`ALTER TABLE agent_sessions SET (schema_locked = false)`, false},
		{`ALTER TABLE agent_sessions ADD COLUMN state_embedding VECTOR(384)`, true},
		{`CREATE VECTOR INDEX idx_tenant_embedding ON agent_sessions (tenant_id, state_embedding)`, true},
		{`ALTER TABLE agent_sessions SET (schema_locked = true)`, false},
	}

	for _, s := range statements {
		_, err := pool.Exec(ctx, s.sql)
		if err != nil {
			if s.ignoreExist && isAlreadyExistsErr(err) {
				continue
			}

			return fmt.Errorf("Vector search setup failed on statement %q: %w", s.sql, err)
		}
	}

	return nil
}

// InsertSessionWithEmbedding stores a session along with its precomputed
// semantic embedding vector. The embedding itself is generated in Python
func InsertSessionWithEmbedding(ctx context.Context, pool *pgxpool.Pool, agentID, tenantID string, state map[string]interface{}, embedding []float32) (uuid.UUID, error) {
	stateJSON, err := json.Marshal(state)
	if err != nil {
		return uuid.Nil, fmt.Errorf("failed to marshal state: %w", err)
	}

	// CockroachDB's VECTOR type accepts a string literal like '[0.1, 0.2, ...]' —
	// so we format the Go float32 slice into that exact text representation.
	embeddingStr := formatVector(embedding)

	var newID uuid.UUID
	err = WithTenantContext(ctx, pool, tenantID, func(tx pgx.Tx) error {
		query := `
			INSERT INTO agent_sessions (agent_id, tenant_id, state, state_embedding)
			VALUES ($1, $2, $3, $4)
			RETURNING id;
		`
		return tx.QueryRow(ctx, query, agentID, tenantID, stateJSON, embeddingStr).Scan(&newID)
	})
	if err != nil {
		return uuid.Nil, fmt.Errorf("failed to insert session with embedding: %w", err)
	}
	return newID, nil
}

// formatVector converts a Go float32 slice into CockroachDB's VECTOR literal
// text format: '[0.123456, -0.234567, ...]'
func formatVector(v []float32) string {
	parts := make([]string, len(v))
	for i, f := range v {
		parts[i] = fmt.Sprintf("%f", f)
	}
	return "[" + strings.Join(parts, ",") + "]"
}

// SearchSimilarSessions finds the `limit` closest sessions to a query embedding,
// scoped to one tenant. Uses CockroachDB's <-> operator (vector distance) —
// since the index is partitioned by tenant_id (prefix column), this search
// only scans that tenant's own vectors, no matter how large the table gets.
func SearchSimilarSessions(ctx context.Context, pool *pgxpool.Pool, tenantID string, queryEmbedding []float32, limit int) ([]AgentSession, error) {
	embeddingStr := formatVector(queryEmbedding)
	var sessions []AgentSession

	err := WithTenantContext(ctx, pool, tenantID, func(tx pgx.Tx) error {
		sessions = sessions[:0] // reset on transaction retry
		query := `
			SELECT id, agent_id, tenant_id, state, created_at, updated_at
			FROM agent_sessions
			WHERE tenant_id = $1 AND state_embedding IS NOT NULL
			ORDER BY state_embedding <-> $2
			LIMIT $3;
		`
		rows, err := tx.Query(ctx, query, tenantID, embeddingStr, limit)
		if err != nil {
			return fmt.Errorf("failed to search similar sessions: %w", err)
		}
		defer rows.Close()

		for rows.Next() {
			var s AgentSession
			var stateJSON []byte
			if err := rows.Scan(&s.ID, &s.AgentID, &s.TenantID, &stateJSON, &s.CreatedAt, &s.UpdatedAt); err != nil {
				return fmt.Errorf("failed to scan row: %w", err)
			}
			if err := json.Unmarshal(stateJSON, &s.State); err != nil {
				return fmt.Errorf("failed to unmarshal state: %w", err)
			}
			sessions = append(sessions, s)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return sessions, nil
}

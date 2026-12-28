// Concurrency proof tests:
//   - TestProof50ConcurrentWriters: launches 50 goroutines at the same moment
//     updating both a shared row and separate rows, reporting failures and
//     transaction retries.
//   - TestProofGetSessionAsOfResetOnCancel: confirms GetSessionAsOf resets
//     app.current_tenant even when the caller context is cancelled.
//   - TestProofSQLAsNexusAppNoFilter: confirms RLS directly in SQL as
//     nexus_app with no WHERE tenant_id filter.
package db

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Henildiyora/nexus/internal/cache"
	"github.com/Henildiyora/nexus/internal/metrics"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func setupProofDB(t *testing.T) (*pgxpool.Pool, *pgxpool.Pool, *cache.Cache) {
	t.Helper()
	ctx := context.Background()

	adminPool, err := ConnectDB(ctx, envDefault("DATABASE_URL_ADMIN", testAdminURL))
	if err != nil {
		t.Fatalf("admin connect failed: %v", err)
	}
	if err := adminPool.Ping(ctx); err != nil {
		adminPool.Close()
		t.Skipf("local CockroachDB unavailable: %v", err)
	}
	if err := InitSchema(ctx, adminPool); err != nil {
		adminPool.Close()
		t.Fatalf("init schema failed: %v", err)
	}
	if err := SetupRowLevelSecurity(ctx, adminPool); err != nil {
		adminPool.Close()
		t.Fatalf("setup RLS failed: %v", err)
	}
	if err := SetupAppRole(ctx, adminPool, os.Getenv("NEXUS_APP_PASSWORD")); err != nil {
		adminPool.Close()
		t.Fatalf("setup app role failed: %v", err)
	}
	if err := SetupVectorSearch(ctx, adminPool); err != nil {
		adminPool.Close()
		t.Fatalf("setup vector search failed: %v", err)
	}

	appPool, err := ConnectDB(ctx, envDefault("DATABASE_URL_APP", testAppURL))
	if err != nil {
		adminPool.Close()
		t.Fatalf("app connect failed: %v", err)
	}
	rdb, err := cache.NewCache(envDefault("REDIS_ADDR", testRedis))
	if err != nil {
		appPool.Close()
		adminPool.Close()
		t.Skipf("local Redis unavailable: %v", err)
	}

	t.Cleanup(func() {
		_ = rdb.Close()
		appPool.Close()
		adminPool.Close()
	})

	return adminPool, appPool, rdb
}

func TestProof50ConcurrentWriters(t *testing.T) {
	adminPool, appPool, rdb := setupProofDB(t)
	ctx := context.Background()

	tenantID := "proof-writers-" + uuid.NewString()[:8]
	const writers = 50

	// 1 shared row + 50 separate rows (one per writer).
	sharedID, err := InsertSession(ctx, appPool, "shared", tenantID, map[string]interface{}{"writer": "initial"})
	if err != nil {
		t.Fatalf("insert shared row failed: %v", err)
	}
	separateIDs := make([]uuid.UUID, writers)
	for i := 0; i < writers; i++ {
		id, err := InsertSession(ctx, appPool, fmt.Sprintf("agent-%d", i), tenantID, map[string]interface{}{"writer": "initial"})
		if err != nil {
			t.Fatalf("insert separate row %d failed: %v", i, err)
		}
		separateIDs[i] = id
	}

	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = rdb.Delete(cleanCtx, tenantID, sharedID.String())
		for _, id := range separateIDs {
			_ = rdb.Delete(cleanCtx, tenantID, id.String())
		}
		_, _ = adminPool.Exec(cleanCtx, `DELETE FROM agent_sessions WHERE tenant_id = $1`, tenantID)
	})

	validSharedValues := make(map[string]bool, writers)
	for i := 0; i < writers; i++ {
		validSharedValues[fmt.Sprintf("writer-%d", i)] = true
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	var sharedFails, separateFails atomic.Int64
	var retryErrors atomic.Int64
	var errMu sync.Mutex
	var sampleErrs []string

	recordErr := func(kind string, err error) {
		msg := err.Error()
		if strings.Contains(msg, "40001") || strings.Contains(msg, "SQLSTATE 40001") || strings.Contains(msg, "retry transaction") {
			retryErrors.Add(1)
		}
		errMu.Lock()
		if len(sampleErrs) < 5 {
			sampleErrs = append(sampleErrs, fmt.Sprintf("%s: %s", kind, msg))
		}
		errMu.Unlock()
	}

	// Launch all 50 writers blocked on `start` so they contend simultaneously.
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			val := fmt.Sprintf("writer-%d", idx)
			<-start

			if _, err := UpdateSession(ctx, appPool, rdb, sharedID, tenantID, map[string]interface{}{"writer": val}); err != nil {
				sharedFails.Add(1)
				recordErr("shared", err)
			}
			if _, err := UpdateSession(ctx, appPool, rdb, separateIDs[idx], tenantID, map[string]interface{}{"writer": val}); err != nil {
				separateFails.Add(1)
				recordErr("separate", err)
			}
		}(i)
	}

	// Release all 50 writers at the exact same moment.
	beforeRetries := testutil.ToFloat64(metrics.TxRetries)
	close(start)
	wg.Wait()
	retriesUsed := int64(testutil.ToFloat64(metrics.TxRetries) - beforeRetries)

	// Verify final values match values that were actually written.
	finalShared, err := GetSession(ctx, appPool, rdb, sharedID, tenantID)
	if err != nil {
		t.Fatalf("read final shared row failed: %v", err)
	}
	sharedVal, _ := finalShared.State["writer"].(string)
	sharedOK := validSharedValues[sharedVal]

	separateMismatches := 0
	for i := 0; i < writers; i++ {
		got, err := GetSession(ctx, appPool, rdb, separateIDs[i], tenantID)
		if err != nil {
			t.Fatalf("read final separate row %d failed: %v", i, err)
		}
		want := fmt.Sprintf("writer-%d", i)
		if got.State["writer"] != want {
			separateMismatches++
		}
	}

	t.Logf("50 concurrent writers: shared_fails=%d separate_fails=%d tx_retries=%d serialization_errors_returned=%d shared_final=%q (valid=%v) separate_mismatches=%d",
		sharedFails.Load(), separateFails.Load(), retriesUsed, retryErrors.Load(), sharedVal, sharedOK, separateMismatches)
	for _, s := range sampleErrs {
		t.Logf("  sample error: %s", s)
	}

	if sharedFails.Load() > 0 || separateFails.Load() > 0 {
		t.Fatalf("expected 0 write failures, got shared=%d separate=%d", sharedFails.Load(), separateFails.Load())
	}
	if !sharedOK {
		t.Fatalf("shared row final value %q was never written", sharedVal)
	}
	if separateMismatches > 0 {
		t.Fatalf("expected 0 separate row mismatches, got %d", separateMismatches)
	}
}

func TestProofGetSessionAsOfResetOnCancel(t *testing.T) {
	adminPool, _, _ := setupProofDB(t)
	ctx := context.Background()

	// Use a 1-connection pool so the next Acquire is guaranteed to reuse the
	// exact connection that ran GetSessionAsOf.
	cfg, err := pgxpool.ParseConfig(envDefault("DATABASE_URL_APP", testAppURL))
	if err != nil {
		t.Fatalf("parse config failed: %v", err)
	}
	cfg.MaxConns = 1
	cfg.MinConns = 1
	singlePool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("create single-conn pool failed: %v", err)
	}
	defer singlePool.Close()

	tenantID := "proof-cancel-" + uuid.NewString()[:8]
	id, err := InsertSession(ctx, singlePool, "agent-c", tenantID, map[string]interface{}{"v": 1})
	if err != nil {
		t.Fatalf("insert failed: %v", err)
	}
	t.Cleanup(func() {
		_, _ = adminPool.Exec(context.Background(), `DELETE FROM agent_sessions WHERE tenant_id = $1`, tenantID)
	})

	// Cancel the context immediately so GetSessionAsOf aborts while holding the connection.
	cancelledCtx, cancel := context.WithCancel(ctx)
	cancel()
	_, _ = GetSessionAsOf(cancelledCtx, singlePool, id, tenantID, "1 seconds")

	// Also force a cancellation mid-flight by passing a tiny timeout.
	timeoutCtx, cancel2 := context.WithTimeout(ctx, 1*time.Nanosecond)
	defer cancel2()
	time.Sleep(1 * time.Millisecond)
	_, _ = GetSessionAsOf(timeoutCtx, singlePool, id, tenantID, "1 seconds")

	// Check the reused connection has NO leftover app.current_tenant value.
	var current string
	if err := singlePool.QueryRow(ctx, `SELECT COALESCE(current_setting('app.current_tenant', true), '')`).Scan(&current); err != nil {
		t.Fatalf("query current_setting failed: %v", err)
	}
	t.Logf("After cancelled GetSessionAsOf, reused conn app.current_tenant=%q", current)
	if current != "" {
		t.Fatalf("tenant context leaked onto pooled connection: %q", current)
	}
}

func TestProofSQLAsNexusAppNoFilter(t *testing.T) {
	adminPool, appPool, _ := setupProofDB(t)
	ctx := context.Background()

	suffix := uuid.NewString()[:8]
	tenantA := "proof-sql-a-" + suffix
	tenantB := "proof-sql-b-" + suffix

	if _, err := InsertSession(ctx, appPool, "agent-a", tenantA, map[string]interface{}{"who": "A"}); err != nil {
		t.Fatalf("insert A failed: %v", err)
	}
	if _, err := InsertSession(ctx, appPool, "agent-b", tenantB, map[string]interface{}{"who": "B"}); err != nil {
		t.Fatalf("insert B failed: %v", err)
	}
	t.Cleanup(func() {
		_, _ = adminPool.Exec(context.Background(), `DELETE FROM agent_sessions WHERE tenant_id = ANY($1)`, []string{tenantA, tenantB})
	})

	queryNoFilter := func(setTenant string) []string {
		t.Helper()
		tx, err := appPool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin failed: %v", err)
		}
		defer tx.Rollback(ctx)
		if setTenant != "" {
			if _, err := tx.Exec(ctx, fmt.Sprintf("SET LOCAL app.current_tenant = '%s'", setTenant)); err != nil {
				t.Fatalf("SET LOCAL failed: %v", err)
			}
		}
		// Deliberately NO WHERE tenant_id filter.
		rows, err := tx.Query(ctx, `SELECT tenant_id FROM agent_sessions`)
		if err != nil {
			t.Fatalf("select failed: %v", err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var tid string
			if err := rows.Scan(&tid); err != nil {
				t.Fatalf("scan failed: %v", err)
			}
			out = append(out, tid)
		}
		return out
	}

	asA := queryNoFilter(tenantA)
	asB := queryNoFilter(tenantB)
	asNone := queryNoFilter("")

	t.Logf("SQL as nexus_app (no WHERE filter): tenantA_set=%d rows, tenantB_set=%d rows, unset=%d rows",
		len(asA), len(asB), len(asNone))

	if len(asA) != 1 || asA[0] != tenantA {
		t.Fatalf("tenantA set: got %v, want [%s]", asA, tenantA)
	}
	if len(asB) != 1 || asB[0] != tenantB {
		t.Fatalf("tenantB set: got %v, want [%s]", asB, tenantB)
	}
	if len(asNone) != 0 {
		t.Fatalf("unset tenant: got %v, want 0 rows", asNone)
	}
}

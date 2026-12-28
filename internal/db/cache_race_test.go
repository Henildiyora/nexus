// Deterministic reproduction tests for stale Redis cache races on update
// and delete.
//
// Each test uses two channels (readDone and resumeRead) to pause a reader
// right after it finishes reading the old row from CockroachDB, run an update
// or delete to completion, then let the slow reader finish writing to Redis.
// Without an invalidation marker + SET NX, the slow reader overwrites Redis
// with stale data for up to 60 seconds.
package db

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/Henildiyora/nexus/internal/cache"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	testAdminURL = "postgresql://root@127.0.0.1:26257/defaultdb?sslmode=disable"
	testAppURL   = "postgresql://nexus_app@127.0.0.1:26257/defaultdb?sslmode=disable"
	testRedis    = "127.0.0.1:6379"
)

func envDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func setupRaceTest(t *testing.T) (*pgxpool.Pool, *cache.Cache, string, uuid.UUID) {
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

	tenantID := "test-race-" + uuid.NewString()[:8]
	id, err := InsertSession(ctx, appPool, "agent-race", tenantID, map[string]interface{}{"version": "old"})
	if err != nil {
		appPool.Close()
		adminPool.Close()
		t.Fatalf("insert session failed: %v", err)
	}

	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rdb.Delete(cleanCtx, tenantID, id.String())
		_, _ = adminPool.Exec(cleanCtx, `DELETE FROM agent_sessions WHERE tenant_id = $1`, tenantID)
		appPool.Close()
		adminPool.Close()
	})

	return appPool, rdb, tenantID, id
}

func TestStaleCacheRaceOnUpdate(t *testing.T) {
	appPool, rdb, tenantID, id := setupRaceTest(t)
	ctx := context.Background()

	readDone := make(chan struct{})
	resumeRead := make(chan struct{})
	readerErr := make(chan error, 1)

	// Start a slow reader that misses Redis, reads "old" from CockroachDB,
	// then pauses right before populating Redis.
	go func() {
		_, err := getSession(ctx, appPool, rdb, id, tenantID, false, func() {
			close(readDone)
			<-resumeRead
		})
		readerErr <- err
	}()

	<-readDone

	// While the reader is paused, update the session to "new" (version 2) and
	// write-through to Redis with SetIfNewer.
	updated, err := UpdateSession(ctx, appPool, rdb, id, tenantID, map[string]interface{}{"version": "new"})
	if err != nil {
		close(resumeRead)
		t.Fatalf("UpdateSession failed: %v", err)
	}
	if updated.Version != 2 {
		close(resumeRead)
		t.Fatalf("expected updated version=2, got %d", updated.Version)
	}

	// Let the slow reader resume and attempt to populate Redis with "old".
	close(resumeRead)
	if err := <-readerErr; err != nil {
		t.Fatalf("slow reader returned error: %v", err)
	}

	// Next read MUST see "new", never the stale "old" value.
	got, err := GetSession(ctx, appPool, rdb, id, tenantID)
	if err != nil {
		t.Fatalf("GetSession after update race failed: %v", err)
	}
	if got.State["version"] != "new" {
		t.Fatalf("stale cache race reproduced: got version=%v, want \"new\"", got.State["version"])
	}
}

func TestStaleCacheRaceOnDelete(t *testing.T) {
	appPool, rdb, tenantID, id := setupRaceTest(t)
	ctx := context.Background()

	readDone := make(chan struct{})
	resumeRead := make(chan struct{})
	readerErr := make(chan error, 1)

	// Start a slow reader that misses Redis, reads "old" from CockroachDB,
	// then pauses right before populating Redis.
	go func() {
		_, err := getSession(ctx, appPool, rdb, id, tenantID, false, func() {
			close(readDone)
			<-resumeRead
		})
		readerErr <- err
	}()

	<-readDone

	// While the reader is paused, delete the session and invalidate cache.
	if err := DeleteSession(ctx, appPool, rdb, id, tenantID); err != nil {
		close(resumeRead)
		t.Fatalf("DeleteSession failed: %v", err)
	}

	// Let the slow reader resume and attempt to resurrect the deleted row in Redis.
	close(resumeRead)
	if err := <-readerErr; err != nil {
		t.Fatalf("slow reader returned error: %v", err)
	}

	// Next read MUST fail (not found), never return the deleted row from Redis.
	got, err := GetSession(ctx, appPool, rdb, id, tenantID)
	if err == nil {
		t.Fatalf("stale cache race reproduced: deleted row returned from cache: %+v", got.State)
	}
}

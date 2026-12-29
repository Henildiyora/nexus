package cache

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// TestMarkDeletedFailureLeavesStaleEntry documents and verifies an honest cache
// limit: if Redis is unreachable when a write tries to mark a key deleted, the
// older value remains in Redis until its 60s TTL expires.
func TestMarkDeletedFailureLeavesStaleEntry(t *testing.T) {
	ctx := context.Background()

	live, err := NewCache("127.0.0.1:6379")
	if err != nil {
		t.Skipf("local Redis unavailable: %v", err)
	}
	defer live.Close()

	tenantID := "test-cache-limit"
	id := "session-1"
	t.Cleanup(func() { _ = live.Delete(context.Background(), tenantID, id) })

	if err := live.SetIfNewer(ctx, tenantID, id, 1, map[string]string{"version": "v1"}); err != nil {
		t.Fatalf("seed SetIfNewer failed: %v", err)
	}

	down := &Cache{
		client: redis.NewClient(&redis.Options{
			Addr:                  "127.0.0.1:1",
			DialTimeout:           100 * time.Millisecond,
			DialerRetries:         1,
			MaxRetries:            0,
			ContextTimeoutEnabled: true,
		}),
	}
	defer down.Close()

	if err := down.MarkDeleted(ctx, tenantID, id); err == nil {
		t.Fatal("expected MarkDeleted against unreachable Redis to fail")
	}

	val, hit := live.Get(ctx, tenantID, id)
	if !hit || string(val) != `{"version":"v1"}` {
		t.Fatalf("expected stale v1 to remain after failed mark-delete, got hit=%v val=%q", hit, val)
	}
}

// TestSetIfNewerRejectsOlderVersionAndDeletedMarker proves:
//  1. An older version arriving after a newer version never overwrites Redis.
//  2. Once MarkDeleted is set, no version write can overwrite it until expiry.
func TestSetIfNewerRejectsOlderVersionAndDeletedMarker(t *testing.T) {
	ctx := context.Background()

	rdb, err := NewCache("127.0.0.1:6379")
	if err != nil {
		t.Skipf("local Redis unavailable: %v", err)
	}
	defer rdb.Close()

	tenantID := "test-cache-version"
	id := "session-v"
	t.Cleanup(func() { _ = rdb.Delete(context.Background(), tenantID, id) })

	// Newer version (v=2) arrives first.
	if err := rdb.SetIfNewer(ctx, tenantID, id, 2, map[string]string{"version": "v2"}); err != nil {
		t.Fatalf("SetIfNewer v2 failed: %v", err)
	}
	// Older version (v=1) arrives later — must be ignored.
	if err := rdb.SetIfNewer(ctx, tenantID, id, 1, map[string]string{"version": "v1"}); err != nil {
		t.Fatalf("SetIfNewer v1 failed: %v", err)
	}
	val, hit := rdb.Get(ctx, tenantID, id)
	if !hit || string(val) != `{"version":"v2"}` {
		t.Fatalf("older version overwrote newer entry: hit=%v val=%q", hit, val)
	}

	// Mark deleted — even a newer version (v=3) must not overwrite until TTL expires.
	if err := rdb.MarkDeleted(ctx, tenantID, id); err != nil {
		t.Fatalf("MarkDeleted failed: %v", err)
	}
	if err := rdb.SetIfNewer(ctx, tenantID, id, 3, map[string]string{"version": "v3"}); err != nil {
		t.Fatalf("SetIfNewer v3 after delete failed: %v", err)
	}
	if val, hit := rdb.Get(ctx, tenantID, id); hit {
		t.Fatalf("SetIfNewer overwrote delete marker: val=%q", val)
	}
}

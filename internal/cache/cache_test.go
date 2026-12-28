package cache

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// TestInvalidateFailureLeavesStaleEntry documents and verifies an honest cache
// limit: if Redis is unreachable when a write tries to invalidate a key, the
// older value remains in Redis until its 60s TTL expires.
func TestInvalidateFailureLeavesStaleEntry(t *testing.T) {
	ctx := context.Background()

	live, err := NewCache("127.0.0.1:6379")
	if err != nil {
		t.Skipf("local Redis unavailable: %v", err)
	}
	defer live.Close()

	tenantID := "test-cache-limit"
	id := "session-1"
	t.Cleanup(func() { _ = live.Delete(context.Background(), tenantID, id) })

	if err := live.SetNX(ctx, tenantID, id, map[string]string{"version": "v1"}); err != nil {
		t.Fatalf("seed SetNX failed: %v", err)
	}

	// Simulate an unreachable Redis during a write's invalidation step.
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

	if err := down.Invalidate(ctx, tenantID, id); err == nil {
		t.Fatal("expected Invalidate against unreachable Redis to fail")
	}

	// When Redis is reachable again, the old v1 entry is still present until TTL expires.
	val, hit := live.Get(ctx, tenantID, id)
	if !hit || string(val) != `{"version":"v1"}` {
		t.Fatalf("expected stale v1 to remain after failed invalidation, got hit=%v val=%q", hit, val)
	}
}

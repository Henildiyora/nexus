// Package cache wraps Redis for tenant-scoped, versioned session caching.
//
// Entries are stored as Redis hashes under the "session:v2:" prefix so they
// never collide with legacy string entries:
//   - Live entry:    fields "v" (monotonic row version) and "d" (JSON payload), 60s TTL.
//   - Delete marker: field "deleted" = "1", 10s TTL (blocks all overwrites).
//
// Both writers (after UpdateSession commits) and readers (on cache miss) call
// SetIfNewer, a small Lua script that replaces an entry only when the incoming
// version is strictly newer and no delete marker is present. Reads use a single
// HGET on field "d" (zero Lua overhead on cache hits).
package cache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	sessionTTL = 60 * time.Second

	// DeletedTTL is how long a delete/ambiguous-commit marker blocks SetIfNewer.
	// Readers must enforce a shorter deadline (5s) so a slow reader cannot
	// outlive this marker and resurrect a deleted row.
	DeletedTTL = 10 * time.Second

	keyPrefix = "session:v2:"
)

// setIfNewerScript atomically writes (v, d) with TTL only if no delete marker
// exists and the incoming version is strictly greater than the cached version.
var setIfNewerScript = redis.NewScript(`
if redis.call("HEXISTS", KEYS[1], "deleted") == 1 then
  return 0
end
local cur = redis.call("HGET", KEYS[1], "v")
if (not cur) or (tonumber(ARGV[1]) > tonumber(cur)) then
  redis.call("HSET", KEYS[1], "v", ARGV[1], "d", ARGV[2])
  redis.call("EXPIRE", KEYS[1], ARGV[3])
  return 1
end
return 0
`)

// markDeletedScript atomically removes any cached value/version and leaves a
// short-lived marker that SetIfNewer refuses to overwrite until TTL expires.
var markDeletedScript = redis.NewScript(`
redis.call("DEL", KEYS[1])
redis.call("HSET", KEYS[1], "deleted", "1")
redis.call("EXPIRE", KEYS[1], ARGV[1])
return 1
`)

type Cache struct {
	client *redis.Client
}

// NewCache connects to Redis with short timeouts and bounded dial retries so a
// stopped or unreachable Redis fails fast instead of stalling gRPC reads.
func NewCache(addr string) (*Cache, error) {
	rdb := redis.NewClient(&redis.Options{
		Addr:                  addr,
		DialTimeout:           200 * time.Millisecond,
		ReadTimeout:           200 * time.Millisecond,
		WriteTimeout:          200 * time.Millisecond,
		DialerRetries:         1,
		MaxRetries:            0,
		ContextTimeoutEnabled: true,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if err := rdb.Ping(ctx).Err(); err != nil {
		_ = rdb.Close()
		return nil, fmt.Errorf("failed to connect to redis: %w", err)
	}

	return &Cache{client: rdb}, nil
}

// Close closes the underlying Redis client pool.
func (c *Cache) Close() error {
	return c.client.Close()
}

// sessionKey builds a tenant-prefixed key under session:v2: to keep tenants
// isolated in Redis and avoid colliding with legacy string keys.
func sessionKey(tenantID, id string) string {
	return fmt.Sprintf("%s%s:%s", keyPrefix, tenantID, id)
}

// Get returns the cached JSON payload and true on a live hit, or nil/false on
// miss, delete marker, or Redis error. Non-Nil errors are logged so outages
// stay visible while reads fall back to CockroachDB.
func (c *Cache) Get(ctx context.Context, tenantID, id string) ([]byte, bool) {
	opCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()

	val, err := c.client.HGet(opCtx, sessionKey(tenantID, id), "d").Bytes()
	if err != nil {
		if !errors.Is(err, redis.Nil) {
			log.Printf("redis HGET failed (tenant=%s id=%s): %v", tenantID, id, err)
		}
		return nil, false
	}
	return val, true
}

// SetIfNewer writes value with version only if no delete marker exists and
// version is strictly greater than any currently cached version.
func (c *Cache) SetIfNewer(ctx context.Context, tenantID, id string, version int64, value interface{}) error {
	data, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("failed to marshal for cache: %w", err)
	}
	opCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()

	ttlSecs := strconv.FormatInt(int64(sessionTTL/time.Second), 10)
	if err := setIfNewerScript.Run(opCtx, c.client, []string{sessionKey(tenantID, id)}, version, data, ttlSecs).Err(); err != nil {
		log.Printf("redis SetIfNewer failed (tenant=%s id=%s v=%d): %v", tenantID, id, version, err)
		return err
	}
	return nil
}

// MarkDeleted atomically clears any cached fields and stores a short-lived
// delete marker (10s) that SetIfNewer cannot overwrite until it expires.
func (c *Cache) MarkDeleted(ctx context.Context, tenantID, id string) error {
	opCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()

	ttlSecs := strconv.FormatInt(int64(DeletedTTL/time.Second), 10)
	if err := markDeletedScript.Run(opCtx, c.client, []string{sessionKey(tenantID, id)}, ttlSecs).Err(); err != nil {
		log.Printf("redis MarkDeleted failed (tenant=%s id=%s): %v", tenantID, id, err)
		return err
	}
	return nil
}

// Delete removes a cached entry directly (used by test cleanup).
func (c *Cache) Delete(ctx context.Context, tenantID, id string) error {
	if err := c.client.Del(ctx, sessionKey(tenantID, id)).Err(); err != nil {
		log.Printf("redis DEL failed (tenant=%s id=%s): %v", tenantID, id, err)
		return err
	}
	return nil
}

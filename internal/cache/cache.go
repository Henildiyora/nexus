// Package cache wraps Redis for tenant-scoped session caching.
//
// Reads fall back to CockroachDB whenever Redis is unavailable, so short
// timeouts and zero retries prevent a stopped Redis from stalling requests.
// Writes call Invalidate to store a short-lived marker (10s), and readers
// populate entries with SetNX so a slow reader cannot overwrite a newer
// invalidation marker.
package cache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	sessionTTL = 60 * time.Second

	// InvalidatedTTL is how long an invalidation marker blocks SetNX after an
	// update or delete. Readers must enforce a shorter deadline (5s) so a slow
	// reader cannot outlive this marker and write stale data back into Redis.
	InvalidatedTTL = 10 * time.Second

	invalidatedMarker = "__nexus_invalidated__"
)

type Cache struct {
	client *redis.Client
}

// NewCache connects to Redis with short timeouts so a stopped or unreachable
// Redis fails fast instead of blocking gRPC reads.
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

// sessionKey builds a tenant-prefixed key — this prefix is what prevents
// cross-tenant leakage at the cache layer. Every cache operation MUST
// go through this function rather than building keys ad hoc.
func sessionKey(tenantID, id string) string {
	return fmt.Sprintf("session:%s:%s", tenantID, id)
}

// Get returns the cached value (as raw bytes) and true on a valid hit, or
// nil/false on miss, invalidation marker, or Redis error. Non-Nil Redis errors
// are logged so outages stay visible while reads fall back to CockroachDB.
func (c *Cache) Get(ctx context.Context, tenantID, id string) ([]byte, bool) {
	opCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	val, err := c.client.Get(opCtx, sessionKey(tenantID, id)).Bytes()
	if err != nil {
		if !errors.Is(err, redis.Nil) {
			log.Printf("redis GET failed (tenant=%s id=%s): %v", tenantID, id, err)
		}
		return nil, false
	}
	if string(val) == invalidatedMarker {
		return nil, false
	}
	return val, true
}

// SetNX writes value only if no entry or invalidation marker currently exists
// for the key, preventing a slow reader from overwriting a newer invalidation.
func (c *Cache) SetNX(ctx context.Context, tenantID, id string, value interface{}) error {
	data, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("failed to marshal for cache: %w", err)
	}
	opCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	if err := c.client.SetNX(opCtx, sessionKey(tenantID, id), data, sessionTTL).Err(); err != nil {
		log.Printf("redis SETNX failed (tenant=%s id=%s): %v", tenantID, id, err)
		return err
	}
	return nil
}

// Invalidate replaces any cached entry with a short-lived marker so concurrent
// readers using SetNX cannot restore stale data after an update or delete.
func (c *Cache) Invalidate(ctx context.Context, tenantID, id string) error {
	opCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	if err := c.client.Set(opCtx, sessionKey(tenantID, id), invalidatedMarker, InvalidatedTTL).Err(); err != nil {
		log.Printf("redis INVALIDATE failed (tenant=%s id=%s): %v", tenantID, id, err)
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

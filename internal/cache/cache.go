package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

const sessionTTL = 60 * time.Second

type Cache struct {
	client *redis.Client
}

func NewCache(addr string) (*Cache, error) {
	rdb := redis.NewClient(&redis.Options{
		Addr: addr,
	})

	ctx, cancle := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancle()

	if err := rdb.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("failed to connect to redis: %w", err)
	}

	return &Cache{client: rdb}, nil
}

// sessionKey builds a tenant-prefixed key — this prefix is what prevents
// cross-tenant leakage at the cache layer. Every cache operation MUST
// go through this function rather than building keys ad hoc.
func sessionKey(tenantID, id string) string {
	return fmt.Sprintf("session:%s:%s", tenantID, id)
}

// Get returns the cached value (as raw bytes) and true if found, or
// nil/false on miss. Callers unmarshal the bytes themselves — this keeps
// the cache package generic, not coupled to db.AgentSession's shape.
func (c *Cache) Get(ctx context.Context, tenantID, id string) ([]byte, bool) {
	val, err := c.client.Get(ctx, sessionKey(tenantID, id)).Bytes()
	if err != nil {
		// redis.Nil means "key not found" — a normal cache miss, not an error.
		// Any OTHER error (connection refused, etc.) is also treated as a
		// miss here deliberately: cache failures should never break the
		// app, they should just fall through to the database.
		return nil, false
	}
	return val, true
}

// Set writes a value with the standard session TTL.
func (c *Cache) Set(ctx context.Context, tenantID, id string, value interface{}) error {
	data, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("failed to marshal for cache: %w", err)
	}
	return c.client.Set(ctx, sessionKey(tenantID, id), data, sessionTTL).Err()
}

// Delete removes a cached entry — called on session update/delete so stale
// data is never served after a write.
func (c *Cache) Delete(ctx context.Context, tenantID, id string) error {
	return c.client.Del(ctx, sessionKey(tenantID, id)).Err()
}

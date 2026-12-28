// Package server gRPC API key authentication interceptor.
//
// Callers pass their API key in gRPC metadata as:
//
//	authorization: bearer <api_key>
//
// Valid (non-revoked) SHA-256 key hashes are cached in memory with a short TTL
// (default 30s) using hashicorp/golang-lru/v2/expirable so hot reads do not hit
// CockroachDB on every RPC. Trade-off: a key revoked after being cached may
// keep working until its TTL expires.
package server

import (
	"context"
	"errors"
	"time"

	"github.com/Henildiyora/nexus/internal/db"
	"github.com/Henildiyora/nexus/internal/metrics"
	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/auth"
	"github.com/hashicorp/golang-lru/v2/expirable"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// DefaultAPIKeyCacheTTL controls how long a valid API key hash stays cached
	// in memory before being re-checked against CockroachDB.
	DefaultAPIKeyCacheTTL = 30 * time.Second

	// defaultAPIKeyCacheSize caps memory used by the in-memory key cache.
	defaultAPIKeyCacheSize = 1024
)

type tenantContextKey struct{}

// Authenticator verifies bearer API keys against CockroachDB with an
// expirable in-memory LRU cache of valid key hashes.
type Authenticator struct {
	pool  *pgxpool.Pool
	cache *expirable.LRU[[32]byte, string]
}

// NewAuthenticator creates an Authenticator whose in-memory cache holds up to
// 1024 valid key hashes for ttl. If ttl <= 0, DefaultAPIKeyCacheTTL is used.
func NewAuthenticator(pool *pgxpool.Pool, ttl time.Duration) *Authenticator {
	if ttl <= 0 {
		ttl = DefaultAPIKeyCacheTTL
	}
	return &Authenticator{
		pool:  pool,
		cache: expirable.NewLRU[[32]byte, string](defaultAPIKeyCacheSize, nil, ttl),
	}
}

// AuthFunc implements go-grpc-middleware's auth.AuthFunc. It extracts the
// bearer token from incoming gRPC metadata, hashes it with SHA-256, checks the
// in-memory cache, and falls back to CockroachDB only on cache miss.
func (a *Authenticator) AuthFunc(ctx context.Context) (context.Context, error) {
	rawKey, err := auth.AuthFromMD(ctx, "bearer")
	if err != nil || rawKey == "" {
		metrics.AuthRejected.WithLabelValues("missing_key").Inc()
		return nil, status.Error(codes.Unauthenticated, "missing or malformed API key")
	}

	keyHash := db.HashAPIKey(rawKey)

	// Fast path: valid key is already cached in memory (no DB query).
	if tenantID, ok := a.cache.Get(keyHash); ok {
		return context.WithValue(ctx, tenantContextKey{}, tenantID), nil
	}

	tenantID, revoked, err := db.LookupAPIKey(ctx, a.pool, keyHash)
	if err != nil {
		if errors.Is(err, db.ErrAPIKeyNotFound) {
			metrics.AuthRejected.WithLabelValues("invalid_key").Inc()
			return nil, status.Error(codes.Unauthenticated, "invalid API key")
		}
		return nil, status.Errorf(codes.Internal, "failed to verify API key: %v", err)
	}
	if revoked {
		metrics.AuthRejected.WithLabelValues("revoked_key").Inc()
		return nil, status.Error(codes.Unauthenticated, "API key has been revoked")
	}

	// Only cache valid, active keys. A key revoked later stays usable until TTL ends.
	a.cache.Add(keyHash, tenantID)
	return context.WithValue(ctx, tenantContextKey{}, tenantID), nil
}

// TenantFromContext returns the tenant ID attached by AuthFunc, if present.
func TenantFromContext(ctx context.Context) (string, bool) {
	tenantID, ok := ctx.Value(tenantContextKey{}).(string)
	return tenantID, ok && tenantID != ""
}

// resolveTenant returns the authenticated tenant ID from ctx. If the caller
// also supplied a non-empty tenant_id field that does not match the key's
// tenant, the request is rejected with codes.PermissionDenied.
func resolveTenant(ctx context.Context, requestedTenantID string) (string, error) {
	authTenant, ok := TenantFromContext(ctx)
	if !ok {
		metrics.AuthRejected.WithLabelValues("missing_key").Inc()
		return "", status.Error(codes.Unauthenticated, "unauthenticated request")
	}
	if requestedTenantID != "" && requestedTenantID != authTenant {
		metrics.AuthRejected.WithLabelValues("tenant_mismatch").Inc()
		return "", status.Error(codes.PermissionDenied, "tenant_id does not match authenticated API key")
	}
	return authTenant, nil
}

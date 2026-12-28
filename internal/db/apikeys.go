// Package db API key storage and verification helpers.
// Raw API keys are generated randomly and returned once on creation. Only the
// SHA-256 hash is stored in CockroachDB so a database dump never exposes usable
// keys.
package db

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// apiKeyPrefix makes Nexus keys easy to spot in logs or secret scanners.
const apiKeyPrefix = "nx_"

// APIKey holds non-secret metadata about a stored API key.
type APIKey struct {
	ID        uuid.UUID
	TenantID  string
	Label     string
	CreatedAt time.Time
	RevokedAt *time.Time
}

// InitAPIKeysSchema creates the api_keys table if it does not already exist.
// Only SHA-256 hashes (key_hash) are persisted; raw keys are never stored.
func InitAPIKeysSchema(ctx context.Context, pool *pgxpool.Pool) error {
	query := `
	CREATE TABLE IF NOT EXISTS api_keys (
		id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
		key_hash   BYTES NOT NULL UNIQUE,
		tenant_id  STRING NOT NULL,
		label      STRING NOT NULL DEFAULT '',
		created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
		revoked_at TIMESTAMPTZ
	);
	`
	if _, err := pool.Exec(ctx, query); err != nil {
		return fmt.Errorf("failed to create api_keys table: %w", err)
	}
	return nil
}

// HashAPIKey returns the SHA-256 digest of a raw API key.
func HashAPIKey(rawKey string) [32]byte {
	return sha256.Sum256([]byte(rawKey))
}

// generateAPIKey creates a 256-bit random key formatted as "nx_<base64url>".
func generateAPIKey() (string, error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("failed to generate random key bytes: %w", err)
	}
	return apiKeyPrefix + base64.RawURLEncoding.EncodeToString(buf), nil
}

// CreateAPIKey generates a new random key for tenantID, stores only its SHA-256
// hash in CockroachDB, and returns the raw key once for the caller to hand out.
func CreateAPIKey(ctx context.Context, pool *pgxpool.Pool, tenantID, label string) (string, APIKey, error) {
	if !isSafeIdentifier(tenantID) {
		return "", APIKey{}, fmt.Errorf("invalid tenant id format: %q", tenantID)
	}

	rawKey, err := generateAPIKey()
	if err != nil {
		return "", APIKey{}, err
	}
	hash := HashAPIKey(rawKey)

	var k APIKey
	query := `
		INSERT INTO api_keys (key_hash, tenant_id, label)
		VALUES ($1, $2, $3)
		RETURNING id, tenant_id, label, created_at, revoked_at;
	`
	err = pool.QueryRow(ctx, query, hash[:], tenantID, label).Scan(
		&k.ID, &k.TenantID, &k.Label, &k.CreatedAt, &k.RevokedAt,
	)
	if err != nil {
		return "", APIKey{}, fmt.Errorf("failed to insert api key: %w", err)
	}
	return rawKey, k, nil
}

// RevokeAPIKey marks an active API key as revoked. Note that if the server has
// this key cached in memory, it may remain accepted until the cache TTL expires.
func RevokeAPIKey(ctx context.Context, pool *pgxpool.Pool, id uuid.UUID) error {
	query := `
		UPDATE api_keys
		SET revoked_at = now()
		WHERE id = $1 AND revoked_at IS NULL;
	`
	tag, err := pool.Exec(ctx, query, id)
	if err != nil {
		return fmt.Errorf("failed to revoke api key: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("no active api key found with id=%s", id)
	}
	return nil
}

// ListAPIKeys returns metadata for all API keys (newest first), excluding hashes.
func ListAPIKeys(ctx context.Context, pool *pgxpool.Pool) ([]APIKey, error) {
	query := `
		SELECT id, tenant_id, label, created_at, revoked_at
		FROM api_keys
		ORDER BY created_at DESC;
	`
	rows, err := pool.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("failed to list api keys: %w", err)
	}
	defer rows.Close()

	var keys []APIKey
	for rows.Next() {
		var k APIKey
		if err := rows.Scan(&k.ID, &k.TenantID, &k.Label, &k.CreatedAt, &k.RevokedAt); err != nil {
			return nil, fmt.Errorf("failed to scan api key: %w", err)
		}
		keys = append(keys, k)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("api key row iteration error: %w", err)
	}
	return keys, nil
}

// ErrAPIKeyNotFound is returned when no key matches the given hash.
var ErrAPIKeyNotFound = errors.New("api key not found")

// LookupAPIKey fetches the tenant and revocation status for a hashed API key.
// Safe to run as nexus_app, which only holds SELECT on api_keys.
func LookupAPIKey(ctx context.Context, pool *pgxpool.Pool, keyHash [32]byte) (tenantID string, revoked bool, err error) {
	query := `
		SELECT tenant_id, revoked_at IS NOT NULL
		FROM api_keys
		WHERE key_hash = $1;
	`
	err = pool.QueryRow(ctx, query, keyHash[:]).Scan(&tenantID, &revoked)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, ErrAPIKeyNotFound
	}
	if err != nil {
		return "", false, fmt.Errorf("failed to look up api key: %w", err)
	}
	return tenantID, revoked, nil
}

// Command apikeys manages per-tenant API keys stored as SHA-256 hashes in
// CockroachDB. Raw keys are printed once on creation and never stored or logged.
//
// Usage:
//
//	go run ./cmd/apikeys create -tenant <tenant_id> [-label <name>]
//	go run ./cmd/apikeys revoke -id <key_uuid>
//	go run ./cmd/apikeys list
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/Henildiyora/nexus/internal/db"
	"github.com/google/uuid"
	"github.com/joho/godotenv"
)

func main() {
	_ = godotenv.Load()

	if len(os.Args) < 2 {
		printUsage()
		os.Exit(2)
	}

	adminURL := os.Getenv("DATABASE_URL_ADMIN")
	if adminURL == "" {
		log.Fatal("DATABASE_URL_ADMIN is required (for local Compose: postgresql://root@127.0.0.1:26257/defaultdb?sslmode=disable)")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := db.ConnectDB(ctx, adminURL)
	if err != nil {
		log.Fatalf("connect failed: %v", err)
	}
	defer pool.Close()

	// Ensure the table exists so the CLI works even before the server starts once.
	if err := db.InitAPIKeysSchema(ctx, pool); err != nil {
		log.Fatalf("init api_keys schema failed: %v", err)
	}

	switch os.Args[1] {
	case "create":
		fs := flag.NewFlagSet("create", flag.ExitOnError)
		tenant := fs.String("tenant", "", "tenant ID this key belongs to (required)")
		label := fs.String("label", "", "optional human-readable label")
		_ = fs.Parse(os.Args[2:])

		if *tenant == "" {
			fs.Usage()
			os.Exit(2)
		}

		rawKey, meta, err := db.CreateAPIKey(ctx, pool, *tenant, *label)
		if err != nil {
			log.Fatalf("create key failed: %v", err)
		}
		fmt.Printf("ID:     %s\n", meta.ID)
		fmt.Printf("Tenant: %s\n", meta.TenantID)
		fmt.Printf("Label:  %s\n", meta.Label)
		fmt.Printf("Key:    %s\n", rawKey)
		fmt.Println("Save this key now — only its SHA-256 hash is stored in the database.")

	case "revoke":
		fs := flag.NewFlagSet("revoke", flag.ExitOnError)
		idStr := fs.String("id", "", "UUID of the API key to revoke (required)")
		_ = fs.Parse(os.Args[2:])

		id, err := uuid.Parse(*idStr)
		if err != nil {
			log.Fatalf("invalid key id: %v", err)
		}

		if err := db.RevokeAPIKey(ctx, pool, id); err != nil {
			log.Fatalf("revoke failed: %v", err)
		}
		fmt.Printf("Revoked key %s (note: cached keys stay valid until API_KEY_CACHE_TTL expires).\n", id)

	case "list":
		keys, err := db.ListAPIKeys(ctx, pool)
		if err != nil {
			log.Fatalf("list failed: %v", err)
		}
		if len(keys) == 0 {
			fmt.Println("No API keys found.")
			return
		}
		for _, k := range keys {
			state := "active"
			if k.RevokedAt != nil {
				state = "revoked at " + k.RevokedAt.Format(time.RFC3339)
			}
			fmt.Printf("%s  tenant=%s  label=%q  created=%s  %s\n",
				k.ID, k.TenantID, k.Label, k.CreatedAt.Format(time.RFC3339), state)
		}

	default:
		printUsage()
		os.Exit(2)
	}
}

func printUsage() {
	fmt.Fprintln(os.Stderr, "Usage:")
	fmt.Fprintln(os.Stderr, "  apikeys create -tenant <tenant_id> [-label <name>]")
	fmt.Fprintln(os.Stderr, "  apikeys revoke -id <key_uuid>")
	fmt.Fprintln(os.Stderr, "  apikeys list")
}

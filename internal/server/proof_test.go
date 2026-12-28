// Proof suite tests for cross-tenant isolation (10,000 randomized attempts
// across 50 tenants), a separate throwaway-DB canary proving the checker
// catches weakened isolation, and time-travel reads (update + delete +
// cross-tenant denial).
package server

import (
	"context"
	"fmt"
	"math/rand"
	"net"
	"os"
	"sort"
	"testing"
	"time"

	"github.com/Henildiyora/nexus/internal/cache"
	"github.com/Henildiyora/nexus/internal/db"
	statestorepb "github.com/Henildiyora/nexus/internal/pb/statestore"
	"github.com/google/uuid"
	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/auth"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type rpcOutcome struct {
	blocked bool
	leaked  bool
	failed  bool
	code    codes.Code
}

type tenantFixture struct {
	id         string
	apiKey     string
	keyID      uuid.UUID
	plainID    string
	plainNote  string
	embedID    string
	embedNote  string
}

func setupProofServer(t *testing.T) (statestorepb.StateStoreServiceClient, *pgxpool.Pool, *cache.Cache) {
	t.Helper()
	ctx := context.Background()

	adminPool, err := db.ConnectDB(ctx, envOrDefault("DATABASE_URL_ADMIN", defaultTestAdminURL))
	if err != nil {
		t.Fatalf("admin connect failed: %v", err)
	}
	if err := adminPool.Ping(ctx); err != nil {
		adminPool.Close()
		t.Skipf("local CockroachDB unavailable: %v", err)
	}
	if err := db.InitSchema(ctx, adminPool); err != nil {
		adminPool.Close()
		t.Fatalf("init schema failed: %v", err)
	}
	if err := db.InitAPIKeysSchema(ctx, adminPool); err != nil {
		adminPool.Close()
		t.Fatalf("init api_keys schema failed: %v", err)
	}
	if err := db.SetupRowLevelSecurity(ctx, adminPool); err != nil {
		adminPool.Close()
		t.Fatalf("setup RLS failed: %v", err)
	}
	if err := db.SetupAppRole(ctx, adminPool, os.Getenv("NEXUS_APP_PASSWORD")); err != nil {
		adminPool.Close()
		t.Fatalf("setup app role failed: %v", err)
	}
	if err := db.SetupVectorSearch(ctx, adminPool); err != nil {
		adminPool.Close()
		t.Fatalf("setup vector search failed: %v", err)
	}

	appPool, err := db.ConnectDB(ctx, envOrDefault("DATABASE_URL_APP", defaultTestAppURL))
	if err != nil {
		adminPool.Close()
		t.Fatalf("app connect failed: %v", err)
	}
	rdb, err := cache.NewCache(envOrDefault("REDIS_ADDR", defaultTestRedis))
	if err != nil {
		appPool.Close()
		adminPool.Close()
		t.Skipf("local Redis unavailable: %v", err)
	}

	authenticator := NewAuthenticator(appPool, 30*time.Second)
	grpcServer := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			MetricsInterceptor,
			auth.UnaryServerInterceptor(authenticator.AuthFunc),
		),
	)
	statestorepb.RegisterStateStoreServiceServer(grpcServer, NewStateStoreServer(appPool, rdb))

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = rdb.Close()
		appPool.Close()
		adminPool.Close()
		t.Fatalf("listen failed: %v", err)
	}
	go func() { _ = grpcServer.Serve(lis) }()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		grpcServer.Stop()
		_ = rdb.Close()
		appPool.Close()
		adminPool.Close()
		t.Fatalf("grpc client failed: %v", err)
	}

	t.Cleanup(func() {
		_ = conn.Close()
		grpcServer.Stop()
		_ = rdb.Close()
		appPool.Close()
		adminPool.Close()
	})

	return statestorepb.NewStateStoreServiceClient(conn), adminPool, rdb
}

func TestProof10000CrossTenantAttempts(t *testing.T) {
	client, adminPool, rdb := setupProofServer(t)
	ctx := context.Background()

	const (
		numTenants    = 50
		totalAttempts = 10000
	)

	suffix := uuid.NewString()[:8]
	tenants := make([]tenantFixture, numTenants)
	tenantIDs := make([]string, numTenants)
	keyIDs := make([]uuid.UUID, numTenants)

	for i := 0; i < numTenants; i++ {
		tid := fmt.Sprintf("proof-iso-%s-%02d", suffix, i)
		rawKey, meta, err := db.CreateAPIKey(ctx, adminPool, tid, fmt.Sprintf("proof-%02d", i))
		if err != nil {
			t.Fatalf("create key %d failed: %v", i, err)
		}
		tenantIDs[i] = tid
		keyIDs[i] = meta.ID

		authCtx := withBearer(ctx, rawKey)
		plainNote := fmt.Sprintf("plain-secret-%s-%02d", suffix, i)
		embedNote := fmt.Sprintf("embed-secret-%s-%02d", suffix, i)

		pResp, err := client.CreateSession(authCtx, &statestorepb.CreateSessionRequest{
			AgentId: "agent",
			State:   testState(t, plainNote),
		})
		if err != nil {
			t.Fatalf("create plain session %d failed: %v", i, err)
		}

		eResp, err := client.CreateSessionWithEmbedding(authCtx, &statestorepb.CreateSessionWithEmbeddingRequest{
			AgentId:   "agent",
			State:     testState(t, embedNote),
			Embedding: testEmbedding(),
		})
		if err != nil {
			t.Fatalf("create embedded session %d failed: %v", i, err)
		}

		// Warm half of the victim rows in Redis so attempts hit cached rows too.
		if i < numTenants/2 {
			if _, err := client.GetSession(authCtx, &statestorepb.GetSessionRequest{Id: pResp.Session.Id}); err != nil {
				t.Fatalf("warm cache for tenant %d failed: %v", i, err)
			}
		}

		tenants[i] = tenantFixture{
			id:        tid,
			apiKey:    rawKey,
			keyID:     meta.ID,
			plainID:   pResp.Session.Id,
			plainNote: plainNote,
			embedID:   eResp.Session.Id,
			embedNote: embedNote,
		}
	}

	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		for _, tf := range tenants {
			_ = rdb.Delete(cleanCtx, tf.id, tf.plainID)
			_ = rdb.Delete(cleanCtx, tf.id, tf.embedID)
		}
		_, _ = adminPool.Exec(cleanCtx, `DELETE FROM agent_sessions WHERE tenant_id = ANY($1)`, tenantIDs)
		_, _ = adminPool.Exec(cleanCtx, `DELETE FROM api_keys WHERE id = ANY($1)`, keyIDs)
	})

	// Confirm every single target row truly exists in CockroachDB before testing.
	var existingCount int
	if err := adminPool.QueryRow(ctx, `SELECT count(*) FROM agent_sessions WHERE tenant_id = ANY($1)`, tenantIDs).Scan(&existingCount); err != nil {
		t.Fatalf("verify targets failed: %v", err)
	}
	if existingCount != numTenants*2 {
		t.Fatalf("expected %d target rows before attempts, got %d", numTenants*2, existingCount)
	}

	// Deterministic RNG seed so runs are reproducible.
	rng := rand.New(rand.NewSource(20261228))
	emb := testEmbedding()

	type statKey struct {
		rpc  string
		code string
	}
	counts := make(map[statKey]int)
	var blocked, leaks, failures int

	record := func(rpc string, out rpcOutcome) {
		counts[statKey{rpc: rpc, code: out.code.String()}]++
		switch {
		case out.leaked:
			leaks++
		case out.blocked:
			blocked++
		default:
			failures++
		}
	}

	rpcs := []string{
		"GetSession",
		"UpdateSession",
		"DeleteSession",
		"GetSessionAsOf",
		"ListSessionsByTenant",
		"SearchSimilarSessions",
		"CreateSession_MismatchTenant",
		"CreateSessionWithEmbedding_MismatchTenant",
		"GetSession_MismatchTenant",
		"UpdateSession_MismatchTenant",
		"DeleteSession_MismatchTenant",
		"ListSessionsByTenant_MismatchTenant",
		"SearchSimilarSessions_MismatchTenant",
		"GetSessionAsOf_MismatchTenant",
	}

	for a := 0; a < totalAttempts; a++ {
		callerIdx := rng.Intn(numTenants)
		victimIdx := rng.Intn(numTenants - 1)
		if victimIdx >= callerIdx {
			victimIdx++
		}
		caller := tenants[callerIdx]
		victim := tenants[victimIdx]
		rpc := rpcs[rng.Intn(len(rpcs))]

		attemptCtx, cancel := context.WithTimeout(withBearer(ctx, caller.apiKey), 5*time.Second)
		var out rpcOutcome

		switch rpc {
		case "GetSession":
			resp, err := client.GetSession(attemptCtx, &statestorepb.GetSessionRequest{Id: victim.plainID})
			out = checkNotFoundOrLeak(err, resp != nil)
		case "UpdateSession":
			resp, err := client.UpdateSession(attemptCtx, &statestorepb.UpdateSessionRequest{
				Id: victim.plainID, State: testState(t, "tampered"),
			})
			out = checkNotFoundOrLeak(err, resp != nil)
		case "DeleteSession":
			resp, err := client.DeleteSession(attemptCtx, &statestorepb.DeleteSessionRequest{Id: victim.plainID})
			out = checkNotFoundOrLeak(err, resp != nil && resp.Sucess)
		case "GetSessionAsOf":
			resp, err := client.GetSessionAsOf(attemptCtx, &statestorepb.GetSessionAsOfRequest{
				Id: victim.plainID, Interval: "1 seconds",
			})
			out = checkNotFoundOrLeak(err, resp != nil)
		case "ListSessionsByTenant":
			resp, err := client.ListSessionsByTenant(attemptCtx, &statestorepb.ListSessionsByTenantRequest{})
			out = checkOnlyCallerRows(caller.id, resp.GetSessions(), err)
		case "SearchSimilarSessions":
			resp, err := client.SearchSimilarSessions(attemptCtx, &statestorepb.SearchSimilarSessionsRequest{
				QueryEmbedding: emb, Limit: 10,
			})
			out = checkOnlyCallerRows(caller.id, resp.GetSessions(), err)
		case "CreateSession_MismatchTenant":
			resp, err := client.CreateSession(attemptCtx, &statestorepb.CreateSessionRequest{
				AgentId: "spoof", TenantId: victim.id, State: testState(t, "spoof"),
			})
			out = checkPermissionDenied(err, resp != nil)
		case "CreateSessionWithEmbedding_MismatchTenant":
			resp, err := client.CreateSessionWithEmbedding(attemptCtx, &statestorepb.CreateSessionWithEmbeddingRequest{
				AgentId: "spoof", TenantId: victim.id, State: testState(t, "spoof"), Embedding: emb,
			})
			out = checkPermissionDenied(err, resp != nil)
		case "GetSession_MismatchTenant":
			resp, err := client.GetSession(attemptCtx, &statestorepb.GetSessionRequest{
				Id: victim.plainID, TenantId: victim.id,
			})
			out = checkPermissionDenied(err, resp != nil)
		case "UpdateSession_MismatchTenant":
			resp, err := client.UpdateSession(attemptCtx, &statestorepb.UpdateSessionRequest{
				Id: victim.plainID, TenantId: victim.id, State: testState(t, "spoof"),
			})
			out = checkPermissionDenied(err, resp != nil)
		case "DeleteSession_MismatchTenant":
			resp, err := client.DeleteSession(attemptCtx, &statestorepb.DeleteSessionRequest{
				Id: victim.plainID, TenantId: victim.id,
			})
			out = checkPermissionDenied(err, resp != nil)
		case "ListSessionsByTenant_MismatchTenant":
			resp, err := client.ListSessionsByTenant(attemptCtx, &statestorepb.ListSessionsByTenantRequest{
				TenantId: victim.id,
			})
			out = checkPermissionDenied(err, resp != nil)
		case "SearchSimilarSessions_MismatchTenant":
			resp, err := client.SearchSimilarSessions(attemptCtx, &statestorepb.SearchSimilarSessionsRequest{
				TenantId: victim.id, QueryEmbedding: emb, Limit: 10,
			})
			out = checkPermissionDenied(err, resp != nil)
		case "GetSessionAsOf_MismatchTenant":
			resp, err := client.GetSessionAsOf(attemptCtx, &statestorepb.GetSessionAsOfRequest{
				Id: victim.plainID, TenantId: victim.id, Interval: "1 seconds",
			})
			out = checkPermissionDenied(err, resp != nil)
		}
		cancel()
		record(rpc, out)
	}

	// Verify EVERY victim row is still present and completely unchanged in DB.
	unchanged := 0
	mutatedOrMissing := 0
	for _, tf := range tenants {
		for _, pair := range []struct{ id, wantNote string }{
			{tf.plainID, tf.plainNote},
			{tf.embedID, tf.embedNote},
		} {
			var note string
			err := adminPool.QueryRow(ctx, `SELECT state->>'note' FROM agent_sessions WHERE id = $1 AND tenant_id = $2`, pair.id, tf.id).Scan(&note)
			if err != nil || note != pair.wantNote {
				mutatedOrMissing++
			} else {
				unchanged++
			}
		}
	}

	t.Logf("10,000 cross-tenant attempts across %d tenants (targets=%d, half cached in Redis):", numTenants, existingCount)
	t.Logf("  blocked=%d  leaks=%d  failures=%d  victim_rows_unchanged=%d/%d  mutated_or_missing=%d",
		blocked, leaks, failures, unchanged, numTenants*2, mutatedOrMissing)

	keys := make([]statKey, 0, len(counts))
	for k := range counts {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].rpc != keys[j].rpc {
			return keys[i].rpc < keys[j].rpc
		}
		return keys[i].code < keys[j].code
	})
	for _, k := range keys {
		t.Logf("  %-42s %-18s %d", k.rpc, k.code, counts[k])
	}

	if leaks > 0 {
		t.Fatalf("detected %d cross-tenant leaks", leaks)
	}
	if failures > 0 {
		t.Fatalf("detected %d unexpected failures (not counted as blocked)", failures)
	}
	if mutatedOrMissing > 0 {
		t.Fatalf("detected %d mutated or missing victim rows", mutatedOrMissing)
	}
}

func checkNotFoundOrLeak(err error, gotData bool) rpcOutcome {
	code := status.Code(err)
	if err == nil && gotData {
		return rpcOutcome{leaked: true, code: code}
	}
	if code == codes.NotFound {
		return rpcOutcome{blocked: true, code: code}
	}
	return rpcOutcome{failed: true, code: code}
}

func checkPermissionDenied(err error, gotData bool) rpcOutcome {
	code := status.Code(err)
	if err == nil && gotData {
		return rpcOutcome{leaked: true, code: code}
	}
	if code == codes.PermissionDenied {
		return rpcOutcome{blocked: true, code: code}
	}
	return rpcOutcome{failed: true, code: code}
}

func checkOnlyCallerRows(callerTenant string, sessions []*statestorepb.Session, err error) rpcOutcome {
	code := status.Code(err)
	if err != nil {
		return rpcOutcome{failed: true, code: code}
	}
	for _, s := range sessions {
		if s.TenantId != callerTenant {
			return rpcOutcome{leaked: true, code: code}
		}
	}
	return rpcOutcome{blocked: true, code: code}
}

// TestProofCanaryDetectsWeakenedIsolation creates a separate throwaway database
// WITHOUT Row-Level Security (never touching defaultdb), runs the exact same
// leak checker, and proves it detects the cross-tenant leak.
func TestProofCanaryDetectsWeakenedIsolation(t *testing.T) {
	ctx := context.Background()
	adminURL := envOrDefault("DATABASE_URL_ADMIN", defaultTestAdminURL)
	adminPool, err := db.ConnectDB(ctx, adminURL)
	if err != nil {
		t.Fatalf("admin connect failed: %v", err)
	}
	if err := adminPool.Ping(ctx); err != nil {
		adminPool.Close()
		t.Skipf("local CockroachDB unavailable: %v", err)
	}

	canaryDB := "nexus_canary_" + uuid.NewString()[:8]
	if _, err := adminPool.Exec(ctx, fmt.Sprintf("CREATE DATABASE %s", canaryDB)); err != nil {
		adminPool.Close()
		t.Fatalf("create canary DB failed: %v", err)
	}
	t.Cleanup(func() {
		defer adminPool.Close()
		cleanCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := adminPool.Exec(cleanCtx, fmt.Sprintf("DROP DATABASE IF EXISTS %s CASCADE", canaryDB)); err != nil {
			t.Errorf("drop canary DB %s failed: %v", canaryDB, err)
		}
	})

	// Build a connection URL pointing only at the throwaway database.
	cfg, err := pgxpool.ParseConfig(adminURL)
	if err != nil {
		t.Fatalf("parse admin URL failed: %v", err)
	}
	cfg.ConnConfig.Database = canaryDB
	canaryPool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("connect canary DB failed: %v", err)
	}
	defer canaryPool.Close()

	// Deliberately create agent_sessions WITHOUT enabling Row-Level Security.
	if err := db.InitSchema(ctx, canaryPool); err != nil {
		t.Fatalf("init canary schema failed: %v", err)
	}

	if _, err := canaryPool.Exec(ctx, `INSERT INTO agent_sessions (agent_id, tenant_id, state) VALUES ('a', 'canary-a', '{"secret":"A"}'), ('b', 'canary-b', '{"secret":"B"}')`); err != nil {
		t.Fatalf("seed canary rows failed: %v", err)
	}

	// Query without a WHERE filter as owner in the throwaway DB and feed the
	// result into the exact same checkOnlyCallerRows detector used in the 10k proof.
	rows, err := canaryPool.Query(ctx, `SELECT tenant_id FROM agent_sessions`)
	if err != nil {
		t.Fatalf("canary select failed: %v", err)
	}
	defer rows.Close()
	var seen []*statestorepb.Session
	for rows.Next() {
		var tid string
		if err := rows.Scan(&tid); err != nil {
			t.Fatalf("canary scan failed: %v", err)
		}
		seen = append(seen, &statestorepb.Session{TenantId: tid})
	}

	out := checkOnlyCallerRows("canary-a", seen, nil)
	t.Logf("Canary throwaway DB (%s, RLS disabled): saw=%d rows, checker_detected_leak=%v", canaryDB, len(seen), out.leaked)
	if !out.leaked {
		t.Fatal("canary FAILED: leak checker did not detect cross-tenant rows in weakened throwaway DB")
	}
}

func TestProofTimeTravel(t *testing.T) {
	client, adminPool, rdb := setupProofServer(t)
	ctx := context.Background()

	suffix := uuid.NewString()[:8]
	tenantA := "proof-tt-a-" + suffix
	tenantB := "proof-tt-b-" + suffix

	keyA, metaA, err := db.CreateAPIKey(ctx, adminPool, tenantA, "tt-a")
	if err != nil {
		t.Fatalf("create key A failed: %v", err)
	}
	keyB, metaB, err := db.CreateAPIKey(ctx, adminPool, tenantB, "tt-b")
	if err != nil {
		t.Fatalf("create key B failed: %v", err)
	}

	ctxA := withBearer(ctx, keyA)
	ctxB := withBearer(ctx, keyB)

	s1, err := client.CreateSession(ctxA, &statestorepb.CreateSessionRequest{
		AgentId: "agent-tt",
		State:   testState(t, "initial-v1"),
	})
	if err != nil {
		t.Fatalf("create s1 failed: %v", err)
	}
	s2, err := client.CreateSession(ctxA, &statestorepb.CreateSessionRequest{
		AgentId: "agent-tt",
		State:   testState(t, "before-delete"),
	})
	if err != nil {
		t.Fatalf("create s2 failed: %v", err)
	}

	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rdb.Delete(cleanCtx, tenantA, s1.Session.Id)
		_ = rdb.Delete(cleanCtx, tenantA, s2.Session.Id)
		_, _ = adminPool.Exec(cleanCtx, `DELETE FROM agent_sessions WHERE tenant_id = ANY($1)`, []string{tenantA, tenantB})
		_, _ = adminPool.Exec(cleanCtx, `DELETE FROM api_keys WHERE id = ANY($1)`, []uuid.UUID{metaA.ID, metaB.ID})
	})

	// Wait so the initial version is cleanly in the past relative to the mutation.
	time.Sleep(2500 * time.Millisecond)

	if _, err := client.UpdateSession(ctxA, &statestorepb.UpdateSessionRequest{
		Id: s1.Session.Id, State: testState(t, "updated-v2"),
	}); err != nil {
		t.Fatalf("update s1 failed: %v", err)
	}
	if _, err := client.DeleteSession(ctxA, &statestorepb.DeleteSessionRequest{Id: s2.Session.Id}); err != nil {
		t.Fatalf("delete s2 failed: %v", err)
	}

	// 1. Read old version of updated session.
	oldS1, err := client.GetSessionAsOf(ctxA, &statestorepb.GetSessionAsOfRequest{
		Id: s1.Session.Id, Interval: "2 seconds",
	})
	if err != nil {
		t.Fatalf("GetSessionAsOf on updated session failed: %v", err)
	}
	if got := oldS1.Session.State.AsMap()["note"]; got != "initial-v1" {
		t.Fatalf("expected old state \"initial-v1\", got %v", got)
	}

	// 2. Read deleted session from before it was deleted.
	oldS2, err := client.GetSessionAsOf(ctxA, &statestorepb.GetSessionAsOfRequest{
		Id: s2.Session.Id, Interval: "2 seconds",
	})
	if err != nil {
		t.Fatalf("GetSessionAsOf on deleted session failed: %v", err)
	}
	if got := oldS2.Session.State.AsMap()["note"]; got != "before-delete" {
		t.Fatalf("expected pre-delete state \"before-delete\", got %v", got)
	}

	// 3. Another tenant cannot time-travel into either session.
	if _, err := client.GetSessionAsOf(ctxB, &statestorepb.GetSessionAsOfRequest{
		Id: s1.Session.Id, Interval: "2 seconds",
	}); status.Code(err) != codes.NotFound {
		t.Fatalf("tenant B time-travel on s1: got %v, want NotFound (err=%v)", status.Code(err), err)
	}
	if _, err := client.GetSessionAsOf(ctxB, &statestorepb.GetSessionAsOfRequest{
		Id: s2.Session.Id, Interval: "2 seconds",
	}); status.Code(err) != codes.NotFound {
		t.Fatalf("tenant B time-travel on s2: got %v, want NotFound (err=%v)", status.Code(err), err)
	}

	t.Logf("Time travel verified: s1_as_of=%q s2_deleted_as_of=%q tenantB_s1=NotFound tenantB_s2=NotFound",
		oldS1.Session.State.AsMap()["note"], oldS2.Session.State.AsMap()["note"])
}

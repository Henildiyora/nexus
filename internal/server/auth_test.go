// Integration tests for API key authentication, key caching, tenant
// isolation across all 8 RPCs, and cache invalidation on DeleteSession.
//
// Each test creates its own unique tenant IDs and API keys, deletes all rows
// and Redis keys it creates via t.Cleanup, and never commits or logs raw keys.
package server

import (
	"context"
	"fmt"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Henildiyora/nexus/internal/cache"
	"github.com/Henildiyora/nexus/internal/db"
	"github.com/Henildiyora/nexus/internal/metrics"
	statestorepb "github.com/Henildiyora/nexus/internal/pb/statestore"
	"github.com/google/uuid"
	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/auth"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

const (
	defaultTestAdminURL = "postgresql://root@127.0.0.1:26257/defaultdb?sslmode=disable"
	defaultTestAppURL   = "postgresql://nexus_app@127.0.0.1:26257/defaultdb?sslmode=disable"
	defaultTestRedis    = "127.0.0.1:6379"
)

// queryCounter implements pgx.QueryTracer to count every SQL statement sent on
// the app connection pool.
type queryCounter struct {
	count atomic.Int64
}

func (q *queryCounter) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	q.count.Add(1)
	return ctx
}

func (q *queryCounter) TraceQueryEnd(_ context.Context, _ *pgx.Conn, _ pgx.TraceQueryEndData) {}

type testEnv struct {
	client       statestorepb.StateStoreServiceClient
	adminPool    *pgxpool.Pool
	appQueries   *queryCounter
	tenantA      string
	tenantB      string
	keyA         string
	keyAID       uuid.UUID
	keyB         string
	keyBID       uuid.UUID
	rdb          *cache.Cache
	createdIDs   []struct{ tenant, id string }
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func withBearer(ctx context.Context, apiKey string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "authorization", "bearer "+apiKey)
}

func setupTestEnv(t *testing.T, keyCacheTTL time.Duration) *testEnv {
	t.Helper()

	ctx := context.Background()
	adminURL := envOrDefault("DATABASE_URL_ADMIN", defaultTestAdminURL)
	appURL := envOrDefault("DATABASE_URL_APP", defaultTestAppURL)
	redisAddr := envOrDefault("REDIS_ADDR", defaultTestRedis)

	adminPool, err := db.ConnectDB(ctx, adminURL)
	if err != nil {
		t.Fatalf("admin connect failed: %v", err)
	}
	if err := adminPool.Ping(ctx); err != nil {
		adminPool.Close()
		t.Skipf("local CockroachDB not reachable at %s: %v", adminURL, err)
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

	tracer := &queryCounter{}
	appCfg, err := pgxpool.ParseConfig(appURL)
	if err != nil {
		adminPool.Close()
		t.Fatalf("parse app URL failed: %v", err)
	}
	appCfg.ConnConfig.Tracer = tracer
	appPool, err := pgxpool.NewWithConfig(ctx, appCfg)
	if err != nil {
		adminPool.Close()
		t.Fatalf("app connect failed: %v", err)
	}

	rdb, err := cache.NewCache(redisAddr)
	if err != nil {
		appPool.Close()
		adminPool.Close()
		t.Skipf("local Redis not reachable at %s: %v", redisAddr, err)
	}

	suffix := uuid.NewString()[:8]
	tenantA := "test-a-" + suffix
	tenantB := "test-b-" + suffix

	keyA, metaA, err := db.CreateAPIKey(ctx, adminPool, tenantA, "test-a")
	if err != nil {
		appPool.Close()
		adminPool.Close()
		t.Fatalf("create key A failed: %v", err)
	}
	keyB, metaB, err := db.CreateAPIKey(ctx, adminPool, tenantB, "test-b")
	if err != nil {
		appPool.Close()
		adminPool.Close()
		t.Fatalf("create key B failed: %v", err)
	}

	authenticator := NewAuthenticator(appPool, keyCacheTTL)
	grpcServer := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			MetricsInterceptor,
			auth.UnaryServerInterceptor(authenticator.AuthFunc),
		),
	)
	statestorepb.RegisterStateStoreServiceServer(grpcServer, NewStateStoreServer(appPool, rdb))

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		appPool.Close()
		adminPool.Close()
		t.Fatalf("listen failed: %v", err)
	}
	go func() { _ = grpcServer.Serve(lis) }()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		grpcServer.Stop()
		appPool.Close()
		adminPool.Close()
		t.Fatalf("grpc client failed: %v", err)
	}

	env := &testEnv{
		client:     statestorepb.NewStateStoreServiceClient(conn),
		adminPool:  adminPool,
		appQueries: tracer,
		tenantA:    tenantA,
		tenantB:    tenantB,
		keyA:       keyA,
		keyAID:     metaA.ID,
		keyB:       keyB,
		keyBID:     metaB.ID,
		rdb:        rdb,
	}

	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, item := range env.createdIDs {
			_ = rdb.Delete(cleanupCtx, item.tenant, item.id)
		}
		_, _ = adminPool.Exec(cleanupCtx, `DELETE FROM agent_sessions WHERE tenant_id = ANY($1)`, []string{tenantA, tenantB})
		_, _ = adminPool.Exec(cleanupCtx, `DELETE FROM api_keys WHERE id = ANY($1)`, []uuid.UUID{metaA.ID, metaB.ID})
		_ = conn.Close()
		grpcServer.Stop()
		appPool.Close()
		adminPool.Close()
	})

	return env
}

func testState(t *testing.T, note string) *structpb.Struct {
	t.Helper()
	s, err := structpb.NewStruct(map[string]interface{}{"note": note})
	if err != nil {
		t.Fatalf("NewStruct failed: %v", err)
	}
	return s
}

func testEmbedding() []float32 {
	v := make([]float32, 384)
	v[0] = 0.5
	v[1] = 0.5
	return v
}

func TestAuthRejectsMissingWrongAndRevokedKeys(t *testing.T) {
	const shortTTL = 150 * time.Millisecond
	env := setupTestEnv(t, shortTTL)
	ctx := context.Background()

	// 1. Missing key
	beforeMissing := testutil.ToFloat64(metrics.AuthRejected.WithLabelValues("missing_key"))
	_, err := env.client.ListSessionsByTenant(ctx, &statestorepb.ListSessionsByTenantRequest{})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("missing key: got code %v, want Unauthenticated (err=%v)", status.Code(err), err)
	}
	if after := testutil.ToFloat64(metrics.AuthRejected.WithLabelValues("missing_key")); after <= beforeMissing {
		t.Fatalf("expected missing_key rejection metric to increment (before=%v after=%v)", beforeMissing, after)
	}

	// 2. Wrong key
	beforeInvalid := testutil.ToFloat64(metrics.AuthRejected.WithLabelValues("invalid_key"))
	_, err = env.client.ListSessionsByTenant(withBearer(ctx, "nx_not-a-real-key"), &statestorepb.ListSessionsByTenantRequest{})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("wrong key: got code %v, want Unauthenticated (err=%v)", status.Code(err), err)
	}
	if after := testutil.ToFloat64(metrics.AuthRejected.WithLabelValues("invalid_key")); after <= beforeInvalid {
		t.Fatalf("expected invalid_key rejection metric to increment (before=%v after=%v)", beforeInvalid, after)
	}

	// 3. Revoked key: first call succeeds and populates the 150ms cache.
	if _, err := env.client.ListSessionsByTenant(withBearer(ctx, env.keyA), &statestorepb.ListSessionsByTenantRequest{}); err != nil {
		t.Fatalf("valid key failed before revoke: %v", err)
	}
	if err := db.RevokeAPIKey(ctx, env.adminPool, env.keyAID); err != nil {
		t.Fatalf("revoke key failed: %v", err)
	}

	// Wait past the short cache TTL so the next call re-checks CockroachDB.
	time.Sleep(shortTTL + 100*time.Millisecond)

	beforeRevoked := testutil.ToFloat64(metrics.AuthRejected.WithLabelValues("revoked_key"))
	_, err = env.client.ListSessionsByTenant(withBearer(ctx, env.keyA), &statestorepb.ListSessionsByTenantRequest{})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("revoked key after TTL: got code %v, want Unauthenticated (err=%v)", status.Code(err), err)
	}
	if after := testutil.ToFloat64(metrics.AuthRejected.WithLabelValues("revoked_key")); after <= beforeRevoked {
		t.Fatalf("expected revoked_key rejection metric to increment (before=%v after=%v)", beforeRevoked, after)
	}
}

func TestCrossTenantIsolationAcrossAllRPCs(t *testing.T) {
	env := setupTestEnv(t, 30*time.Second)
	ctx := context.Background()
	ctxA := withBearer(ctx, env.keyA)
	ctxB := withBearer(ctx, env.keyB)

	// Tenant A creates a normal session and an embedded session (omitting TenantId).
	createdA, err := env.client.CreateSession(ctxA, &statestorepb.CreateSessionRequest{
		AgentId: "agent-a",
		State:   testState(t, "secret owned by A"),
	})
	if err != nil {
		t.Fatalf("tenant A CreateSession failed: %v", err)
	}
	if createdA.Session.TenantId != env.tenantA {
		t.Fatalf("expected tenant %s from key, got %s", env.tenantA, createdA.Session.TenantId)
	}
	env.createdIDs = append(env.createdIDs, struct{ tenant, id string }{env.tenantA, createdA.Session.Id})

	embA, err := env.client.CreateSessionWithEmbedding(ctxA, &statestorepb.CreateSessionWithEmbeddingRequest{
		AgentId:   "agent-a",
		State:     testState(t, "embedded secret owned by A"),
		Embedding: testEmbedding(),
	})
	if err != nil {
		t.Fatalf("tenant A CreateSessionWithEmbedding failed: %v", err)
	}
	env.createdIDs = append(env.createdIDs, struct{ tenant, id string }{env.tenantA, embA.Session.Id})

	// Tenant B tries to read, update, and delete Tenant A's session with its own key.
	if _, err := env.client.GetSession(ctxB, &statestorepb.GetSessionRequest{Id: createdA.Session.Id}); status.Code(err) != codes.NotFound {
		t.Fatalf("tenant B GetSession: got %v, want NotFound (err=%v)", status.Code(err), err)
	}
	if _, err := env.client.UpdateSession(ctxB, &statestorepb.UpdateSessionRequest{
		Id:    createdA.Session.Id,
		State: testState(t, "tampered by B"),
	}); status.Code(err) != codes.NotFound {
		t.Fatalf("tenant B UpdateSession: got %v, want NotFound (err=%v)", status.Code(err), err)
	}
	if _, err := env.client.DeleteSession(ctxB, &statestorepb.DeleteSessionRequest{Id: createdA.Session.Id}); status.Code(err) != codes.NotFound {
		t.Fatalf("tenant B DeleteSession: got %v, want NotFound (err=%v)", status.Code(err), err)
	}

	// Tenant B's list and semantic search must not return Tenant A's rows.
	listB, err := env.client.ListSessionsByTenant(ctxB, &statestorepb.ListSessionsByTenantRequest{})
	if err != nil {
		t.Fatalf("tenant B list failed: %v", err)
	}
	if len(listB.Sessions) != 0 {
		t.Fatalf("expected 0 sessions for tenant B, got %d", len(listB.Sessions))
	}
	searchB, err := env.client.SearchSimilarSessions(ctxB, &statestorepb.SearchSimilarSessionsRequest{
		QueryEmbedding: testEmbedding(),
		Limit:          5,
	})
	if err != nil {
		t.Fatalf("tenant B semantic search failed: %v", err)
	}
	if len(searchB.Sessions) != 0 {
		t.Fatalf("expected 0 semantic matches for tenant B, got %d", len(searchB.Sessions))
	}

	// All 8 RPCs must reject a mismatched tenant_id with PermissionDenied.
	mismatchedCalls := []struct {
		name string
		call func() error
	}{
		{"CreateSession", func() error {
			_, err := env.client.CreateSession(ctxA, &statestorepb.CreateSessionRequest{
				AgentId: "agent-a", TenantId: env.tenantB, State: testState(t, "spoof"),
			})
			return err
		}},
		{"CreateSessionWithEmbedding", func() error {
			_, err := env.client.CreateSessionWithEmbedding(ctxA, &statestorepb.CreateSessionWithEmbeddingRequest{
				AgentId: "agent-a", TenantId: env.tenantB, State: testState(t, "spoof"), Embedding: testEmbedding(),
			})
			return err
		}},
		{"GetSession", func() error {
			_, err := env.client.GetSession(ctxA, &statestorepb.GetSessionRequest{
				Id: createdA.Session.Id, TenantId: env.tenantB,
			})
			return err
		}},
		{"ListSessionsByTenant", func() error {
			_, err := env.client.ListSessionsByTenant(ctxA, &statestorepb.ListSessionsByTenantRequest{
				TenantId: env.tenantB,
			})
			return err
		}},
		{"UpdateSession", func() error {
			_, err := env.client.UpdateSession(ctxA, &statestorepb.UpdateSessionRequest{
				Id: createdA.Session.Id, TenantId: env.tenantB, State: testState(t, "spoof"),
			})
			return err
		}},
		{"DeleteSession", func() error {
			_, err := env.client.DeleteSession(ctxA, &statestorepb.DeleteSessionRequest{
				Id: createdA.Session.Id, TenantId: env.tenantB,
			})
			return err
		}},
		{"GetSessionAsOf", func() error {
			_, err := env.client.GetSessionAsOf(ctxA, &statestorepb.GetSessionAsOfRequest{
				Id: createdA.Session.Id, TenantId: env.tenantB, Interval: "1 seconds",
			})
			return err
		}},
		{"SearchSimilarSessions", func() error {
			_, err := env.client.SearchSimilarSessions(ctxA, &statestorepb.SearchSimilarSessionsRequest{
				TenantId: env.tenantB, QueryEmbedding: testEmbedding(), Limit: 5,
			})
			return err
		}},
	}

	for _, tc := range mismatchedCalls {
		before := testutil.ToFloat64(metrics.AuthRejected.WithLabelValues("tenant_mismatch"))
		err := tc.call()
		if status.Code(err) != codes.PermissionDenied {
			t.Errorf("%s with mismatched tenant_id: got %v, want PermissionDenied (err=%v)", tc.name, status.Code(err), err)
		}
		if after := testutil.ToFloat64(metrics.AuthRejected.WithLabelValues("tenant_mismatch")); after <= before {
			t.Errorf("%s: expected tenant_mismatch metric to increment", tc.name)
		}
	}

	// Verify Tenant A's original row is still intact and readable.
	gotA, err := env.client.GetSession(ctxA, &statestorepb.GetSessionRequest{Id: createdA.Session.Id})
	if err != nil {
		t.Fatalf("tenant A read after cross-tenant attempts failed: %v", err)
	}
	if gotA.Session.State.AsMap()["note"] != "secret owned by A" {
		t.Fatalf("tenant A row was modified: %v", gotA.Session.State.AsMap())
	}
}

func TestForgottenMemoryNotServedFromCacheAndCachedReadRunsNoDBQuery(t *testing.T) {
	env := setupTestEnv(t, 30*time.Second)
	ctx := context.Background()
	ctxA := withBearer(ctx, env.keyA)

	created, err := env.client.CreateSession(ctxA, &statestorepb.CreateSessionRequest{
		AgentId: "agent-cache",
		State:   testState(t, "remember then forget me"),
	})
	if err != nil {
		t.Fatalf("CreateSession failed: %v", err)
	}
	env.createdIDs = append(env.createdIDs, struct{ tenant, id string }{env.tenantA, created.Session.Id})

	// Warm both the API key cache and Redis session cache.
	if _, err := env.client.GetSession(ctxA, &statestorepb.GetSessionRequest{Id: created.Session.Id}); err != nil {
		t.Fatalf("warmup GetSession failed: %v", err)
	}

	// Prove a repeated read served from Redis with a cached key executes ZERO DB queries.
	env.appQueries.count.Store(0)
	beforeHits := testutil.ToFloat64(metrics.CacheHits)
	got, err := env.client.GetSession(ctxA, &statestorepb.GetSessionRequest{Id: created.Session.Id})
	if err != nil {
		t.Fatalf("cached GetSession failed: %v", err)
	}
	queries := env.appQueries.count.Load()
	afterHits := testutil.ToFloat64(metrics.CacheHits)
	if queries != 0 {
		t.Fatalf("expected 0 DB queries on Redis hit + cached API key, got %d", queries)
	}
	if afterHits <= beforeHits {
		t.Fatalf("expected Redis cache hit counter to increment (before=%v after=%v)", beforeHits, afterHits)
	}
	fmt.Printf("Verified: repeated GetSession (id=%s) returned %q with %d DB queries (cache hit)\n",
		got.Session.Id, got.Session.State.AsMap()["note"], queries)

	// Delete (forget) the memory; subsequent reads must return NotFound and NOT come from Redis.
	delResp, err := env.client.DeleteSession(ctxA, &statestorepb.DeleteSessionRequest{Id: created.Session.Id})
	if err != nil || !delResp.Sucess {
		t.Fatalf("DeleteSession failed: resp=%v err=%v", delResp, err)
	}
	if _, err := env.client.GetSession(ctxA, &statestorepb.GetSessionRequest{Id: created.Session.Id}); status.Code(err) != codes.NotFound {
		t.Fatalf("forgotten memory: got %v, want NotFound (err=%v)", status.Code(err), err)
	}

	// Bad input must return InvalidArgument, not Unknown.
	if _, err := env.client.GetSession(ctxA, &statestorepb.GetSessionRequest{Id: "not-a-uuid"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("bad UUID: got %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}
	if _, err := env.client.GetSessionAsOf(ctxA, &statestorepb.GetSessionAsOfRequest{
		Id: created.Session.Id, Interval: "5; DROP TABLE agent_sessions;",
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("bad interval: got %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}
}

func TestToGRPCErrorHidesInternalDetails(t *testing.T) {
	err := toGRPCError("TestOp", fmt.Errorf("pq: secret_table constraint failed on column internal_col"))
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.Internal {
		t.Fatalf("got %v, want codes.Internal", err)
	}
	if st.Message() != "internal server error" {
		t.Fatalf("leaked internal details in gRPC error message: %q", st.Message())
	}
}

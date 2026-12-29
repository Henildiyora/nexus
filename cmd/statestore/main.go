package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Henildiyora/nexus/internal/cache"
	"github.com/Henildiyora/nexus/internal/db"
	statestorepb "github.com/Henildiyora/nexus/internal/pb/statestore"
	"github.com/Henildiyora/nexus/internal/server"
	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/auth"
	"github.com/joho/godotenv"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
)

func main() {
	// godotenv.Load() populates OS env vars FROM a .env file — useful for local
	// development. In Docker, env vars are injected directly by docker-compose's
	// `environment:` block, so no .env file exists (and shouldn't — it's in
	// .dockerignore on purpose). A missing .env here is expected, not fatal.
	if err := godotenv.Load(); err != nil {
		log.Println("No .env file found, using environment variables directly (expected in Docker)")
	}

	adminConnString := os.Getenv("DATABASE_URL_ADMIN")
	appConnString := os.Getenv("DATABASE_URL_APP")
	appPassword := os.Getenv("NEXUS_APP_PASSWORD")
	redisAddr := os.Getenv("REDIS_ADDR")

	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}
	rdb, err := cache.NewCache(redisAddr)
	if err != nil {
		log.Fatalf("Redis connection failed: %v\n", err)
	}
	fmt.Println("Connected to Redis cache")

	// NEXUS_APP_PASSWORD is optional so local insecure CockroachDB works
	// (insecure mode rejects role passwords). Set it for secure/TLS clusters.
	if adminConnString == "" || appConnString == "" {
		log.Fatal("missing one of DATABASE_URL_ADMIN, DATABASE_URL_APP")
	}

	ctx := context.Background()

	// --- Admin pool: used ONLY for one-time setup below, then discarded ---
	adminPool, err := db.ConnectDB(ctx, adminConnString)
	if err != nil {
		log.Fatalf("Admin connection failed: %v\n", err)
	}
	if err := adminPool.Ping(ctx); err != nil {
		log.Fatalf("Admin ping failed: %v\n", err)
	}
	fmt.Println("Connected to CockroachDB (admin) successfully!")

	if err := db.InitSchema(ctx, adminPool); err != nil {
		log.Fatalf("Schema init failed: %v\n", err)
	}
	if err := db.InitAPIKeysSchema(ctx, adminPool); err != nil {
		log.Fatalf("API keys schema init failed: %v\n", err)
	}
	fmt.Println("Schema ready.")

	if err := db.SetupRowLevelSecurity(ctx, adminPool); err != nil {
		log.Fatalf("RLS setup failed: %v\n", err)
	}
	fmt.Println("Row-Level Security enabled and enforced.")

	if err := db.SetupAppRole(ctx, adminPool, appPassword); err != nil {
		log.Fatalf("App role setup failed: %v\n", err)
	}
	fmt.Println("Application role (nexus_app) ready.")

	if err := db.SetupVectorSearch(ctx, adminPool); err != nil {
		log.Fatalf("Vector search setup failed: %v\n", err)
	}
	fmt.Println("Vector search enabled (tenant-partitioned).")

	adminPool.Close() // done with admin privileges — close it, don't keep it around

	// --- App pool: this is what the gRPC server actually uses for all traffic ---
	appPool, err := db.ConnectDB(ctx, appConnString)
	if err != nil {
		log.Fatalf("App connection failed: %v\n", err)
	}

	if err := appPool.Ping(ctx); err != nil {
		log.Fatalf("App pool ping failed: %v\n", err)
	}
	fmt.Println("Connected to CockroachDB (app role) successfully!")

	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", promhttp.Handler())
	metricsServer := &http.Server{
		Addr:    ":2112",
		Handler: metricsMux,
	}
	go func() {
		fmt.Println("Metrics endpoint listening on :2112/metrics")
		if err := metricsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("metrics server error: %v", err)
		}
	}()

	keyCacheTTL := server.DefaultAPIKeyCacheTTL
	if rawTTL := os.Getenv("API_KEY_CACHE_TTL"); rawTTL != "" {
		parsed, err := time.ParseDuration(rawTTL)
		if err != nil || parsed <= 0 {
			log.Fatalf("invalid API_KEY_CACHE_TTL %q: expected a positive duration like 30s", rawTTL)
		}
		keyCacheTTL = parsed
	}
	authenticator := server.NewAuthenticator(appPool, keyCacheTTL)
	fmt.Printf("API key auth enabled (in-memory cache TTL: %s).\n", keyCacheTTL)

	// Build the gRPC server using the APP pool, not admin.
	// MetricsInterceptor runs first so requests rejected by auth are counted too.
	grpcServer := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			server.MetricsInterceptor,
			auth.UnaryServerInterceptor(authenticator.AuthFunc),
		),
	)
	// Allow disabling Redis session caching for honest A/B benchmarks.
	// API key caching stays enabled either way.
	sessionCacheEnabled := !strings.EqualFold(os.Getenv("SESSION_CACHE_ENABLED"), "false")
	var sessionCache *cache.Cache
	if sessionCacheEnabled {
		sessionCache = rdb
	}
	fmt.Printf("Session cache enabled: %v\n", sessionCacheEnabled)

	stateStoreServer := server.NewStateStoreServer(appPool, sessionCache)
	statestorepb.RegisterStateStoreServiceServer(grpcServer, stateStoreServer)

	port := ":50051"
	lis, err := net.Listen("tcp", port)
	if err != nil {
		log.Fatalf("Failed to listen on %s: %v", port, err)
	}

	go func() {
		fmt.Printf("gRPC server listening on %s\n", port)
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("Failed to serve: %v", err)
		}
	}()

	// Wait for SIGINT or SIGTERM, then drain in-flight RPCs before closing
	// connections and the metrics server.
	sigCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	<-sigCtx.Done()

	fmt.Println("Shutdown signal received; draining active requests...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	stopped := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
		fmt.Println("gRPC server stopped gracefully.")
	case <-shutdownCtx.Done():
		fmt.Println("gRPC graceful stop timed out; forcing stop.")
		grpcServer.Stop()
	}

	if err := metricsServer.Shutdown(shutdownCtx); err != nil {
		log.Printf("metrics server shutdown error: %v", err)
	}
	appPool.Close()
	if err := rdb.Close(); err != nil {
		log.Printf("redis close error: %v", err)
	}
	fmt.Println("Shutdown complete.")
}

package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Counters only ever go up (total requests, total errors, total cache hits).
// Histograms track distributions (latency) — Prometheus buckets these so
// you can later compute p50/p95/p99 in Grafana, same numbers your loadtest
// computed manually, but continuously, in production, over real traffic.

var (
	RequestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nexus_grpc_requests_total",
			Help: "Total number of gRPC requests, labeled by method and status",
		},
		[]string{"method", "status"}, // e.g. method="GetSession", status="success"|"error"
	)

	RequestDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "nexus_grpc_request_duration_seconds",
			Help:    "gRPC request latency in seconds",
			Buckets: prometheus.DefBuckets, // default buckets: .005, .01, .025 ... 10 seconds
		},
		[]string{"method"},
	)

	CacheHits = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "nexus_cache_hits_total",
			Help: "Total number of Redis cache hits",
		},
	)

	CacheMisses = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "nexus_cache_misses_total",
			Help: "Total number of Redis cache misses",
		},
	)

	RLSDenials = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "nexus_rls_denials_total",
			Help: "Total number of requests that returned no rows likely due to RLS/tenant mismatch",
		},
	)

	AuthRejected = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "nexus_auth_rejected_total",
			Help: "Total number of gRPC requests rejected by API key authentication or tenant checks",
		},
		[]string{"reason"}, // missing_key | invalid_key | revoked_key | tenant_mismatch
	)

	TxRetries = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "nexus_db_tx_retries_total",
			Help: "Total number of CockroachDB transaction retry attempts performed by crdbpgxv5",
		},
	)
)

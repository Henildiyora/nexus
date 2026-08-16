package server

import (
	"context"
	"time"

	"github.com/Henildiyora/nexus/internal/metrics"
	"google.golang.org/grpc"
)

// MetricsInterceptor wraps every gRPC call with timing + success/failure
// tracking. This is a common gRPC pattern — cross-cutting concerns (metrics,
// logging, auth) go in interceptors instead of being copy-pasted into every
// handler method.
func MetricsInterceptor(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
	start := time.Now()

	resp, err := handler(ctx, req) // actually run the real RPC method

	duration := time.Since(start).Seconds()
	status := "success"
	if err != nil {
		status = "error"
	}

	metrics.RequestsTotal.WithLabelValues(info.FullMethod, status).Inc()
	metrics.RequestDuration.WithLabelValues(info.FullMethod).Observe(duration)

	return resp, err
}

package middleware

import (
	"context"
	"log/slog"

	"github.com/nexus-ops/nexus-ops/internal/ratelimit"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// RateLimitRejectFunc is an optional callback invoked each time a
// request is rejected by the rate limiter. Useful for incrementing
// a Prometheus counter.
type RateLimitRejectFunc func(method string)

// UnaryRateLimit returns a gRPC unary interceptor that rejects
// requests when the global token bucket is exhausted.
func UnaryRateLimit(lim *ratelimit.Limiter, logger *slog.Logger, onReject RateLimitRejectFunc) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req interface{},
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (interface{}, error) {
		if !lim.Allow() {
			logger.WarnContext(ctx, "rate limited",
				"method", info.FullMethod,
			)
			if onReject != nil {
				onReject(info.FullMethod)
			}
			return nil, status.Error(codes.ResourceExhausted, "rate limit exceeded")
		}
		return handler(ctx, req)
	}
}

// StreamRateLimit returns a gRPC stream interceptor that rejects
// new streams when the global token bucket is exhausted.
func StreamRateLimit(lim *ratelimit.Limiter, logger *slog.Logger, onReject RateLimitRejectFunc) grpc.StreamServerInterceptor {
	return func(
		srv interface{},
		ss grpc.ServerStream,
		info *grpc.StreamServerInfo,
		handler grpc.StreamHandler,
	) error {
		if !lim.Allow() {
			logger.WarnContext(ss.Context(), "rate limited (stream)",
				"method", info.FullMethod,
			)
			if onReject != nil {
				onReject(info.FullMethod)
			}
			return status.Error(codes.ResourceExhausted, "rate limit exceeded")
		}
		return handler(srv, ss)
	}
}

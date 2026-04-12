package middleware

import (
	"context"
	"log/slog"

	"github.com/nexus-ops/nexus-ops/internal/ratelimit"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// RateLimitRejectFunc 是可选回调。
// 每次请求被限流拒绝时会触发，常用于增加 Prometheus 计数。
type RateLimitRejectFunc func(method string)

// UnaryRateLimit 返回 gRPC Unary 拦截器。
// 当全局令牌桶耗尽时，直接拒绝请求。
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

// StreamRateLimit 返回 gRPC Stream 拦截器。
// 当全局令牌桶耗尽时，拒绝新建流请求。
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

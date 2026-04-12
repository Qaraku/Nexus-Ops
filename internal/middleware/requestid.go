// Package middleware 提供 gRPC 横切能力拦截器，
// 包括请求 ID 传播、结构化日志增强与指标采集。
package middleware

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// requestIDKey 是上下文中 request ID 的键类型。
type requestIDKey struct{}

// RequestID 从上下文提取请求 ID。
func RequestID(ctx context.Context) string {
	if id, ok := ctx.Value(requestIDKey{}).(string); ok {
		return id
	}
	return ""
}

// generateID 生成 16 位十六进制随机字符串。
func generateID() string {
	b := make([]byte, 8)
	// 随机源异常概率极低，测试与运行时场景下可忽略返回错误。
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// extractOrGenerateID 优先从 gRPC metadata 读取 x-request-id，
// 若不存在则生成新的请求 ID。
func extractOrGenerateID(ctx context.Context) (context.Context, string) {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if vals := md.Get("x-request-id"); len(vals) > 0 && vals[0] != "" {
			return context.WithValue(ctx, requestIDKey{}, vals[0]), vals[0]
		}
	}
	id := generateID()
	return context.WithValue(ctx, requestIDKey{}, id), id
}

// UnaryRequestID 是 gRPC Unary 拦截器。
// 它负责注入 request_id 并增强日志上下文。
func UnaryRequestID(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req interface{},
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (interface{}, error) {
		ctx, id := extractOrGenerateID(ctx)

		logger.DebugContext(ctx, "gRPC unary call",
			"request_id", id,
			"method", info.FullMethod,
		)

		// 写回响应头，便于下游链路继续透传 request_id。
		_ = grpc.SetHeader(ctx, metadata.Pairs("x-request-id", id))

		resp, err := handler(ctx, req)

		if err != nil {
			logger.WarnContext(ctx, "gRPC unary error",
				"request_id", id,
				"method", info.FullMethod,
				"error", err,
			)
		}

		return resp, err
	}
}

// StreamRequestID 是 gRPC Stream 拦截器。
// 它向流上下文注入 request_id 并增强日志。
func StreamRequestID(logger *slog.Logger) grpc.StreamServerInterceptor {
	return func(
		srv interface{},
		ss grpc.ServerStream,
		info *grpc.StreamServerInfo,
		handler grpc.StreamHandler,
	) error {
		ctx, id := extractOrGenerateID(ss.Context())

		logger.DebugContext(ctx, "gRPC stream call",
			"request_id", id,
			"method", info.FullMethod,
		)

		wrapped := &wrappedStream{ServerStream: ss, ctx: ctx}
		err := handler(srv, wrapped)

		if err != nil {
			logger.WarnContext(ctx, "gRPC stream error",
				"request_id", id,
				"method", info.FullMethod,
				"error", err,
			)
		}

		return err
	}
}

// wrappedStream 重写 Context，返回注入 request_id 后的上下文。
type wrappedStream struct {
	grpc.ServerStream
	ctx context.Context
}

// Context 返回增强后的上下文。
func (w *wrappedStream) Context() context.Context {
	return w.ctx
}

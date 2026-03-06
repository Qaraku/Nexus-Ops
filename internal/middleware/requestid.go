// Package middleware provides gRPC interceptors for cross-cutting
// concerns: request-ID propagation, structured logging enrichment,
// and metrics instrumentation.
package middleware

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// requestIDKey is the context key for the request ID.
type requestIDKey struct{}

// RequestID extracts the request ID from the context, if present.
func RequestID(ctx context.Context) string {
	if id, ok := ctx.Value(requestIDKey{}).(string); ok {
		return id
	}
	return ""
}

// generateID produces a 16-character random hex string.
func generateID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// extractOrGenerateID pulls a request_id from gRPC metadata, or
// generates a new one if none is present.
func extractOrGenerateID(ctx context.Context) (context.Context, string) {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if vals := md.Get("x-request-id"); len(vals) > 0 && vals[0] != "" {
			return context.WithValue(ctx, requestIDKey{}, vals[0]), vals[0]
		}
	}
	id := generateID()
	return context.WithValue(ctx, requestIDKey{}, id), id
}

// UnaryRequestID is a gRPC unary server interceptor that injects a
// request_id into the context and enriches structured log output.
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

		// Set outgoing metadata so downstream services can propagate.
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

// StreamRequestID is a gRPC stream server interceptor that injects a
// request_id into the stream's context and enriches logs.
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

// wrappedStream overrides Context() to return the enriched context.
type wrappedStream struct {
	grpc.ServerStream
	ctx context.Context
}

// Context returns the request-ID enriched context.
func (w *wrappedStream) Context() context.Context {
	return w.ctx
}

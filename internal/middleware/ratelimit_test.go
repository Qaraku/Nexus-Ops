package middleware

import (
	"context"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"

	"github.com/nexus-ops/nexus-ops/internal/ratelimit"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// rlFakeStream satisfies grpc.ServerStream for testing stream rate-limit interceptors.
type rlFakeStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (f *rlFakeStream) Context() context.Context { return f.ctx }

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestUnaryRateLimit_AllowedRequest(t *testing.T) {
	lim := ratelimit.New(100, 10) // plenty of capacity
	interceptor := UnaryRateLimit(lim, discardLogger(), nil)

	called := false
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		called = true
		return "ok", nil
	}

	resp, err := interceptor(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: "/test"}, handler)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if !called {
		t.Fatal("handler should have been called")
	}
	if resp != "ok" {
		t.Fatalf("expected 'ok', got %v", resp)
	}
}

func TestUnaryRateLimit_RejectedRequest(t *testing.T) {
	lim := ratelimit.New(0, 0) // zero capacity — always reject
	interceptor := UnaryRateLimit(lim, discardLogger(), nil)

	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		t.Fatal("handler should not be called")
		return nil, nil
	}

	_, err := interceptor(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: "/test"}, handler)
	if err == nil {
		t.Fatal("expected error")
	}
	if c := status.Code(err); c != codes.ResourceExhausted {
		t.Fatalf("expected ResourceExhausted, got %s", c)
	}
}

func TestUnaryRateLimit_OnRejectCallback(t *testing.T) {
	lim := ratelimit.New(0, 0)

	var rejectCount atomic.Int64
	onReject := func(method string) {
		rejectCount.Add(1)
		if method != "/test.Method" {
			t.Errorf("expected method /test.Method, got %s", method)
		}
	}

	interceptor := UnaryRateLimit(lim, discardLogger(), onReject)

	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return nil, nil
	}

	_, _ = interceptor(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: "/test.Method"}, handler)

	if rejectCount.Load() != 1 {
		t.Fatalf("expected 1 reject callback, got %d", rejectCount.Load())
	}
}

func TestStreamRateLimit_AllowedStream(t *testing.T) {
	lim := ratelimit.New(100, 10)
	interceptor := StreamRateLimit(lim, discardLogger(), nil)

	called := false
	handler := func(srv interface{}, stream grpc.ServerStream) error {
		called = true
		return nil
	}

	ss := &rlFakeStream{ctx: context.Background()}
	err := interceptor(nil, ss, &grpc.StreamServerInfo{FullMethod: "/test"}, handler)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if !called {
		t.Fatal("handler should have been called")
	}
}

func TestStreamRateLimit_RejectedStream(t *testing.T) {
	lim := ratelimit.New(0, 0)
	interceptor := StreamRateLimit(lim, discardLogger(), nil)

	handler := func(srv interface{}, stream grpc.ServerStream) error {
		t.Fatal("handler should not be called")
		return nil
	}

	ss := &rlFakeStream{ctx: context.Background()}
	err := interceptor(nil, ss, &grpc.StreamServerInfo{FullMethod: "/test"}, handler)
	if err == nil {
		t.Fatal("expected error")
	}
	if c := status.Code(err); c != codes.ResourceExhausted {
		t.Fatalf("expected ResourceExhausted, got %s", c)
	}
}

func TestUnaryRateLimit_BurstExhaustion(t *testing.T) {
	// Allow a burst of 3 then reject.
	lim := ratelimit.New(0, 3)
	interceptor := UnaryRateLimit(lim, discardLogger(), nil)

	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return "ok", nil
	}

	info := &grpc.UnaryServerInfo{FullMethod: "/test"}

	for i := 0; i < 3; i++ {
		_, err := interceptor(context.Background(), nil, info, handler)
		if err != nil {
			t.Fatalf("request %d should be allowed: %v", i, err)
		}
	}

	// 4th should be rejected.
	_, err := interceptor(context.Background(), nil, info, handler)
	if err == nil {
		t.Fatal("4th request should be rejected")
	}
	if c := status.Code(err); c != codes.ResourceExhausted {
		t.Fatalf("expected ResourceExhausted, got %s", c)
	}
}

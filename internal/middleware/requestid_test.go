package middleware

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

func TestGenerateID(t *testing.T) {
	id := generateID()
	if len(id) != 16 {
		t.Fatalf("expected 16-char hex string, got %q (len=%d)", id, len(id))
	}

	// Ensure uniqueness across multiple calls.
	seen := make(map[string]bool)
	for i := 0; i < 100; i++ {
		id := generateID()
		if seen[id] {
			t.Fatalf("duplicate ID generated: %s", id)
		}
		seen[id] = true
	}
}

func TestExtractOrGenerateID_FromMetadata(t *testing.T) {
	md := metadata.Pairs("x-request-id", "test-req-123")
	ctx := metadata.NewIncomingContext(context.Background(), md)
	ctx, id := extractOrGenerateID(ctx)
	if id != "test-req-123" {
		t.Fatalf("expected test-req-123, got %q", id)
	}
	if RequestID(ctx) != "test-req-123" {
		t.Fatalf("RequestID(ctx) = %q", RequestID(ctx))
	}
}

func TestExtractOrGenerateID_NoMetadata(t *testing.T) {
	ctx, id := extractOrGenerateID(context.Background())
	if id == "" {
		t.Fatal("expected generated ID, got empty")
	}
	if len(id) != 16 {
		t.Fatalf("expected 16-char hex, got %q", id)
	}
	if RequestID(ctx) != id {
		t.Fatalf("RequestID(ctx) = %q, want %q", RequestID(ctx), id)
	}
}

func TestRequestID_EmptyContext(t *testing.T) {
	if id := RequestID(context.Background()); id != "" {
		t.Fatalf("expected empty string from plain context, got %q", id)
	}
}

// mockUnaryHandler simulates a gRPC unary handler.
func mockUnaryHandler(ctx context.Context, req interface{}) (interface{}, error) {
	return RequestID(ctx), nil
}

func TestUnaryRequestID_GeneratesID(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	interceptor := UnaryRequestID(logger)

	// Create context with grpc metadata for SetHeader to work.
	ctx := metadata.NewIncomingContext(context.Background(), metadata.MD{})
	ctx = grpc.NewContextWithServerTransportStream(ctx, &fakeTransportStream{})
	info := &grpc.UnaryServerInfo{FullMethod: "/test.Service/Method"}

	resp, err := interceptor(ctx, "request", info, mockUnaryHandler)
	if err != nil {
		t.Fatalf("interceptor error: %v", err)
	}
	id, ok := resp.(string)
	if !ok || len(id) != 16 {
		t.Fatalf("expected 16-char request ID from handler, got %q", resp)
	}
}

func TestUnaryRequestID_PropagatesExistingID(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	interceptor := UnaryRequestID(logger)

	md := metadata.Pairs("x-request-id", "existing-id-42")
	ctx := metadata.NewIncomingContext(context.Background(), md)
	ctx = grpc.NewContextWithServerTransportStream(ctx, &fakeTransportStream{})
	info := &grpc.UnaryServerInfo{FullMethod: "/test.Service/Method"}

	resp, err := interceptor(ctx, "request", info, mockUnaryHandler)
	if err != nil {
		t.Fatalf("interceptor error: %v", err)
	}
	if resp != "existing-id-42" {
		t.Fatalf("expected existing-id-42, got %q", resp)
	}
}

func TestStreamRequestID(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	interceptor := StreamRequestID(logger)

	md := metadata.Pairs("x-request-id", "stream-req-99")
	ctx := metadata.NewIncomingContext(context.Background(), md)
	ss := &fakeServerStream{ctx: ctx}
	info := &grpc.StreamServerInfo{FullMethod: "/test.Service/StreamMethod"}

	var capturedID string
	handler := func(srv interface{}, stream grpc.ServerStream) error {
		capturedID = RequestID(stream.Context())
		return nil
	}

	if err := interceptor(nil, ss, info, handler); err != nil {
		t.Fatalf("interceptor error: %v", err)
	}
	if capturedID != "stream-req-99" {
		t.Fatalf("expected stream-req-99, got %q", capturedID)
	}
}

func TestWrappedStreamContext(t *testing.T) {
	ctx := context.WithValue(context.Background(), requestIDKey{}, "wrap-id")
	ss := &fakeServerStream{ctx: context.Background()}
	wrapped := &wrappedStream{ServerStream: ss, ctx: ctx}
	if RequestID(wrapped.Context()) != "wrap-id" {
		t.Fatalf("wrapped stream context mismatch")
	}
}

// --- Fakes for testing ---

type fakeTransportStream struct{}

func (f *fakeTransportStream) Method() string               { return "/fake/Method" }
func (f *fakeTransportStream) SetHeader(metadata.MD) error  { return nil }
func (f *fakeTransportStream) SendHeader(metadata.MD) error { return nil }
func (f *fakeTransportStream) SetTrailer(metadata.MD) error { return nil }

type fakeServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (f *fakeServerStream) Context() context.Context     { return f.ctx }
func (f *fakeServerStream) SetHeader(metadata.MD) error  { return nil }
func (f *fakeServerStream) SendHeader(metadata.MD) error { return nil }
func (f *fakeServerStream) SetTrailer(metadata.MD)       {}

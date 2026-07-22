# ============================================================
# Multi-stage Dockerfile for Nexus-Ops server
# Stage 1: Build the Go binary with all dependencies
# Stage 2: Runtime image with the optional Docker CLI
# ============================================================

# --- Stage 1: Builder ---
FROM golang:1.25-alpine AS builder

# Install git + ca-certs (needed for module downloads and HTTPS)
RUN apk add --no-cache ca-certificates tzdata

WORKDIR /src

# Copy entire source tree (vendor included)
COPY . .

# Build a statically-linked binary using vendored dependencies
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -mod=vendor -ldflags="-s -w" -o /bin/nexus-server ./cmd/server

# --- Stage 2: Runtime ---
# The daemon is not embedded here. A deployment must explicitly mount or
# otherwise authorize access to a Docker daemon before enabling DockerExecutor.
FROM docker:27-cli

# Import CA certificates and timezone data from builder
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=builder /usr/share/zoneinfo /usr/share/zoneinfo

# Copy the compiled binary
COPY --from=builder /bin/nexus-server /nexus-server

# Copy default configuration
COPY configs/config.yaml /etc/nexus-ops/config.yaml

# Expose gRPC, WebSocket, and health/metrics ports
EXPOSE 50051 8080 8086

ENTRYPOINT ["/nexus-server"]
CMD ["--config", "/etc/nexus-ops/config.yaml"]

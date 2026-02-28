#!/usr/bin/env bash
# build.sh — Cross-compile Nexus-Ops binaries for common platforms.
set -euo pipefail

VERSION="${VERSION:-dev}"
COMMIT=$(git rev-parse --short HEAD 2>/dev/null || echo "unknown")
LDFLAGS="-s -w -X main.version=${VERSION} -X main.commit=${COMMIT}"

echo "==> Building nexus-ops (version=${VERSION}, commit=${COMMIT})"

mkdir -p bin/

echo "  -> bin/nexus-server"
go build -ldflags "${LDFLAGS}" -o bin/nexus-server ./cmd/server

echo "  -> bin/nexus-cli"
go build -ldflags "${LDFLAGS}" -o bin/nexus-cli ./cmd/cli

echo "==> Done"

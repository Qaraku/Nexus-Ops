.PHONY: build run test test-integration bench lint lint-install clean proto \
	docker-build docker-up docker-down docker-logs

# Binary output directory
BIN_DIR := bin
SERVER_BIN := $(BIN_DIR)/nexus-server
CLI_BIN := $(BIN_DIR)/nexus-cli

# Go build flags
LDFLAGS := -s -w
GO := go

# Docker image tag
IMAGE_NAME := nexus-ops
IMAGE_TAG  := latest

## build: Compile server and CLI binaries
build:
	@mkdir -p $(BIN_DIR)
	$(GO) build -ldflags "$(LDFLAGS)" -o $(SERVER_BIN) ./cmd/server
	$(GO) build -ldflags "$(LDFLAGS)" -o $(CLI_BIN) ./cmd/cli

## run: Build and run the server
run: build
	$(SERVER_BIN)

## test: Run all tests with race detector
test:
	$(GO) test -race -cover ./...

## test-integration: Run integration tests only
test-integration:
	$(GO) test -race -count=1 -v ./test/integration/...

## bench: Run all benchmarks (3 iterations, report allocs)
bench:
	$(GO) test -bench=. -benchmem -count=3 -run=^$$ ./internal/engine/ ./internal/observability/ ./internal/orchestrator/

## test-cover: Generate HTML coverage report
test-cover:
	$(GO) test -race -coverprofile=coverage.out ./...
	$(GO) tool cover -html=coverage.out -o coverage.html
	@echo "Coverage report: coverage.html"

## lint: Run golangci-lint
lint:
	@if command -v golangci-lint >/dev/null 2>&1; then \
		golangci-lint run ./...; \
	else \
		echo "golangci-lint not found"; \
		echo "Install it with: make lint-install"; \
		exit 127; \
	fi

## lint-install: Install golangci-lint to GOPATH/bin
lint-install:
	$(GO) install github.com/golangci/golangci-lint/cmd/golangci-lint@v1.61.0

## vet: Run go vet on all packages
vet:
	$(GO) vet ./...

## proto: Generate Go code from protobuf definitions
proto:
	protoc \
		--go_out=. --go_opt=module=github.com/nexus-ops/nexus-ops \
		--go-grpc_out=. --go-grpc_opt=module=github.com/nexus-ops/nexus-ops \
		api/proto/*.proto

## docker-build: Build the Docker image
docker-build:
	docker build -t $(IMAGE_NAME):$(IMAGE_TAG) .

## docker-up: Start the full stack (server + Qdrant) via compose
docker-up:
	# Prometheus/Grafana images may run as non-root; ensure mounted configs are world-readable.
	chmod 644 deployments/prometheus.yml \
		deployments/grafana/provisioning/datasources/prometheus.yml \
		deployments/grafana/provisioning/dashboards/dashboards.yml \
		deployments/grafana/dashboards/nexus-ops.json
	docker compose up --build -d

## docker-down: Stop and remove compose stack
docker-down:
	docker compose down -v

## docker-logs: Tail compose logs
docker-logs:
	docker compose logs -f

## clean: Remove build artifacts
clean:
	rm -rf $(BIN_DIR) tmp/ coverage.out coverage.html

## help: Print this help message
help:
	@echo "Usage: make [target]"
	@echo ""
	@sed -n 's/^## //p' $(MAKEFILE_LIST) | column -t -s ':'

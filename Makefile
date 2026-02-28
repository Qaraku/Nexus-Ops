.PHONY: build run test lint clean proto

# Binary output directory
BIN_DIR := bin
SERVER_BIN := $(BIN_DIR)/nexus-server
CLI_BIN := $(BIN_DIR)/nexus-cli

# Go build flags
LDFLAGS := -s -w
GO := go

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

## lint: Run golangci-lint
lint:
	golangci-lint run ./...

## proto: Generate Go code from protobuf definitions
proto:
	protoc --go_out=. --go-grpc_out=. api/proto/*.proto

## clean: Remove build artifacts
clean:
	rm -rf $(BIN_DIR) tmp/

## help: Print this help message
help:
	@echo "Usage: make [target]"
	@echo ""
	@sed -n 's/^## //p' $(MAKEFILE_LIST) | column -t -s ':'

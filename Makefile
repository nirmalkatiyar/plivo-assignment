# Plivo Pub/Sub Makefile

.PHONY: help build test test-verbose test-race test-cover test-bench run clean docker-build docker-run deps lint

# Default target
help:
	@echo "Available targets:"
	@echo "  build        - Build the application"
	@echo "  test         - Run all tests"
	@echo "  test-verbose - Run tests with verbose output"
	@echo "  test-race    - Run tests with race detection"
	@echo "  test-cover   - Run tests with coverage report"
	@echo "  test-bench   - Run benchmark tests"
	@echo "  test-unit    - Run unit tests only"
	@echo "  test-integration - Run integration tests only"
	@echo "  run          - Run the application"
	@echo "  clean        - Clean build artifacts"
	@echo "  docker-build - Build Docker image"
	@echo "  docker-run   - Run Docker container"
	@echo "  deps         - Download dependencies"
	@echo "  lint         - Run linter"

# Build the application
build:
	go build -o plivo-pubsub .

# Download dependencies
deps:
	go mod download
	go mod tidy

# Run all tests
test:
	go test -v ./...

# Run tests with verbose output
test-verbose:
	go test -v -count=1 ./...

# Run tests with race detection
test-race:
	go test -race -v ./...

# Run tests with coverage
test-cover:
	go test -v -coverprofile=coverage.out ./...
	go tool cover -html=coverage.out -o coverage.html
	@echo "Coverage report generated: coverage.html"

# Run benchmark tests
test-bench:
	go test -bench=. -benchmem -v ./...

# Run unit tests only (hub, rest, websocket)
test-unit:
	go test -v -run "TestHub|TestREST|TestWebSocket" ./...

# Run integration tests only
test-integration:
	go test -v -run "TestIntegration|TestFullSystem|TestMultiple" ./...

# Run edge case tests
test-edge:
	go test -v -run "TestBackpressure|TestEdgeCase|TestGraceful|TestStress" ./...

# Run concurrency tests
test-concurrency:
	go test -race -v -run "TestConcurrency" ./...

# Run specific test
test-specific:
	@if [ -z "$(TEST)" ]; then echo "Usage: make test-specific TEST=TestName"; exit 1; fi
	go test -v -run "$(TEST)" ./...

# Run the application
run:
	go run .

# Run with custom parameters
run-custom:
	go run . -addr :9090 -read-timeout 15s -write-timeout 15s

# Clean build artifacts
clean:
	rm -f plivo-pubsub
	rm -f coverage.out coverage.html
	go clean

# Build Docker image
docker-build:
	docker build -t plivo-pubsub .

# Run Docker container
docker-run:
	docker run -p 8080:8080 plivo-pubsub

# Run with Docker Compose
docker-compose-up:
	docker-compose up --build

docker-compose-down:
	docker-compose down

# Format code
fmt:
	go fmt ./...

# Run linter (requires golangci-lint)
lint:
	@which golangci-lint > /dev/null || (echo "golangci-lint not installed. Install with: go install github.com/golangci/golangci-lint/cmd/golangci-lint@latest" && exit 1)
	golangci-lint run

# Security audit
audit:
	@which gosec > /dev/null || (echo "gosec not installed. Install with: go install github.com/securecodewarrior/gosec/v2/cmd/gosec@latest" && exit 1)
	gosec ./...

# All quality checks
quality: fmt lint audit test-race

# Development setup
dev-setup:
	go mod download
	@echo "Installing development tools..."
	go install github.com/golangci/golangci-lint/cmd/golangci-lint@latest
	go install github.com/securecodewarrior/gosec/v2/cmd/gosec@latest
	@echo "Development environment ready!"

# CI pipeline
ci: deps fmt lint audit test-race test-cover

# Quick development test
quick-test:
	go test -short ./...

# Load test (stress test)
load-test:
	go test -v -run "TestStress" ./...

# Memory leak test
mem-test:
	go test -v -run "TestMemoryLeaks" ./...

# Performance profiling
profile-cpu:
	go test -cpuprofile=cpu.prof -memprofile=mem.prof -bench=. ./...
	@echo "CPU profile: cpu.prof, Memory profile: mem.prof"
	@echo "View with: go tool pprof cpu.prof"

# Check Go version
check-go:
	@go version | grep -q "go1\.[2-9][0-9]" || (echo "Go 1.20+ required" && exit 1)
	@echo "Go version OK"

# Full test suite (comprehensive)
test-all: test-unit test-integration test-edge test-concurrency test-bench

# Pre-commit checks
pre-commit: fmt lint test-race
	@echo "✅ Pre-commit checks passed!"

# Release build
release:
	@echo "Building release binaries..."
	GOOS=linux GOARCH=amd64 go build -o dist/plivo-pubsub-linux-amd64 .
	GOOS=darwin GOARCH=amd64 go build -o dist/plivo-pubsub-darwin-amd64 .
	GOOS=windows GOARCH=amd64 go build -o dist/plivo-pubsub-windows-amd64.exe .
	@echo "Release binaries built in dist/"

# Show test coverage stats
coverage-stats:
	@if [ ! -f coverage.out ]; then echo "Run 'make test-cover' first"; exit 1; fi
	go tool cover -func=coverage.out | tail -1

# Watch mode for development (requires entr: brew install entr)
watch:
	@which entr > /dev/null || (echo "entr not installed. Install with: brew install entr (macOS) or apt-get install entr (Linux)" && exit 1)
	find . -name "*.go" | entr -r make test

# Show project statistics
stats:
	@echo "=== Project Statistics ==="
	@echo "Lines of code:"
	@find . -name "*.go" -not -path "./vendor/*" | xargs wc -l | tail -1
	@echo ""
	@echo "Number of files:"
	@find . -name "*.go" -not -path "./vendor/*" | wc -l
	@echo ""
	@echo "Test coverage:"
	@make coverage-stats 2>/dev/null || echo "Run 'make test-cover' to see coverage"

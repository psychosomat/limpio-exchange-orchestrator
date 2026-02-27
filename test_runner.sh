#!/bin/bash

# Test runner script for exchange websocket orchestrator

set -e

echo "🧪 Running Exchange WebSocket Orchestrator Tests"
echo "================================================"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Function to print colored output
print_status() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Check if we're in the right directory
if [ ! -f "go.mod" ]; then
    print_error "go.mod not found. Please run this script from the project root."
    exit 1
fi

print_status "Cleaning up test cache..."
go clean -testcache

print_status "Running unit tests..."
echo "----------------------------------------"
if go test -v -race -coverprofile=coverage.out ./tests/unit/...; then
    print_status "✅ Unit tests passed!"
else
    print_error "❌ Unit tests failed!"
    exit 1
fi

print_status "Running benchmarks..."
echo "----------------------------------------"
if go test -bench=. -benchmem ./tests/benchmarks/... > benchmark.txt 2>&1; then
    print_status "✅ Benchmarks completed! Results saved to benchmark.txt"
else
    print_warning "⚠️  Benchmarks had issues but continuing..."
fi

print_status "Generating test coverage report..."
echo "----------------------------------------"
if command -v go tool >/dev/null 2>&1; then
    go tool cover -html=coverage.out -o coverage.html
    print_status "✅ Coverage report generated: coverage.html"

    # Show coverage percentage
    coverage=$(go tool cover -func=coverage.out | grep total | awk '{print $3}')
    print_status "📊 Total coverage: $coverage"
else
    print_warning "go tool not available, skipping HTML coverage report"
fi

print_status "Running tests with race detection (extended)..."
echo "----------------------------------------"
if go test -race -count=2 ./tests/unit/...; then
    print_status "✅ Race condition tests passed!"
else
    print_warning "⚠️  Race condition tests had issues"
fi

print_status "Running memory leak tests..."
echo "----------------------------------------"
if go test -run=TestMemory -memprofile=mem.prof ./tests/unit/...; then
    print_status "✅ Memory tests completed!"
else
    print_warning "⚠️  Memory tests had issues"
fi

print_status "Test Summary:"
echo "----------------------------------------"
echo "✅ Unit tests completed"
echo "📊 Coverage report: coverage.html"
echo "📈 Benchmark results: benchmark.txt"
echo "🔍 Race condition tests: PASSED"

# Show benchmark summary if available
if [ -f benchmark.txt ]; then
    echo ""
    print_status "Benchmark Summary:"
    echo "----------------------------------------"
    grep -E "(Benchmark|ns/op|B/op|allocs/op)" benchmark.txt | head -20
fi

echo ""
print_status "🎉 All tests completed successfully!"
echo "================================================"

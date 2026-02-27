# Testing Guide

This document provides comprehensive information about the testing setup for the Exchange WebSocket Orchestrator project.

## Test Structure

The project includes extensive unit tests and benchmarks organized by category:

### 📁 Test Files

- `tests/mocks/mocks.go` - Mock implementations for testing
- `tests/unit/websocket/` - Unit tests for WebSocket manager and bus
- `tests/unit/api/` - Unit tests for API handlers
- `tests/unit/exchanges/` - Unit tests for exchange providers
- `tests/benchmarks/websocket/` - Benchmarks for WebSocket components
- `tests/benchmarks/api/` - Benchmarks for API handlers

## 🧪 Running Tests

### Quick Start

```bash
# Run all tests with coverage
./test_runner.sh

# Or run manually
go test -v -race -cover ./...
```

### Individual Test Suites

```bash
# WebSocket tests
go test -v ./tests/unit/websocket/...

# API handler tests
go test -v ./tests/unit/api/...

# Exchange provider tests
go test -v ./tests/unit/exchanges/...
```

### Running Benchmarks

```bash
# All benchmarks
go test -bench=. -benchmem ./tests/benchmarks/...

# Specific benchmarks
go test -bench=BenchmarkWSManager ./tests/benchmarks/websocket/...
go test -bench=BenchmarkChanBus ./tests/benchmarks/websocket/...
go test -bench=BenchmarkWSHandler ./tests/benchmarks/api/...
```

## 📊 Coverage Reports

Generate detailed coverage reports:

```bash
# Generate HTML coverage report
go test -coverprofile=coverage.out ./...
go tool cover -html=coverage.out -o coverage.html

# Show coverage percentage
go tool cover -func=coverage.out | grep total
```

## 🔍 Test Types

### Unit Tests

- **WebSocket Manager**: Connection management, subscription handling, cleanup loops
- **Event Bus**: Message sending, channel operations, concurrent access
- **API Handlers**: WebSocket upgrade, connection limits, request validation
- **Exchange Providers**: Provider registration, symbol subscription, error handling

### Benchmarks

- **Performance**: Subscription throughput, connection handling, message processing
- **Memory**: Allocation patterns, memory usage under load
- **Concurrency**: Performance with multiple goroutines, race condition safety

### Mock Implementations

The project includes comprehensive mocks:

- `MockLogger` - Captures log messages for verification
- `MockCache` - In-memory cache implementation
- `MockWebSocketProvider` - Simulated exchange connections
- `MockEventBus` - Event capture for testing

## 🎯 Test Scenarios

### WebSocket Manager Tests

- ✅ Provider registration and management
- ✅ Symbol subscription with multiple providers
- ✅ Concurrent subscription handling
- ✅ Subscription cleanup and expiration
- ✅ Connection lifecycle management
- ✅ Error handling and recovery

### Event Bus Tests

- ✅ Message sending and receiving
- ✅ Channel capacity management
- ✅ Concurrent message handling
- ✅ Context cancellation behavior
- ✅ Memory efficiency

### API Handler Tests

- ✅ WebSocket connection upgrade
- ✅ Request validation and error handling
- ✅ Connection limits and counting
- ✅ Symbol parsing and normalization
- ✅ Concurrent connection handling

### Exchange Provider Tests

- ✅ Provider identification
- ✅ Symbol subscription/unsubscription
- ✅ Connection management
- ✅ Error handling scenarios

## 🚀 Performance Benchmarks

### Key Metrics Tracked

- **Throughput**: Operations per second
- **Latency**: Operation completion time
- **Memory**: Allocation patterns and usage
- **Concurrency**: Performance under parallel load

### Benchmark Categories

1. **Subscription Performance**
   - Single provider subscription
   - Multiple provider subscription
   - Concurrent subscription operations

2. **Event Bus Performance**
   - Message sending throughput
   - Channel capacity handling
   - Concurrent message processing

3. **API Handler Performance**
   - Connection establishment
   - Request processing
   - Symbol parsing

## 🔧 Test Configuration

### Test Flags

```bash
# Enable race detection
go test -race ./...

# Run with verbose output
go test -v ./...

# Run specific tests
go test -run TestFunctionName ./...

# Run benchmarks
go test -bench=. ./...

# Generate coverage
go test -cover ./...
```

### Environment Variables

```bash
# Set test timeout
export TEST_TIMEOUT=30s

# Enable detailed logging
export TEST_LOG_LEVEL=debug

# Set test database
export TEST_DB_URL=memory
```

## 🐛 Debugging Tests

### Common Issues

1. **Race Conditions**: Use `-race` flag to detect
2. **Timeouts**: Increase timeout with `-timeout` flag
3. **Memory Leaks**: Use `-memprofile` flag
4. **Flaky Tests**: Run multiple times with `-count` flag

### Debug Commands

```bash
# Run with race detection
go test -race -v ./...

# Generate memory profile
go test -memprofile=mem.prof ./...

# Generate CPU profile
go test -cpuprofile=cpu.prof ./...

# Run tests with verbose logging
go test -v -tags=debug ./...
```

## 📈 Continuous Integration

The test suite is designed for CI/CD pipelines:

```yaml
# Example GitHub Actions workflow
- name: Run Tests
  run: |
    go test -v -race -coverprofile=coverage.out ./...
    go tool cover -html=coverage.out -o coverage.html

- name: Run Benchmarks
  run: |
    go test -bench=. -benchmem ./... > benchmark.txt
```

## 🤝 Contributing

When adding new features:

1. **Write tests first** (TDD approach)
2. **Include benchmarks** for performance-critical code
3. **Add mocks** for external dependencies
4. **Update documentation** for new test scenarios
5. **Run full test suite** before submitting

### Test Naming Conventions

- Unit tests: `Test[Component][Functionality]`
- Benchmark tests: `Benchmark[Component][Operation]`
- Example: `TestWSManager_SubscribeToPair`, `BenchmarkChanBus_Send`

## 📚 Additional Resources

- [Go Testing Documentation](https://golang.org/pkg/testing/)
- [Testify Assertion Library](https://github.com/stretchr/testify)
- [Go Benchmark Best Practices](https://golang.org/pkg/testing/#hdr-Benchmarks)

---

For questions or issues with testing, please refer to the project issues or create a new test-related issue.

# Limpio Exchange WebSocket Orchestrator

A high-performance Go library for orchestrating WebSocket connections across multiple cryptocurrency exchanges. This project provides a unified interface for real-time ticker data from 50 major exchanges with built-in connection management, automatic reconnections, and subscription sharding.

## Supported Exchanges

- Binance
- OKX
- Bybit
- Kraken
- Gate.io
- Bitget
- KuCoin
- MEXC
- Crypto.com
- Hyperliquid
- Coinbase

## Features

- **Multi-Exchange Support**: Unified interface for 50 major exchanges.
- **Connection Management**: Staggered connection starts to avoid rate limiting.
- **Automatic Reconnection**: Built-in logic for handling disconnections and daily refreshes.
- **Subscription Management**: Efficient handling of symbol subscriptions with temporary subscription support.
- **Event Bus**: Non-blocking event distribution system for ticker data.
- **API Integration**: Ready-to-use Gin-compatible WebSocket handlers.
- **Clean Architecture**: Decoupled from specific logging or caching implementations via interfaces.

## Installation

```bash
go get github.com/psychosomat/limpio-exchange-orchestrator
```

## Quick Start

### 1. Implement Interfaces

First, provide implementations for the `Logger` and `Cache` interfaces:

```go
import (
    "context"
    "fmt"
    "github.com/psychosomat/limpio-exchange-orchestrator/pkg/websocket"
    "github.com/psychosomat/limpio-exchange-orchestrator/pkg/exchanges"
)

type MyLogger struct{}
func (l *MyLogger) Info(f string, a ...interface{})  { fmt.Printf("[INFO] "+f+"\n", a...) }
func (l *MyLogger) Error(f string, a ...interface{}) { fmt.Printf("[ERROR] "+f+"\n", a...) }
func (l *MyLogger) Debug(f string, a ...interface{}) { fmt.Printf("[DEBUG] "+f+"\n", a...) }
func (l *MyLogger) Warn(f string, a ...interface{})  { fmt.Printf("[WARN] "+f+"\n", a...) }

type MyCache struct{}
func (c *MyCache) Set(ctx context.Context, k string, v interface{}, e interface{}) error { return nil }
func (c *MyCache) Get(ctx context.Context, k string) (string, error) { return "", nil }
```

### 2. Initialize and Start

```go
func main() {
    ctx := context.Background()
    logger := &MyLogger{}
    cache := &MyCache{}

    // Create event bus
    ch, bus := websocket.NewTickerEventChan(1000)

    // Create manager
    manager := websocket.NewWSManager(cache, logger)

    // Register exchange providers
    manager.RegisterProvider(exchanges.NewBinanceWS(cache, logger, bus))
    manager.RegisterProvider(exchanges.NewOKXWS(cache, logger, bus))

    // Start all connections
    manager.Start(ctx)

    // Subscribe to symbols
    manager.SubscribeToPair("BTC")
    manager.SubscribeToPair("ETH")

    // Consume events
    for event := range ch {
        fmt.Printf("Received %s price from %s: %f\n", event.Symbol, event.Source, event.Price)
    }
}
```

## Testing

The project uses a professional testing structure with separated unit tests and benchmarks.

```bash
# Run all unit tests
go test -v ./tests/unit/...

# Run all benchmarks
go test -bench=. -benchmem ./tests/benchmarks/...

# Use the provided test runner for comprehensive reports
./test_runner.sh
```

For more details, see the [Testing Guide](docs/tests.md).

## Documentation

- [Architecture Overview](docs/architecture.md)
- [Tests](docs/tests.md)
- [Exchange Specifics](docs/exchanges.md)

## License

MIT License. See [LICENSE](LICENSE) for details.

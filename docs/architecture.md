# Architecture Overview

The Exchange WebSocket Orchestrator is designed for high-performance, real-time data ingestion from multiple cryptocurrency exchanges.

## Core Components

### WebSocket Manager
The `WSManager` is the orchestrator that manages WebSocket connections to multiple cryptocurrency exchanges. It handles:
- Provider registration and lifecycle management
- Staggered connection starts to prevent overwhelming exchanges
- Subscription management with temporary subscription pruning (optimized with priority queue for O(log n) operations)
- Automatic daily reconnections to maintain connection health
- Configurable behavior via `ManagerConfig` struct

### Base Provider
The `BaseProvider` is a reusable implementation that contains common WebSocket functionality:
- Connection lifecycle management
- Subscription and unsubscription logic
- Read loop for processing incoming messages
- Ping loop for connection keep-alive (when needed)
- Reconnection with exponential backoff and jitter
- Custom error types (ConnectionError, SubscriptionError, ParseError, ReconnectError)

Exchange-specific providers embed `BaseProvider` and only implement:
- `ExchangeConfig` interface for exchange-specific behavior
- Override methods when necessary (e.g., custom readLoop for array-based messages)

### Exchange Providers
Each cryptocurrency exchange (Binance, OKX, Bybit, Kraken, Gate.io, Bitget, KuCoin, MEXC, Crypto.com, Hyperliquid, Coinbase, Huobi, Bitfinex, Bitstamp, Bithumb, bitFlyer, Upbit, Gemini, Poloniex, Blockchain.com, HitBTC, BitMart, CoinEx, XT.com, LBank, BingX, Phemex, Bitrue, Coinone, BTSE, DigiFinex, Pionex, AscendEX, WhiteBIT, ZB.com, FMFW.io, Bequant, OKCoin, ProBit, Independent Reserve, Bit.com, CoinDCX, WazirX, Coincheck, Zaif, Liquid, Korbit, EXX, ViteX, Biswap) has a dedicated provider that:
- Implements the `ExchangeConfig` interface for exchange-specific behavior
- Embeds `BaseProvider` for common functionality
- Handles exchange-specific subscription message formats
- Parses exchange-specific ticker data into the unified `TickerEvent` format
- Overrides methods only when necessary (e.g., Binance overrides readLoop for array-based ticker messages)

### ExchangeConfig Interface
```go
type ExchangeConfig interface {
    GetName() string
    GetBaseURL() string
    BuildSubscribeMessage(symbols []string) (interface{}, error)
    ParseTickerMessage(data []byte) (TickerEvent, error)
    NeedsPing() bool
    GetPingInterval() time.Duration
    BuildPingMessage() interface{}
    GetReconnectDelay() time.Duration
}
```

### Ticker Event Bus
The `TickerEventBus` is a non-blocking event distribution system that:
- Uses a buffered channel to queue ticker events
- Drops events if the channel is full to prevent blocking WebSocket read loops
- Distributes events to all registered consumers

### API Handlers
The API layer provides Gin-compatible WebSocket handlers that:
- Expose ticker streams to external clients
- Manage client WebSocket connections
- Handle symbol subscriptions based on client requests
- Implement ping/pong keep-alive mechanisms

## Data Flow

1. **Connection**: Manager starts providers with staggered delays (configurable via `ManagerConfig`)
2. **Subscription**: Client requests symbol → Manager subscribes to all providers with batching
3. **Data Flow**: Exchange sends ticker → Provider parses → Bus distributes → API sends to client
4. **Cleanup**: Manager periodically prunes expired temporary subscriptions using priority queue (O(log n))
5. **Reconnection**: Providers reconnect with exponential backoff and jitter on failure

## Interfaces

### WebSocketProvider
```go
type WebSocketProvider interface {
    Name() string
    Connect(ctx context.Context) error
    Subscribe(symbols []string) error
    Unsubscribe(symbols []string) error
    Close() error
}
```

### Logger
```go
type Logger interface {
    Info(format string, args ...interface{})
    Error(format string, args ...interface{})
}
```

### Cache
```go
type Cache interface {
    // Cache operations for symbol data
}
```

### TickerEventBus
```go
type TickerEventBus interface {
    Send(ctx context.Context, event TickerEvent)
}
```

## Configuration

### ManagerConfig
The `ManagerConfig` struct allows customization of manager behavior:
- `MaxSymbolsPerProvider`: Maximum symbols per provider (default: 500)
- `StartStaggerMs`: Stagger delay between provider starts (default: 180ms)
- `BatchSize`: Number of symbols to batch for subscriptions (default: 50)
- `SubDuration`: Duration for temporary subscriptions (default: 4 hours)
- `MaxTempSubs`: Maximum temporary subscriptions (default: 1000)
- `CleanupInterval`: Interval for cleaning expired subscriptions (default: 15 minutes)

Use `NewWSManagerWithConfig` to create a manager with custom configuration, or `NewWSManager` for defaults.

## Error Handling

The library uses custom error types for better error handling:
- `ConnectionError`: WebSocket connection failures
- `SubscriptionError`: Subscription failures with symbol context
- `ParseError`: Message parsing failures
- `ReconnectError`: Reconnection failures with attempt count

All errors support error unwrapping for error inspection.

## Performance Optimizations

1. **Priority Queue for TempSubs**: O(log n) pruning instead of O(n) linear search
2. **Subscription Batching**: Reduces individual WebSocket calls by batching symbols
3. **Exponential Backoff with Jitter**: Prevents thundering herd on reconnection
4. **Code Reuse**: BaseProvider eliminates ~70% of duplicate code across exchanges

## Design Principles

- **Decoupling**: The library is decoupled from specific logging or caching implementations via interfaces
- **Lightweight**: Minimal dependencies, only gorilla/websocket for WebSocket communication
- **Extensible**: New exchanges can be added by implementing the ExchangeConfig interface (~50 lines instead of ~200). Currently supports 50 major exchanges.
- **Production-Ready**: Includes connection management, error handling, exponential backoff, and automatic reconnection
- **Maintainable**: Base provider pattern reduces code duplication and makes updates easier

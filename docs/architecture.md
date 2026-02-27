# Architecture Overview

The Exchange WebSocket Orchestrator is designed for high-performance, real-time data ingestion from multiple cryptocurrency exchanges.

## Core Components

### 1. WebSocket Manager (`pkg/websocket/manager.go`)
The central orchestrator that manages the lifecycle of all exchange connections.
- **Provider Registration**: Dynamic registration of exchange implementations.
- **Staggered Start**: Prevents IP rate-limiting by staggering connection attempts.
- **Subscription Management**: Tracks active symbols and manages temporary subscriptions.
- **Reconnection Logic**: Handles automatic recovery of dropped connections and daily maintenance.
- **Testability**: Exported fields (`Providers`, `Cache`, `Logger`, etc.) for robust external testing in `tests/unit/websocket/`.

### 2. Exchange Providers (`pkg/exchanges/`)
Exchange-specific implementations of the `WebSocketProvider` interface.
- Standardized methods: `Connect`, `Subscribe`, `Unsubscribe`, `Close`.
- Each provider handles its own protocol nuances (JSON vs Plaintext, Ping/Pong frames, subscription message formats).

### 3. Ticker Event Bus (`pkg/websocket/bus.go`)
A non-blocking event distribution system.
- Uses a buffered channel to prevent slow consumers from blocking the WebSocket read loops.
- Provides a unified `TickerEvent` structure across all exchanges.

### 4. API Handlers (`pkg/api/handlers.go`)
Gin-compatible handlers for exposing these streams to end-users via your own WebSocket server.

## Data Flow

1. **Exchange Connection**: Manager initiates connection to exchange.
2. **Read Loop**: Exchange provider reads raw messages from the wire.
3. **Normalization**: Provider parses raw JSON into a unified `TickerEvent`.
4. **Distribution**: Event is sent to the `TickerEventBus`.
5. **Consumption**: Your application (or the built-in API handlers) consumes from the bus channel.

## Interfaces

To remain lightweight and reusable, the library relies on interfaces for external dependencies:
- `Logger`: Bring your own logging framework (zap, logrus, etc.).
- `Cache`: Abstracted caching for ephemeral data like current prices.
- `TickerEventBus`: Abstracted event delivery.

# Exchange Specifics

Each exchange has its own implementation details. Below is a summary of how each exchange is handled within the orchestrator.

## General Principles
- **Base URL**: All connections use the official public WebSocket endpoints.
- **Normalization**: Exchange-specific symbol formats (e.g., `BTC-USDT` on OKX, `tickers.BTCUSDT` on Bybit) are normalized to a consistent format.
- **Reconnects**: Providers include lightweight retry loops (simple sleeps + reconnect) rather than heavy exponential backoff, ensuring fast recovery without bloated state.
- **Keep-Alive**: Providers handle heartbeats (ping/pong) according to the exchange's specification.

## Implementation Details

### Binance
- **Endpoint**: `wss://stream.binance.com:9443/stream?streams=!ticker@arr`
- **Mechanism**: Consumes the global `!ticker@arr` stream and applies local subscription filters only (no per-symbol subscribe message is required).

### OKX
- **Endpoint**: `wss://ws.okx.com:8443/ws/v5/public`
- **Mechanism**: Uses the `tickers` channel. Handles chunked subscriptions (max 50 per message).

### Bybit
- **Endpoint**: `wss://stream.bybit.com/v5/public/spot`
- **Mechanism**: Subscribes to `tickers.{symbol}`. Maximum of 10 symbols per connection.

### Kraken
- **Endpoint**: `wss://ws.kraken.com/v2`
- **Mechanism**: Uses the `ticker` channel with `v2` protocol.

### Gate.io
- **Endpoint**: `wss://api.gateio.ws/ws/v4/`
- **Mechanism**: Subscribes to `spot.tickers`. Supports bulk subscription using "all" if necessary.

### Bitget
- **Endpoint**: `wss://ws.bitget.com/v2/ws/public`
- **Mechanism**: Uses `ticker` channel. Implements chunked subscriptions to stay within limits.

### KuCoin
- **Endpoint**: Dynamic (obtained via `bullet-public` token request).
- **Mechanism**: Requires a temporary token for connection. Subscribes to `/market/ticker`.

### MEXC
- **Endpoint**: `wss://wbs-api.mexc.com/ws`
- **Mechanism**: Uses `spot@public.miniTicker.v3.api`.

### Crypto.com
- **Endpoint**: `wss://stream.crypto.com/exchange/v1/market`
- **Mechanism**: Uses `subscribe` method for `ticker.{symbol}`. Handles heartbeat requests from server.

### Hyperliquid
- **Endpoint**: `wss://api.hyperliquid.xyz/ws`
- **Mechanism**: Uses `l2Book` subscription to derive the latest price.

### Coinbase
- **Endpoint**: `wss://ws-feed.exchange.coinbase.com`
- **Mechanism**: Uses the `ticker` channel. Maps product IDs to normalized base symbols.

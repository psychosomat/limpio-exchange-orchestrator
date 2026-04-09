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

### Huobi
- **Endpoint**: `wss://api.huobi.pro/ws`
- **Mechanism**: Data is GZIP compressed. Uses ping/pong heartbeat. Subscribes to `market.{symbol}.ticker`.

### Bitfinex
- **Endpoint**: `wss://api-pub.bitfinex.com/ws/2`
- **Mechanism**: Uses array-based messages. Maps channel IDs to symbols for ticker updates.

### Bitstamp
- **Endpoint**: `wss://ws.bitstamp.net`
- **Mechanism**: Uses `live_ticker_{symbol}` channel format.

### Bithumb
- **Endpoint**: `wss://global-api.bithumb.pro/message/realtime`
- **Mechanism**: Uses `ping`/`pong` commands. Subscribes to `ticker:{symbol}` topics.

### bitFlyer
- **Endpoint**: `wss://ws.lightning.bitflyer.com/v1`
- **Mechanism**: JSON-RPC 2.0 format. Subscribes to `lightning_ticker_{SYMBOL}_USD`.

### Upbit
- **Endpoint**: `wss://api.upbit.com/websocket/v1`
- **Mechanism**: Requires ticket and type fields in subscription message.

### Gemini
- **Endpoint**: `wss://api.gemini.com/v1/marketdata`
- **Mechanism**: Simple subscription with symbols array.

### Poloniex
- **Endpoint**: `wss://api2.poloniex.com`
- **Mechanism**: Uses ping event for keep-alive.

### Blockchain.com
- **Endpoint**: `wss://ws.blockchain.com/mercury-gateway/v1/ws`
- **Mechanism**: Simple action-based subscription.

### HitBTC
- **Endpoint**: `wss://api.hitbtc.com/api/3/ws/public`
- **Mechanism**: JSON-RPC style with method/params.

### BitMart
- **Endpoint**: `wss://ws-manager-compress.bitmart.com/api/v1`
- **Mechanism**: Uses `op` field for operations (subscribe/ping).

### CoinEx
- **Endpoint**: `wss://ws.coinex.com/v1`
- **Mechanism**: Simple `state.subscribe` method.

### XT.com
- **Endpoint**: `wss://stream.xt.com/public`
- **Mechanism**: Uses stream-based ticker format.

### LBank
- **Endpoint**: `wss://api.lbkex.com/ws/v2`
- **Mechanism**: Action-based with ping support.

### BingX
- **Endpoint**: `wss://open-api-swap.bingx.com/real-time`
- **Mechanism**: Stream-based ticker format.

### Phemex
- **Endpoint**: `wss://phemex.com/ws`
- **Mechanism**: Uses `ticker.subscribe` method.

### Bitrue
- **Endpoint**: `wss://ws.bitrue.com/api/v1`
- **Mechanism**: Event-based subscription.

### Coinone
- **Endpoint**: `wss://api.coinone.co.kr/ws`
- **Mechanism**: Request-type subscription.

### BTSE
- **Endpoint**: `wss://ws.btse.com/ws/v2`
- **Mechanism**: Topic-based subscription.

### DigiFinex
- **Endpoint**: `wss://ws.digifinex.com/v1`
- **Mechanism**: Method-based subscription.

### Pionex
- **Endpoint**: `wss://api.pionex.com/ws`
- **Mechanism**: Stream-based ticker format.

### AscendEX
- **Endpoint**: `wss://ascendex.com/api/pro/v1/stream`
- **Mechanism**: Uses `op` field for operations (subscribe/ping).

### WhiteBIT
- **Endpoint**: `wss://api.whitebit.com/ws`
- **Mechanism**: Method-based subscription.

### ZB.com
- **Endpoint**: `wss://api.zb.com/ws`
- **Mechanism**: Event-based with ping support.

### FMFW.io
- **Endpoint**: `wss://stream.fmfw.com`
- **Mechanism**: Stream-based ticker format.

### Bequant
- **Endpoint**: `wss://api.bequant.io/ws`
- **Mechanism**: Stream-based ticker format.

### OKCoin
- **Endpoint**: `wss://real.okcoin.com:8443/ws/v3`
- **Mechanism**: Similar to OKX with `op` field.

### ProBit
- **Endpoint**: `wss://api.probit.com/api/exchange/v1/ws`
- **Mechanism**: Channel-based subscription.

### Independent Reserve
- **Endpoint**: `wss://api.independentreserve.com/ws`
- **Mechanism**: Action-based subscription.

### Bit.com
- **Endpoint**: `wss://api.bit.com/ws/v1`
- **Mechanism**: Topic-based subscription.

### CoinDCX
- **Endpoint**: `wss://stream.coindcx.com`
- **Mechanism**: Channel-based with ping support.

### WazirX
- **Endpoint**: `wss://stream.wazirx.com/ws`
- **Mechanism**: Stream-based ticker format.

### Coincheck
- **Endpoint**: `wss://ws.coincheck.com`
- **Mechanism**: Type-based subscription.

### Zaif
- **Endpoint**: `wss://ws.zaif.jp/ws/v1`
- **Mechanism**: Command-based subscription.

### Liquid
- **Endpoint**: `wss://tap.liquid.com/ws`
- **Mechanism**: Event-based with channels array.

### Korbit
- **Endpoint**: `wss://api.korbit.co.kr/v1/ws`
- **Mechanism**: Event-based subscription.

### EXX
- **Endpoint**: `wss://api.exx.com/ws`
- **Mechanism**: Stream-based ticker format.

### ViteX
- **Endpoint**: `wss://api.vitex.io/vite`
- **Mechanism**: Action-based with ping support.

### Biswap
- **Endpoint**: `wss://api.biswap.com/ws`
- **Mechanism**: Method-based subscription.

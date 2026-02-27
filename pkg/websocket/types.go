package websocket

import (
	"context"
)

// WebSocketProvider interface for exchange websocket implementations
type WebSocketProvider interface {
	Connect(ctx context.Context) error
	Subscribe(symbols []string) error
	Unsubscribe(symbols []string) error
	Close() error
	Name() string
}

// TickerEvent is a single tick from an exchange WS
type TickerEvent struct {
	Symbol      string  // e.g. BTCUSDT
	Source      string  // exchange name
	Price       float64
	QuoteVolume float64 // volume in quote (USDT)
	BaseVolume  float64 // base volume (optional)
}

// Logger interface for the WebSocket system
type Logger interface {
	Info(format string, args ...interface{})
	Error(format string, args ...interface{})
	Debug(format string, args ...interface{})
	Warn(format string, args ...interface{})
}

// Cache interface for the WebSocket system
type Cache interface {
	Set(ctx context.Context, key string, value interface{}, expiration interface{}) error
	Get(ctx context.Context, key string) (string, error)
}

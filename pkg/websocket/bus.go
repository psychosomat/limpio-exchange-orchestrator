package websocket

import (
	"context"
	"sync"
)

// TickerEvent is a single tick from an exchange WS
// Moved to types.go to prevent redeclaration

// TickerEventBus sends ticker events to consumers (non-blocking)
type TickerEventBus interface {
	Send(ctx context.Context, e TickerEvent)
}

type chanBus struct {
	ch   chan TickerEvent
	once sync.Once
}

// NewTickerEventChan creates a channel and bus
func NewTickerEventChan(size int) (ch chan TickerEvent, bus TickerEventBus) {
	ch = make(chan TickerEvent, size)
	bus = &chanBus{ch: ch}
	return ch, bus
}

func (c *chanBus) Send(ctx context.Context, e TickerEvent) {
	select {
	case c.ch <- e:
	default:
		// drop if full to avoid blocking WS read loop
	}
}

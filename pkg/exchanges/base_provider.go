package exchanges

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"time"

	gorilla "github.com/gorilla/websocket"
	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/websocket"
)

const (
	maxReconnectAttempts = 10
	baseBackoffMs        = 1000
	maxBackoffMs         = 30000
)

// BaseProvider contains common fields and methods for all exchange WebSocket providers
type BaseProvider struct {
	Conn            *gorilla.Conn
	Cache           websocket.Cache
	Bus             websocket.TickerEventBus
	Logger          websocket.Logger
	Mu              sync.Mutex
	Done            chan struct{}
	DoneOnce        sync.Once
	Subs            map[string]bool
	LastConnectTime time.Time
	ReadLoopRunning bool
	pingStarted     bool
	PingLoopStop    chan struct{}

	// Reconnection state
	reconnectAttempts int

	// Exchange-specific configuration
	config ExchangeConfig
}

// ExchangeConfig defines the interface for exchange-specific behaviors
type ExchangeConfig interface {
	GetName() string
	GetBaseURL() string
	BuildSubscribeMessage(symbols []string) (interface{}, error)
	ParseTickerMessage(data []byte) (websocket.TickerEvent, error)
	NeedsPing() bool
	GetPingInterval() time.Duration
	BuildPingMessage() interface{}
	GetReconnectDelay() time.Duration
}

// NewBaseProvider creates a new base provider with the given configuration
func NewBaseProvider(cache websocket.Cache, logger websocket.Logger, bus websocket.TickerEventBus, config ExchangeConfig) *BaseProvider {
	return &BaseProvider{
		Cache:        cache,
		Logger:       logger,
		Bus:          bus,
		Done:         make(chan struct{}),
		Subs:         make(map[string]bool),
		PingLoopStop: make(chan struct{}),
		config:       config,
	}
}

// Name returns the exchange name from the config
func (b *BaseProvider) Name() string {
	return b.config.GetName()
}

// Connect establishes a WebSocket connection to the exchange
func (b *BaseProvider) Connect(ctx context.Context) error {
	b.Mu.Lock()
	defer b.Mu.Unlock()

	if b.Conn != nil {
		b.Conn.Close()
		b.Conn = nil
	}

	select {
	case <-b.Done:
		b.Done = make(chan struct{})
		b.DoneOnce = sync.Once{}
		b.PingLoopStop = make(chan struct{})
	default:
	}

	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, b.config.GetBaseURL(), nil)
	if err != nil {
		return &websocket.ConnectionError{Exchange: b.config.GetName(), Err: err}
	}

	b.Conn = conn
	b.LastConnectTime = time.Now()

	if !b.ReadLoopRunning {
		b.ReadLoopRunning = true
		go b.readLoop(ctx)
	}

	if b.config.NeedsPing() && !b.pingStarted {
		b.pingStarted = true
		go b.pingLoop(ctx)
	}

	return nil
}

// Subscribe subscribes to the given symbols
func (b *BaseProvider) Subscribe(symbols []string) error {
	b.Mu.Lock()
	defer b.Mu.Unlock()

	if b.Conn == nil {
		for _, s := range symbols {
			b.Subs[s] = true
		}
		return &websocket.ConnectionError{Exchange: b.config.GetName(), Err: fmt.Errorf("connection not established")}
	}

	msg, err := b.config.BuildSubscribeMessage(symbols)
	if err != nil {
		return &websocket.SubscriptionError{Exchange: b.config.GetName(), Symbols: symbols, Err: err}
	}

	for _, s := range symbols {
		b.Subs[s] = true
	}

	if err := b.Conn.WriteJSON(msg); err != nil {
		return &websocket.SubscriptionError{Exchange: b.config.GetName(), Symbols: symbols, Err: err}
	}

	return nil
}

// Unsubscribe unsubscribes from the given symbols
func (b *BaseProvider) Unsubscribe(symbols []string) error {
	b.Mu.Lock()
	defer b.Mu.Unlock()
	for _, s := range symbols {
		delete(b.Subs, s)
	}
	return nil
}

// Close closes the WebSocket connection and stops all goroutines
func (b *BaseProvider) Close() error {
	b.Mu.Lock()
	defer b.Mu.Unlock()
	b.DoneOnce.Do(func() { close(b.Done) })
	if b.Conn != nil {
		err := b.Conn.Close()
		b.Conn = nil
		return err
	}
	b.ReadLoopRunning = false
	b.pingStarted = false
	return nil
}

// readLoop reads messages from the WebSocket connection
func (b *BaseProvider) readLoop(ctx context.Context) {
	defer func() {
		b.Mu.Lock()
		b.ReadLoopRunning = false
		b.Mu.Unlock()
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case <-b.Done:
			return
		default:
			b.Mu.Lock()
			conn := b.Conn
			b.Mu.Unlock()

			if conn == nil {
				time.Sleep(time.Second)
				continue
			}

			_, message, err := conn.ReadMessage()
			if err != nil {
				b.Logger.Error("%s read error: %v", b.config.GetName(), err)
				b.handleDisconnect()
				continue
			}

			event, err := b.config.ParseTickerMessage(message)
			if err != nil {
				b.Logger.Error("%s parse error: %v", b.config.GetName(), err)
				continue
			}

			b.Mu.Lock()
			subscribed := b.Subs[event.Symbol]
			// If not directly subscribed, check if any subscribed symbol is a prefix
			// (e.g., subscribed "BTC" matches received "BTCUSDT" or "BTC-USDT")
			if !subscribed {
				for subSym := range b.Subs {
					if strings.HasPrefix(strings.ToUpper(event.Symbol), strings.ToUpper(subSym)) {
						subscribed = true
						break
					}
				}
			}
			b.Mu.Unlock()

			if subscribed {
				event.Source = b.config.GetName()
				b.Bus.Send(ctx, event)
			}
		}
	}
}

// pingLoop sends periodic ping messages to keep the connection alive
func (b *BaseProvider) pingLoop(ctx context.Context) {
	ticker := time.NewTicker(b.config.GetPingInterval())
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-b.Done:
			return
		case <-ticker.C:
			b.Mu.Lock()
			if b.Conn != nil {
				pingMsg := b.config.BuildPingMessage()
				if pingMsg != nil {
					_ = b.Conn.WriteJSON(pingMsg)
				} else {
					_ = b.Conn.WriteMessage(gorilla.TextMessage, []byte("ping"))
				}
			}
			b.Mu.Unlock()
		}
	}
}

// handleDisconnect handles a disconnection by closing the connection and reconnecting with exponential backoff
func (b *BaseProvider) handleDisconnect() {
	b.Mu.Lock()
	if b.Conn != nil {
		b.Conn.Close()
		b.Conn = nil
	}
	b.reconnectAttempts++
	b.Mu.Unlock()

	// Exponential backoff with jitter
	if b.reconnectAttempts > maxReconnectAttempts {
		err := &websocket.ReconnectError{
			Exchange: b.config.GetName(),
			Attempt:  b.reconnectAttempts,
			Err:      fmt.Errorf("max reconnection attempts reached"),
		}
		b.Logger.Error("%s: %v", b.config.GetName(), err)
		return
	}

	backoffMs := baseBackoffMs * (1 << uint(b.reconnectAttempts-1))
	if backoffMs > maxBackoffMs {
		backoffMs = maxBackoffMs
	}
	// Add jitter: +/- 25% of backoff
	jitter := rand.Intn(backoffMs/2) - backoffMs/4
	delay := time.Duration(backoffMs+int(jitter)) * time.Millisecond

	b.Logger.Error("%s: reconnecting in %v (attempt %d)", b.config.GetName(), delay, b.reconnectAttempts)
	time.Sleep(delay)

	if err := b.Connect(context.Background()); err == nil {
		b.Mu.Lock()
		b.reconnectAttempts = 0
		b.Mu.Unlock()
	} else {
		b.Logger.Error("%s: reconnect attempt failed: %v", b.config.GetName(), err)
	}
}

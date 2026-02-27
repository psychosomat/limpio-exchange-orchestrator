package exchanges

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	gorilla "github.com/gorilla/websocket"
	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/websocket"
)

const (
	BybitBaseURL        = "wss://stream.bybit.com/v5/public/spot"
	BybitMaxSubsPerConn = 10
)

type BybitWS struct {
	Conn            *gorilla.Conn
	Cache           websocket.Cache
	Bus             websocket.TickerEventBus
	Logger          websocket.Logger
	Mu              sync.Mutex
	Done            chan struct{}
	DoneOnce        sync.Once
	Subs            map[string]bool
	ReadLoopRunning bool
	pingStarted      bool
	PingLoopStop     chan struct{}
}

func NewBybitWS(c websocket.Cache, l websocket.Logger, Bus websocket.TickerEventBus) *BybitWS {
	return &BybitWS{
		Cache:        c,
		Bus:          Bus,
		Logger:       l,
		Done:         make(chan struct{}),
		Subs:         make(map[string]bool),
		PingLoopStop: make(chan struct{}),
	}
}

func (b *BybitWS) Name() string {
	return "Bybit"
}

func (b *BybitWS) Connect(ctx context.Context) error {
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
	default:
	}

	conn, _, err := gorilla.DefaultDialer.Dial(BybitBaseURL, nil)
	if err != nil {
		return err
	}
	b.Conn = conn

	if !b.ReadLoopRunning {
		b.ReadLoopRunning = true
		go b.readLoop(ctx)
	}
	if !b.pingStarted {
		b.pingStarted = true
		go b.pingLoop(ctx)
	}

	return nil
}

func (b *BybitWS) Subscribe(symbols []string) error {
	b.Mu.Lock()
	defer b.Mu.Unlock()

	if b.Conn == nil {
		for _, s := range symbols {
			b.Subs[s] = true
		}
		return fmt.Errorf("Connection not established")
	}

	for i := 0; i < len(symbols); i += BybitMaxSubsPerConn {
		end := i + BybitMaxSubsPerConn
		if end > len(symbols) {
			end = len(symbols)
		}
		chunk := symbols[i:end]
		var args []string
		for _, s := range chunk {
			bybitSymbol := fmt.Sprintf("%sUSDT", strings.ToUpper(s))
			args = append(args, fmt.Sprintf("tickers.%s", bybitSymbol))
			b.Subs[s] = true
		}
		msg := map[string]interface{}{"op": "Subscribe", "args": args}
		if err := b.Conn.WriteJSON(msg); err != nil {
			return err
		}
	}
	return nil
}

func (b *BybitWS) Unsubscribe(symbols []string) error {
	b.Mu.Lock()
	defer b.Mu.Unlock()
	for _, s := range symbols {
		delete(b.Subs, s)
	}
	return nil
}

func (b *BybitWS) Close() error {
	b.Mu.Lock()
	defer b.Mu.Unlock()
	b.DoneOnce.Do(func() { close(b.Done) })
	if b.Conn != nil {
		b.Conn.Close()
		b.Conn = nil
	}
	b.ReadLoopRunning = false
	b.pingStarted = false
	return nil
}

func (b *BybitWS) readLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-b.Done:
			return
		default:
			b.Mu.Lock()
			Conn := b.Conn
			b.Mu.Unlock()

			if Conn == nil {
				time.Sleep(time.Second)
				continue
			}

			_, message, err := Conn.ReadMessage()
			if err != nil {
				b.handleDisconnect()
				continue
			}

			var resp struct {
				Topic string `json:"topic"`
				Data  struct {
					Symbol    string `json:"symbol"`
					LastPrice string `json:"lastPrice"`
				} `json:"data"`
			}
			if err := json.Unmarshal(message, &resp); err != nil {
				continue
			}

			if strings.HasPrefix(resp.Topic, "tickers.") {
				b.Bus.Send(ctx, websocket.TickerEvent{
					Symbol: resp.Data.Symbol,
					Source: "Bybit",
				})
			}
		}
	}
}

func (b *BybitWS) pingLoop(ctx context.Context) {
	ticker := time.NewTicker(20 * time.Second)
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
				_ = b.Conn.WriteJSON(map[string]string{"op": "ping"})
			}
			b.Mu.Unlock()
		}
	}
}

func (b *BybitWS) handleDisconnect() {
	b.Mu.Lock()
	if b.Conn != nil {
		b.Conn.Close()
		b.Conn = nil
	}
	b.Mu.Unlock()
	time.Sleep(2 * time.Second)
	b.Connect(context.Background())
}

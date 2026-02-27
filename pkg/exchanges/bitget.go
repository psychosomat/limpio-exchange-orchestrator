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
	BitgetBaseURL        = "wss://ws.bitget.com/v2/ws/public"
	BitgetMaxSubsPerConn = 40
	BitgetChunkSize      = 10
	BitgetChunkDelayMs   = 300
)

type BitgetWS struct {
	Conn            *gorilla.Conn
	Cache           websocket.Cache
	Bus             websocket.TickerEventBus
	Logger          websocket.Logger
	Mu              sync.Mutex
	Done            chan struct{}
	DoneOnce        sync.Once
	Subs            map[string]bool
	LastConnectTime time.Time
	pingStarted      bool
	PingLoopStop     chan struct{}
	ReadLoopRunning  bool
}

func NewBitgetWS(c websocket.Cache, l websocket.Logger, Bus websocket.TickerEventBus) *BitgetWS {
	return &BitgetWS{
		Cache:          c,
		Bus:            Bus,
		Logger:         l,
		Done:           make(chan struct{}),
		Subs:           make(map[string]bool),
		PingLoopStop:  make(chan struct{}),
	}
}

func (b *BitgetWS) Name() string {
	return "Bitget"
}

func (b *BitgetWS) Connect(ctx context.Context) error {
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

	conn, _, err := gorilla.DefaultDialer.Dial(BitgetBaseURL, nil)
	if err != nil {
		return err
	}
	b.Conn = conn
	b.LastConnectTime = time.Now()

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

func (b *BitgetWS) Subscribe(symbols []string) error {
	b.Mu.Lock()
	defer b.Mu.Unlock()

	if b.Conn == nil {
		for _, s := range symbols {
			b.Subs[s] = true
		}
		return fmt.Errorf("Connection not established")
	}

	for i := 0; i < len(symbols); i += BitgetChunkSize {
		end := i + BitgetChunkSize
		if end > len(symbols) {
			end = len(symbols)
		}
		chunk := symbols[i:end]
		var args []map[string]string
		for _, s := range chunk {
			args = append(args, map[string]string{
				"instType": "SPOT",
				"channel":  "ticker",
				"instId":   fmt.Sprintf("%sUSDT", strings.ToUpper(s)),
			})
			b.Subs[s] = true
		}
		msg := map[string]interface{}{"op": "Subscribe", "args": args}
		if err := b.Conn.WriteJSON(msg); err != nil {
			return err
		}
		if end < len(symbols) {
			time.Sleep(time.Duration(BitgetChunkDelayMs) * time.Millisecond)
		}
	}
	return nil
}

func (b *BitgetWS) Unsubscribe(symbols []string) error {
	b.Mu.Lock()
	defer b.Mu.Unlock()
	for _, s := range symbols {
		delete(b.Subs, s)
	}
	return nil
}

func (b *BitgetWS) Close() error {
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

func (b *BitgetWS) readLoop(ctx context.Context) {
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

			if string(message) == "pong" || string(message) == `{"op":"pong"}` {
				continue
			}

			var resp struct {
				Action string `json:"action"`
				Arg    struct {
					InstId string `json:"instId"`
				} `json:"arg"`
				Data []struct {
					LastPr string `json:"lastPr"`
					Last   string `json:"last"`
				} `json:"data"`
			}
			if err := json.Unmarshal(message, &resp); err != nil {
				continue
			}

			if (resp.Action == "snapshot" || resp.Action == "update") && len(resp.Data) > 0 {
				symbol := strings.Replace(resp.Arg.InstId, "USDT", "", 1)
				priceStr := resp.Data[0].LastPr
				if priceStr == "" {
					priceStr = resp.Data[0].Last
				}
				// Note: In real implementation, parse priceStr to float
				b.Bus.Send(ctx, websocket.TickerEvent{
					Symbol: symbol + "USDT",
					Source: "Bitget",
				})
			}
		}
	}
}

func (b *BitgetWS) pingLoop(ctx context.Context) {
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
				_ = b.Conn.WriteMessage(gorilla.TextMessage, []byte("ping"))
			}
			b.Mu.Unlock()
		}
	}
}

func (b *BitgetWS) handleDisconnect() {
	b.Mu.Lock()
	if b.Conn != nil {
		b.Conn.Close()
		b.Conn = nil
	}
	b.Mu.Unlock()
	time.Sleep(2 * time.Second)
	b.Connect(context.Background())
}

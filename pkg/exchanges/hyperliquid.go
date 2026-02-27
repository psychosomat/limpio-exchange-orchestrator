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

const HyperliquidBaseURL = "wss://api.hyperliquid.xyz/ws"

type HyperliquidWS struct {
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
}

func NewHyperliquidWS(c websocket.Cache, l websocket.Logger, Bus websocket.TickerEventBus) *HyperliquidWS {
	return &HyperliquidWS{
		Cache:  c,
		Bus:    Bus,
		Logger: l,
		Done:   make(chan struct{}),
		Subs:   make(map[string]bool),
	}
}

func (h *HyperliquidWS) Name() string { return "Hyperliquid" }

func normalizeHL(s string) string {
	s = strings.ToUpper(s)
	s = strings.ReplaceAll(s, "USDT", "")
	return s
}

func (h *HyperliquidWS) Connect(ctx context.Context) error {
	h.Mu.Lock()
	defer h.Mu.Unlock()

	if h.Conn != nil {
		h.Conn.Close()
		h.Conn = nil
	}

	select {
	case <-h.Done:
		h.Done = make(chan struct{})
		h.DoneOnce = sync.Once{}
	default:
	}

	conn, _, err := gorilla.DefaultDialer.Dial(HyperliquidBaseURL, nil)
	if err != nil {
		return err
	}
	h.Conn = conn
	h.LastConnectTime = time.Now()

	if !h.ReadLoopRunning {
		h.ReadLoopRunning = true
		go h.readLoop(ctx)
		go h.pingLoop(ctx)
	}

	return nil
}

func (h *HyperliquidWS) Subscribe(symbols []string) error {
	h.Mu.Lock()
	defer h.Mu.Unlock()

	if h.Conn == nil {
		for _, s := range symbols {
			h.Subs[normalizeHL(s)] = true
		}
		return fmt.Errorf("Connection not established")
	}

	for _, raw := range symbols {
		s := normalizeHL(raw)
		msg := map[string]interface{}{
			"method": "Subscribe",
			"Subscription": map[string]interface{}{
				"type": "l2Book",
				"coin": s,
			},
		}
		if err := h.Conn.WriteJSON(msg); err != nil {
			return err
		}
		h.Subs[s] = true
	}
	return nil
}

func (h *HyperliquidWS) Unsubscribe(symbols []string) error {
	h.Mu.Lock()
	defer h.Mu.Unlock()
	for _, s := range symbols {
		delete(h.Subs, normalizeHL(s))
	}
	return nil
}

func (h *HyperliquidWS) Close() error {
	h.Mu.Lock()
	defer h.Mu.Unlock()
	h.DoneOnce.Do(func() { close(h.Done) })
	if h.Conn != nil {
		h.Conn.Close()
		h.Conn = nil
	}
	h.ReadLoopRunning = false
	return nil
}

func (h *HyperliquidWS) readLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-h.Done:
			return
		default:
			h.Mu.Lock()
			Conn := h.Conn
			h.Mu.Unlock()
			if Conn == nil {
				time.Sleep(time.Second)
				continue
			}

			_, message, err := Conn.ReadMessage()
			if err != nil {
				h.handleDisconnect()
				continue
			}

			var raw map[string]interface{}
			if err := json.Unmarshal(message, &raw); err != nil {
				continue
			}

			if channel, ok := raw["channel"].(string); ok && channel == "l2Book" {
				if data, ok := raw["data"].(map[string]interface{}); ok {
					coin, _ := data["coin"].(string)
					h.Bus.Send(ctx, websocket.TickerEvent{
						Symbol: coin,
						Source: "Hyperliquid",
					})
				}
			}
		}
	}
}

func (h *HyperliquidWS) pingLoop(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-h.Done:
			return
		case <-ticker.C:
			h.Mu.Lock()
			if h.Conn != nil {
				_ = h.Conn.WriteJSON(map[string]interface{}{"method": "ping"})
			}
			h.Mu.Unlock()
		}
	}
}

func (h *HyperliquidWS) handleDisconnect() {
	h.Mu.Lock()
	if h.Conn != nil {
		h.Conn.Close()
		h.Conn = nil
	}
	h.Mu.Unlock()
	time.Sleep(2 * time.Second)
	h.Connect(context.Background())
}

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

const CoinbaseBaseURL = "wss://ws-feed.exchange.coinbase.com"

type CoinbaseWS struct {
	Conn            *gorilla.Conn
	Cache           websocket.Cache
	Bus             websocket.TickerEventBus
	Logger          websocket.Logger
	Mu              sync.Mutex
	Subs            map[string]bool
	Done            chan struct{}
	DoneOnce        sync.Once
	LastConnectTime time.Time
	ReadLoopRunning bool
}

func NewCoinbaseWS(c websocket.Cache, l websocket.Logger, Bus websocket.TickerEventBus) *CoinbaseWS {
	return &CoinbaseWS{
		Cache:         c,
		Bus:           Bus,
		Logger:        l,
		Subs:          make(map[string]bool),
		Done:          make(chan struct{}),
	}
}

func (cw *CoinbaseWS) Name() string { return "Coinbase" }

func (cw *CoinbaseWS) Connect(ctx context.Context) error {
	cw.Mu.Lock()
	defer cw.Mu.Unlock()

	if cw.Conn != nil {
		cw.Conn.Close()
		cw.Conn = nil
	}

	select {
	case <-cw.Done:
		cw.Done = make(chan struct{})
		cw.DoneOnce = sync.Once{}
	default:
	}

	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, CoinbaseBaseURL, nil)
	if err != nil {
		return fmt.Errorf("coinbase dial error: %w", err)
	}

	cw.Conn = conn
	cw.LastConnectTime = time.Now()

	if !cw.ReadLoopRunning {
		cw.ReadLoopRunning = true
		go cw.readLoop(ctx)
	}

	return nil
}

func (cw *CoinbaseWS) Subscribe(symbols []string) error {
	cw.Mu.Lock()
	defer cw.Mu.Unlock()

	if cw.Conn == nil {
		for _, s := range symbols {
			cw.Subs[strings.ToUpper(s)] = true
		}
		return fmt.Errorf("Connection not established")
	}

	var products []string
	for _, raw := range symbols {
		sym := strings.ToUpper(raw)
		products = append(products, fmt.Sprintf("%s-USDT", sym))
		products = append(products, fmt.Sprintf("%s-USD", sym))
		cw.Subs[sym] = true
	}

	req := map[string]interface{}{
		"type":        "Subscribe",
		"product_ids": products,
		"channels":    []string{"ticker"},
	}
	return cw.Conn.WriteJSON(req)
}

func (cw *CoinbaseWS) Unsubscribe(symbols []string) error {
	cw.Mu.Lock()
	defer cw.Mu.Unlock()
	for _, s := range symbols {
		delete(cw.Subs, strings.ToUpper(s))
	}
	return nil
}

func (cw *CoinbaseWS) Close() error {
	cw.Mu.Lock()
	defer cw.Mu.Unlock()
	cw.DoneOnce.Do(func() { close(cw.Done) })
	if cw.Conn != nil {
		cw.Conn.Close()
		cw.Conn = nil
	}
	cw.ReadLoopRunning = false
	return nil
}

func (cw *CoinbaseWS) readLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-cw.Done:
			return
		default:
			cw.Mu.Lock()
			Conn := cw.Conn
			cw.Mu.Unlock()
			if Conn == nil {
				time.Sleep(time.Second)
				continue
			}
			_, msg, err := Conn.ReadMessage()
			if err != nil {
				cw.handleDisconnect()
				return
			}
			var t struct {
				Type      string `json:"type"`
				ProductID string `json:"product_id"`
				Price     string `json:"price"`
			}
			if err := json.Unmarshal(msg, &t); err != nil {
				continue
			}
			if t.Type != "ticker" {
				continue
			}
			cw.Bus.Send(ctx, websocket.TickerEvent{
				Symbol: t.ProductID,
				Source: "Coinbase",
			})
		}
	}
}

func (cw *CoinbaseWS) handleDisconnect() {
	cw.Mu.Lock()
	if cw.Conn != nil {
		cw.Conn.Close()
		cw.Conn = nil
	}
	cw.Mu.Unlock()
	time.Sleep(2 * time.Second)
	cw.Connect(context.Background())
}

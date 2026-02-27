package exchanges

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	gorilla "github.com/gorilla/websocket"
	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/websocket"
)

const CryptoComBaseURL = "wss://stream.crypto.com/exchange/v1/market"

type CryptoComWS struct {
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

func NewCryptoComWS(c websocket.Cache, l websocket.Logger, Bus websocket.TickerEventBus) *CryptoComWS {
	return &CryptoComWS{
		Cache:         c,
		Bus:           Bus,
		Logger:        l,
		Done:          make(chan struct{}),
		Subs:          make(map[string]bool),
	}
}

func (cws *CryptoComWS) Name() string { return "Crypto.com" }

func (cws *CryptoComWS) Connect(ctx context.Context) error {
	cws.Mu.Lock()
	defer cws.Mu.Unlock()

	if cws.Conn != nil {
		return nil
	}

	conn, _, err := gorilla.DefaultDialer.DialContext(ctx, CryptoComBaseURL, nil)
	if err != nil {
		return err
	}

	cws.Conn = conn
	cws.Done = make(chan struct{})
	cws.DoneOnce = sync.Once{}

	if !cws.ReadLoopRunning {
		go cws.readLoop()
		cws.ReadLoopRunning = true
	}

	return nil
}

func (cws *CryptoComWS) Subscribe(symbols []string) error {
	cws.Mu.Lock()
	defer cws.Mu.Unlock()

	var channels []string
	for _, s := range symbols {
		formatted := strings.ToUpper(s)
		if !strings.Contains(formatted, "_") {
			// Basic heuristic: try to add underscore if missing, e.g. BTCUSDT -> BTC_USDT
			// In production, a proper symbol mapper should be used
			if strings.HasSuffix(formatted, "USDT") {
				formatted = strings.TrimSuffix(formatted, "USDT") + "_USDT"
			}
		}
		cws.Subs[formatted] = true
		channels = append(channels, fmt.Sprintf("ticker.%s", formatted))
	}

	if cws.Conn == nil {
		return nil
	}

	subMsg := map[string]interface{}{
		"id":     time.Now().UnixNano(),
		"method": "Subscribe",
		"params": map[string]interface{}{
			"channels": channels,
		},
	}
	return cws.Conn.WriteJSON(subMsg)
}

func (cws *CryptoComWS) Unsubscribe(symbols []string) error {
	cws.Mu.Lock()
	defer cws.Mu.Unlock()
	for _, s := range symbols {
		delete(cws.Subs, strings.ToUpper(s))
	}
	return nil
}

func (cws *CryptoComWS) Close() error {
	cws.Mu.Lock()
	defer cws.Mu.Unlock()
	cws.DoneOnce.Do(func() {
		close(cws.Done)
	})
	if cws.Conn != nil {
		err := cws.Conn.Close()
		cws.Conn = nil
		return err
	}
	return nil
}

func (cws *CryptoComWS) readLoop() {
	defer func() {
		cws.Mu.Lock()
		cws.ReadLoopRunning = false
		cws.Mu.Unlock()
	}()

	for {
		select {
		case <-cws.Done:
			return
		default:
			if cws.Conn == nil {
				time.Sleep(time.Second)
				continue
			}

			_, message, err := cws.Conn.ReadMessage()
			if err != nil {
				cws.handleDisconnect()
				continue
			}

			var msg map[string]interface{}
			if err := json.Unmarshal(message, &msg); err != nil {
				continue
			}

			// Handle Heartbeat
			if method, ok := msg["method"].(string); ok && method == "public/heartbeat" {
				id, _ := msg["id"].(float64)
				cws.Conn.WriteJSON(map[string]interface{}{
					"id":     id,
					"method": "public/respond-heartbeat",
				})
				continue
			}

			// Handle Ticker Data
			if result, ok := msg["result"].(map[string]interface{}); ok {
				if data, ok := result["data"].([]interface{}); ok && len(data) > 0 {
					for _, d := range data {
						item := d.(map[string]interface{})
						instrument := item["i"].(string)
						price, _ := strconv.ParseFloat(fmt.Sprint(item["a"]), 64)
						volume, _ := strconv.ParseFloat(fmt.Sprint(item["vv"]), 64)

						cws.Bus.Send(context.Background(), websocket.TickerEvent{
							Symbol:      instrument,
							Source:      "Crypto.com",
							Price:       price,
							QuoteVolume: volume,
						})
					}
				}
			}
		}
	}
}

func (cws *CryptoComWS) handleDisconnect() {
	cws.Mu.Lock()
	if cws.Conn != nil {
		cws.Conn.Close()
		cws.Conn = nil
	}
	cws.Mu.Unlock()
	time.Sleep(2 * time.Second)
	cws.Connect(context.Background())
}

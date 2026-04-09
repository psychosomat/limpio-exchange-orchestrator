package exchanges

import (
	"bytes"
	"compress/gzip"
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

const HuobiBaseURL = "wss://api.huobi.pro/ws"

// huobiConfig implements ExchangeConfig for Huobi
type huobiConfig struct{}

func (c *huobiConfig) GetName() string {
	return "Huobi"
}

func (c *huobiConfig) GetBaseURL() string {
	return HuobiBaseURL
}

func (c *huobiConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var msgs []interface{}
	for i, s := range symbols {
		huobiSymbol := fmt.Sprintf("%susdt", strings.ToLower(s))
		msgs = append(msgs, map[string]string{
			"sub": fmt.Sprintf("market.%s.ticker", huobiSymbol),
			"id":  fmt.Sprintf("id%d", i),
		})
	}
	return msgs, nil
}

func (c *huobiConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	// Huobi data is GZIP compressed
	reader, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return websocket.TickerEvent{}, err
	}
	defer reader.Close()

	var result struct {
		Ch   string `json:"ch"`
		Tick struct {
			Symbol   string `json:"symbol"`
			Close    string `json:"close"`
			Vol      string `json:"vol"`
			QuoteVol string `json:"quoteVol"`
		} `json:"tick"`
	}

	if err := json.NewDecoder(reader).Decode(&result); err != nil {
		return websocket.TickerEvent{}, err
	}

	price, _ := strconv.ParseFloat(result.Tick.Close, 64)
	vol, _ := strconv.ParseFloat(result.Tick.Vol, 64)
	qVol, _ := strconv.ParseFloat(result.Tick.QuoteVol, 64)

	// Extract base symbol from huobi format (btcusdt -> BTC)
	parts := strings.Split(result.Tick.Symbol, "usdt")
	symbol := strings.ToUpper(parts[0])

	return websocket.TickerEvent{
		Symbol:      symbol,
		Price:       price,
		BaseVolume:  vol,
		QuoteVolume: qVol,
	}, nil
}

func (c *huobiConfig) NeedsPing() bool {
	return true
}

func (c *huobiConfig) GetPingInterval() time.Duration {
	return 5 * time.Second
}

func (c *huobiConfig) BuildPingMessage() interface{} {
	return nil // Huobi uses plain "ping" text
}

func (c *huobiConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// HuobiWS is a WebSocket provider for Huobi
type HuobiWS struct {
	*BaseProvider
}

func NewHuobiWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *HuobiWS {
	config := &huobiConfig{}
	return &HuobiWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// readLoop overrides base to handle GZIP compression and ping/pong
func (h *HuobiWS) readLoop(ctx context.Context) {
	defer func() {
		h.Mu.Lock()
		h.ReadLoopRunning = false
		h.Mu.Unlock()
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case <-h.Done:
			return
		default:
			h.Mu.Lock()
			conn := h.Conn
			h.Mu.Unlock()

			if conn == nil {
				time.Sleep(time.Second)
				continue
			}

			_, message, err := conn.ReadMessage()
			if err != nil {
				h.Logger.Error("Huobi read error: %v", err)
				h.handleDisconnect()
				continue
			}

			// Handle ping/pong
			if bytes.HasPrefix(message, []byte("{\"ping\":")) {
				var ping struct {
					Ping int64 `json:"ping"`
				}
				if err := json.Unmarshal(message, &ping); err == nil {
					h.Mu.Lock()
					if h.Conn != nil {
						h.Conn.WriteJSON(map[string]int64{"pong": ping.Ping})
					}
					h.Mu.Unlock()
				}
				continue
			}

			event, err := h.config.ParseTickerMessage(message)
			if err != nil {
				h.Logger.Error("Huobi parse error: %v", err)
				continue
			}

			h.Mu.Lock()
			subscribed := h.Subs[event.Symbol]
			if !subscribed {
				for subSym := range h.Subs {
					if strings.HasPrefix(strings.ToUpper(event.Symbol), strings.ToUpper(subSym)) {
						subscribed = true
						break
					}
				}
			}
			h.Mu.Unlock()

			if subscribed {
				event.Source = h.config.GetName()
				h.Bus.Send(ctx, event)
			}
		}
	}
}

// Connect overrides base to start custom readLoop
func (h *HuobiWS) Connect(ctx context.Context) error {
	h.Mu.Lock()
	defer h.Mu.Unlock()

	if h.Conn != nil {
		return nil
	}

	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, h.config.GetBaseURL(), nil)
	if err != nil {
		return err
	}

	h.Conn = conn
	h.LastConnectTime = time.Now()
	h.Done = make(chan struct{})
	h.DoneOnce = sync.Once{}

	if !h.ReadLoopRunning {
		go h.readLoop(ctx)
		h.ReadLoopRunning = true
	}

	return nil
}

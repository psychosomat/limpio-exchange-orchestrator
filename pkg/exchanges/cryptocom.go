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

// cryptocomConfig implements ExchangeConfig for Crypto.com
type cryptocomConfig struct{}

func (c *cryptocomConfig) GetName() string {
	return "Crypto.com"
}

func (c *cryptocomConfig) GetBaseURL() string {
	return CryptoComBaseURL
}

func (c *cryptocomConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var channels []string
	for _, s := range symbols {
		formatted := strings.ToUpper(s)
		if !strings.Contains(formatted, "_") {
			if strings.HasSuffix(formatted, "USDT") {
				formatted = strings.TrimSuffix(formatted, "USDT") + "_USDT"
			}
		}
		channels = append(channels, fmt.Sprintf("ticker.%s", formatted))
	}
	subMsg := map[string]interface{}{
		"id":     time.Now().UnixNano(),
		"method": "Subscribe",
		"params": map[string]interface{}{
			"channels": channels,
		},
	}
	return subMsg, nil
}

func (c *cryptocomConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg map[string]interface{}
	if err := json.Unmarshal(data, &msg); err != nil {
		return websocket.TickerEvent{}, err
	}

	// Handle Heartbeat
	if method, ok := msg["method"].(string); ok && method == "public/heartbeat" {
		return websocket.TickerEvent{}, nil // Heartbeat handled in readLoop override
	}

	// Handle Ticker Data
	if result, ok := msg["result"].(map[string]interface{}); ok {
		if data, ok := result["data"].([]interface{}); ok && len(data) > 0 {
			item := data[0].(map[string]interface{})
			instrument := item["i"].(string)
			price, _ := strconv.ParseFloat(fmt.Sprint(item["a"]), 64)
			volume, _ := strconv.ParseFloat(fmt.Sprint(item["vv"]), 64)

			return websocket.TickerEvent{
				Symbol:      instrument,
				Price:       price,
				QuoteVolume: volume,
			}, nil
		}
	}
	return websocket.TickerEvent{}, nil
}

func (c *cryptocomConfig) NeedsPing() bool {
	return false // Crypto.com uses heartbeat mechanism
}

func (c *cryptocomConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *cryptocomConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *cryptocomConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// CryptoComWS is a WebSocket provider for Crypto.com
type CryptoComWS struct {
	*BaseProvider
}

func NewCryptoComWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *CryptoComWS {
	config := &cryptocomConfig{}
	return &CryptoComWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// readLoop overrides base to handle Crypto.com's heartbeat mechanism
func (c *CryptoComWS) readLoop(ctx context.Context) {
	defer func() {
		c.Mu.Lock()
		c.ReadLoopRunning = false
		c.Mu.Unlock()
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case <-c.Done:
			return
		default:
			c.Mu.Lock()
			conn := c.Conn
			c.Mu.Unlock()

			if conn == nil {
				time.Sleep(time.Second)
				continue
			}

			_, message, err := conn.ReadMessage()
			if err != nil {
				c.handleDisconnect()
				continue
			}

			var msg map[string]interface{}
			if err := json.Unmarshal(message, &msg); err != nil {
				continue
			}

			// Handle Heartbeat
			if method, ok := msg["method"].(string); ok && method == "public/heartbeat" {
				id, _ := msg["id"].(float64)
				conn.WriteJSON(map[string]interface{}{
					"id":     id,
					"method": "public/respond-heartbeat",
				})
				continue
			}

			// Handle Ticker Data
			event, err := c.config.ParseTickerMessage(message)
			if err != nil {
				continue
			}

			if event.Symbol != "" {
				c.Mu.Lock()
				subscribed := c.Subs[event.Symbol]
				if !subscribed {
					for subSym := range c.Subs {
						if strings.HasPrefix(strings.ToUpper(event.Symbol), strings.ToUpper(subSym)) {
							subscribed = true
							break
						}
					}
				}
				c.Mu.Unlock()

				if subscribed {
					event.Source = "Crypto.com"
					c.Bus.Send(ctx, event)
				}
			}
		}
	}
}

// Connect overrides base to not start ping loop
func (c *CryptoComWS) Connect(ctx context.Context) error {
	c.Mu.Lock()
	defer c.Mu.Unlock()

	if c.Conn != nil {
		return nil
	}

	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, c.config.GetBaseURL(), nil)
	if err != nil {
		return err
	}

	c.Conn = conn
	c.Done = make(chan struct{})
	c.DoneOnce = sync.Once{}

	if !c.ReadLoopRunning {
		go c.readLoop(ctx)
		c.ReadLoopRunning = true
	}

	return nil
}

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

// coinbaseConfig implements ExchangeConfig for Coinbase
type coinbaseConfig struct{}

func (c *coinbaseConfig) GetName() string {
	return "Coinbase"
}

func (c *coinbaseConfig) GetBaseURL() string {
	return CoinbaseBaseURL
}

func (c *coinbaseConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var products []string
	for _, raw := range symbols {
		sym := strings.ToUpper(raw)
		products = append(products, fmt.Sprintf("%s-USDT", sym))
		products = append(products, fmt.Sprintf("%s-USD", sym))
	}
	req := map[string]interface{}{
		"type":        "Subscribe",
		"product_ids": products,
		"channels":    []string{"ticker"},
	}
	return req, nil
}

func (c *coinbaseConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var t struct {
		Type      string `json:"type"`
		ProductID string `json:"product_id"`
		Price     string `json:"price"`
	}
	if err := json.Unmarshal(data, &t); err != nil {
		return websocket.TickerEvent{}, err
	}
	if t.Type == "ticker" {
		return websocket.TickerEvent{
			Symbol: t.ProductID,
		}, nil
	}
	return websocket.TickerEvent{}, nil
}

func (c *coinbaseConfig) NeedsPing() bool {
	return false // Coinbase doesn't require ping
}

func (c *coinbaseConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *coinbaseConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *coinbaseConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// CoinbaseWS is a WebSocket provider for Coinbase
type CoinbaseWS struct {
	*BaseProvider
}

func NewCoinbaseWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *CoinbaseWS {
	config := &coinbaseConfig{}
	return &CoinbaseWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to not start ping loop
func (c *CoinbaseWS) Connect(ctx context.Context) error {
	c.Mu.Lock()
	defer c.Mu.Unlock()

	if c.Conn != nil {
		c.Conn.Close()
		c.Conn = nil
	}

	select {
	case <-c.Done:
		c.Done = make(chan struct{})
		c.DoneOnce = sync.Once{}
	default:
	}

	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, c.config.GetBaseURL(), nil)
	if err != nil {
		return fmt.Errorf("coinbase dial error: %w", err)
	}

	c.Conn = conn
	c.LastConnectTime = time.Now()

	if !c.ReadLoopRunning {
		c.ReadLoopRunning = true
		go c.readLoop(ctx)
	}

	return nil
}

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

const PhemexBaseURL = "wss://phemex.com/ws"

// phemexConfig implements ExchangeConfig for Phemex
type phemexConfig struct{}

func (c *phemexConfig) GetName() string {
	return "Phemex"
}

func (c *phemexConfig) GetBaseURL() string {
	return PhemexBaseURL
}

func (c *phemexConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		phemexSymbol := fmt.Sprintf("%sUSD", strings.ToUpper(s))
		symbolsList = append(symbolsList, phemexSymbol)
	}
	return map[string]interface{}{
		"id":     1,
		"method": "ticker.subscribe",
		"params": symbolsList,
	}, nil
}

func (c *phemexConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Tickers []struct {
			Symbol string  `json:"symbol"`
			Price  float64 `json:"close"`
			Volume float64 `json:"volume24h"`
		} `json:"tickers"`
	}

	if err := json.Unmarshal(data, &msg); err != nil {
		return websocket.TickerEvent{}, err
	}

	if len(msg.Tickers) == 0 {
		return websocket.TickerEvent{}, nil
	}

	// Extract base symbol (BTCUSD -> BTC)
	symbol := strings.TrimSuffix(msg.Tickers[0].Symbol, "USD")

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      msg.Tickers[0].Price,
		BaseVolume: msg.Tickers[0].Volume,
	}, nil
}

func (c *phemexConfig) NeedsPing() bool {
	return false
}

func (c *phemexConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *phemexConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *phemexConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// PhemexWS is a WebSocket provider for Phemex
type PhemexWS struct {
	*BaseProvider
}

func NewPhemexWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *PhemexWS {
	config := &phemexConfig{}
	return &PhemexWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle Phemex's connection
func (p *PhemexWS) Connect(ctx context.Context) error {
	p.Mu.Lock()
	defer p.Mu.Unlock()

	if p.Conn != nil {
		return nil
	}

	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, p.config.GetBaseURL(), nil)
	if err != nil {
		return err
	}

	p.Conn = conn
	p.LastConnectTime = time.Now()
	p.Done = make(chan struct{})
	p.DoneOnce = sync.Once{}

	if !p.ReadLoopRunning {
		go p.readLoop(ctx)
		p.ReadLoopRunning = true
	}

	return nil
}

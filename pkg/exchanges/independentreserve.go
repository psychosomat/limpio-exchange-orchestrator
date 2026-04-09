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

const IndependentReserveBaseURL = "wss://api.independentreserve.com/ws"

// independentreserveConfig implements ExchangeConfig for Independent Reserve
type independentreserveConfig struct{}

func (c *independentreserveConfig) GetName() string {
	return "Independent Reserve"
}

func (c *independentreserveConfig) GetBaseURL() string {
	return IndependentReserveBaseURL
}

func (c *independentreserveConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		irSymbol := fmt.Sprintf("%s/USD", strings.ToUpper(s))
		symbolsList = append(symbolsList, irSymbol)
	}
	return map[string]interface{}{
		"Action":  "Subscribe",
		"Channel": "Ticker",
		"Symbols": symbolsList,
	}, nil
}

func (c *independentreserveConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Action string  `json:"Action"`
		Symbol string  `json:"Symbol"`
		Price  float64 `json:"LastPrice"`
		Volume float64 `json="Volume24h"`
	}

	if err := json.Unmarshal(data, &msg); err != nil {
		return websocket.TickerEvent{}, err
	}

	// Extract base symbol (BTC/USD -> BTC)
	parts := strings.Split(msg.Symbol, "/")
	symbol := strings.ToUpper(parts[0])

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      msg.Price,
		BaseVolume: msg.Volume,
	}, nil
}

func (c *independentreserveConfig) NeedsPing() bool {
	return false
}

func (c *independentreserveConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *independentreserveConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *independentreserveConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// IndependentReserveWS is a WebSocket provider for Independent Reserve
type IndependentReserveWS struct {
	*BaseProvider
}

func NewIndependentReserveWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *IndependentReserveWS {
	config := &independentreserveConfig{}
	return &IndependentReserveWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle Independent Reserve's connection
func (i *IndependentReserveWS) Connect(ctx context.Context) error {
	i.Mu.Lock()
	defer i.Mu.Unlock()

	if i.Conn != nil {
		return nil
	}

	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, i.config.GetBaseURL(), nil)
	if err != nil {
		return err
	}

	i.Conn = conn
	i.LastConnectTime = time.Now()
	i.Done = make(chan struct{})
	i.DoneOnce = sync.Once{}

	if !i.ReadLoopRunning {
		go i.readLoop(ctx)
		i.ReadLoopRunning = true
	}

	return nil
}

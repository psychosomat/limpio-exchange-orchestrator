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

const EXXBaseURL = "wss://api.exx.com/ws"

// exxConfig implements ExchangeConfig for EXX
type exxConfig struct{}

func (c *exxConfig) GetName() string {
	return "EXX"
}

func (c *exxConfig) GetBaseURL() string {
	return EXXBaseURL
}

func (c *exxConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		exxSymbol := fmt.Sprintf("%sUSDT", strings.ToUpper(s))
		symbolsList = append(symbolsList, exxSymbol)
	}
	return map[string]interface{}{
		"method": "SUBSCRIBE",
		"params": []string{fmt.Sprintf("ticker@%s", strings.Join(symbolsList, ","))},
		"id":     1,
	}, nil
}

func (c *exxConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Stream string `json:"stream"`
		Data   struct {
			Symbol string `json:"s"`
			Price  string `json:"c"`
			Volume string `json:"v"`
		} `json:"data"`
	}

	if err := json.Unmarshal(data, &msg); err != nil {
		return websocket.TickerEvent{}, err
	}

	price, _ := strconv.ParseFloat(msg.Data.Price, 64)
	volume, _ := strconv.ParseFloat(msg.Data.Volume, 64)

	// Extract base symbol (BTCUSDT -> BTC)
	symbol := strings.TrimSuffix(msg.Data.Symbol, "USDT")

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      price,
		BaseVolume: volume,
	}, nil
}

func (c *exxConfig) NeedsPing() bool {
	return false
}

func (c *exxConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *exxConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *exxConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// EXXWS is a WebSocket provider for EXX
type EXXWS struct {
	*BaseProvider
}

func NewEXXWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *EXXWS {
	config := &exxConfig{}
	return &EXXWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle EXX's connection
func (e *EXXWS) Connect(ctx context.Context) error {
	e.Mu.Lock()
	defer e.Mu.Unlock()

	if e.Conn != nil {
		return nil
	}

	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, e.config.GetBaseURL(), nil)
	if err != nil {
		return err
	}

	e.Conn = conn
	e.LastConnectTime = time.Now()
	e.Done = make(chan struct{})
	e.DoneOnce = sync.Once{}

	if !e.ReadLoopRunning {
		go e.readLoop(ctx)
		e.ReadLoopRunning = true
	}

	return nil
}

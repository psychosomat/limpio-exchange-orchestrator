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

const XTBaseURL = "wss://stream.xt.com/public"

// xtConfig implements ExchangeConfig for XT.com
type xtConfig struct{}

func (c *xtConfig) GetName() string {
	return "XT.com"
}

func (c *xtConfig) GetBaseURL() string {
	return XTBaseURL
}

func (c *xtConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		xtSymbol := fmt.Sprintf("%s_USDT", strings.ToUpper(s))
		symbolsList = append(symbolsList, xtSymbol)
	}
	return map[string]interface{}{
		"method": "SUBSCRIBE",
		"params": []string{"ticker@" + strings.Join(symbolsList, ",")},
		"id":     1,
	}, nil
}

func (c *xtConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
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

	// Extract base symbol (BTC_USDT -> BTC)
	parts := strings.Split(msg.Data.Symbol, "_")
	symbol := strings.ToUpper(parts[0])

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      price,
		BaseVolume: volume,
	}, nil
}

func (c *xtConfig) NeedsPing() bool {
	return false
}

func (c *xtConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *xtConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *xtConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// XTWS is a WebSocket provider for XT.com
type XTWS struct {
	*BaseProvider
}

func NewXTWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *XTWS {
	config := &xtConfig{}
	return &XTWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle XT.com's connection
func (x *XTWS) Connect(ctx context.Context) error {
	x.Mu.Lock()
	defer x.Mu.Unlock()

	if x.Conn != nil {
		return nil
	}

	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, x.config.GetBaseURL(), nil)
	if err != nil {
		return err
	}

	x.Conn = conn
	x.LastConnectTime = time.Now()
	x.Done = make(chan struct{})
	x.DoneOnce = sync.Once{}

	if !x.ReadLoopRunning {
		go x.readLoop(ctx)
		x.ReadLoopRunning = true
	}

	return nil
}

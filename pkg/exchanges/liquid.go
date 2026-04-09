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

const LiquidBaseURL = "wss://tap.liquid.com/ws"

// liquidConfig implements ExchangeConfig for Liquid
type liquidConfig struct{}

func (c *liquidConfig) GetName() string {
	return "Liquid"
}

func (c *liquidConfig) GetBaseURL() string {
	return LiquidBaseURL
}

func (c *liquidConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		liquidSymbol := fmt.Sprintf("%sUSD", strings.ToUpper(s))
		symbolsList = append(symbolsList, liquidSymbol)
	}
	return map[string]interface{}{
		"event": "subscribe",
		"channels": []map[string]string{
			{"name": "ticker", "symbols": strings.Join(symbolsList, ",")},
		},
	}, nil
}

func (c *liquidConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Event   string  `json:"event"`
		Channel string  `json:"channel"`
		Symbol  string  `json:"symbol"`
		Price   float64 `json:"last_traded_price"`
		Volume  float64 `json="volume"`
	}

	if err := json.Unmarshal(data, &msg); err != nil {
		return websocket.TickerEvent{}, err
	}

	// Extract base symbol (BTCUSD -> BTC)
	symbol := strings.TrimSuffix(msg.Symbol, "USD")

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      msg.Price,
		BaseVolume: msg.Volume,
	}, nil
}

func (c *liquidConfig) NeedsPing() bool {
	return false
}

func (c *liquidConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *liquidConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *liquidConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// LiquidWS is a WebSocket provider for Liquid
type LiquidWS struct {
	*BaseProvider
}

func NewLiquidWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *LiquidWS {
	config := &liquidConfig{}
	return &LiquidWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle Liquid's connection
func (l *LiquidWS) Connect(ctx context.Context) error {
	l.Mu.Lock()
	defer l.Mu.Unlock()

	if l.Conn != nil {
		return nil
	}

	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, l.config.GetBaseURL(), nil)
	if err != nil {
		return err
	}

	l.Conn = conn
	l.LastConnectTime = time.Now()
	l.Done = make(chan struct{})
	l.DoneOnce = sync.Once{}

	if !l.ReadLoopRunning {
		go l.readLoop(ctx)
		l.ReadLoopRunning = true
	}

	return nil
}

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

const PionexBaseURL = "wss://api.pionex.com/ws"

// pionexConfig implements ExchangeConfig for Pionex
type pionexConfig struct{}

func (c *pionexConfig) GetName() string {
	return "Pionex"
}

func (c *pionexConfig) GetBaseURL() string {
	return PionexBaseURL
}

func (c *pionexConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		pionexSymbol := fmt.Sprintf("%s_USDT", strings.ToUpper(s))
		symbolsList = append(symbolsList, pionexSymbol)
	}
	return map[string]interface{}{
		"method": "SUBSCRIBE",
		"params": []string{fmt.Sprintf("ticker@%s", strings.Join(symbolsList, ","))},
		"id":     1,
	}, nil
}

func (c *pionexConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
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

func (c *pionexConfig) NeedsPing() bool {
	return false
}

func (c *pionexConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *pionexConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *pionexConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// PionexWS is a WebSocket provider for Pionex
type PionexWS struct {
	*BaseProvider
}

func NewPionexWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *PionexWS {
	config := &pionexConfig{}
	return &PionexWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle Pionex's connection
func (p *PionexWS) Connect(ctx context.Context) error {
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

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

const DigiFinexBaseURL = "wss://ws.digifinex.com/v1"

// digifinexConfig implements ExchangeConfig for DigiFinex
type digifinexConfig struct{}

func (c *digifinexConfig) GetName() string {
	return "DigiFinex"
}

func (c *digifinexConfig) GetBaseURL() string {
	return DigiFinexBaseURL
}

func (c *digifinexConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		digifinexSymbol := fmt.Sprintf("%s_USDT", strings.ToUpper(s))
		symbolsList = append(symbolsList, digifinexSymbol)
	}
	return map[string]interface{}{
		"method": "ticker.subscribe",
		"params": symbolsList,
		"id":     1,
	}, nil
}

func (c *digifinexConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Method string `json:"method"`
		Params []struct {
			Symbol string `json:"symbol"`
			Price  string `json:"price"`
			Volume string `json="volume"`
		} `json:"params"`
	}

	if err := json.Unmarshal(data, &msg); err != nil {
		return websocket.TickerEvent{}, err
	}

	if len(msg.Params) == 0 {
		return websocket.TickerEvent{}, nil
	}

	price, _ := strconv.ParseFloat(msg.Params[0].Price, 64)
	volume, _ := strconv.ParseFloat(msg.Params[0].Volume, 64)

	// Extract base symbol (BTC_USDT -> BTC)
	parts := strings.Split(msg.Params[0].Symbol, "_")
	symbol := strings.ToUpper(parts[0])

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      price,
		BaseVolume: volume,
	}, nil
}

func (c *digifinexConfig) NeedsPing() bool {
	return false
}

func (c *digifinexConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *digifinexConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *digifinexConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// DigiFinexWS is a WebSocket provider for DigiFinex
type DigiFinexWS struct {
	*BaseProvider
}

func NewDigiFinexWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *DigiFinexWS {
	config := &digifinexConfig{}
	return &DigiFinexWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle DigiFinex's connection
func (d *DigiFinexWS) Connect(ctx context.Context) error {
	d.Mu.Lock()
	defer d.Mu.Unlock()

	if d.Conn != nil {
		return nil
	}

	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, d.config.GetBaseURL(), nil)
	if err != nil {
		return err
	}

	d.Conn = conn
	d.LastConnectTime = time.Now()
	d.Done = make(chan struct{})
	d.DoneOnce = sync.Once{}

	if !d.ReadLoopRunning {
		go d.readLoop(ctx)
		d.ReadLoopRunning = true
	}

	return nil
}

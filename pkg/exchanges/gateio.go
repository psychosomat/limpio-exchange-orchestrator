package exchanges

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/websocket"
)

const (
	GateIOBaseURL = "wss://api.gateio.ws/ws/v4/"
)

// gateioConfig implements ExchangeConfig for Gate.io
type gateioConfig struct{}

func (c *gateioConfig) GetName() string {
	return "Gate.io"
}

func (c *gateioConfig) GetBaseURL() string {
	return GateIOBaseURL
}

func (c *gateioConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var payload []string
	for _, s := range symbols {
		payload = append(payload, fmt.Sprintf("%s_USDT", strings.ToUpper(s)))
	}
	msg := map[string]interface{}{
		"time":    time.Now().Unix(),
		"channel": "spot.tickers",
		"event":   "Subscribe",
		"payload": payload,
	}
	return msg, nil
}

func (c *gateioConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var resp struct {
		Channel string `json:"channel"`
		Event   string `json:"event"`
		Result  struct {
			CurrencyPair string `json:"currency_pair"`
			Last         string `json:"last"`
		} `json:"result"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return websocket.TickerEvent{}, err
	}
	if resp.Channel == "spot.tickers" && resp.Event == "update" {
		return websocket.TickerEvent{
			Symbol: resp.Result.CurrencyPair,
		}, nil
	}
	return websocket.TickerEvent{}, nil
}

func (c *gateioConfig) NeedsPing() bool {
	return true
}

func (c *gateioConfig) GetPingInterval() time.Duration {
	return 30 * time.Second
}

func (c *gateioConfig) BuildPingMessage() interface{} {
	return map[string]interface{}{
		"time":    time.Now().Unix(),
		"channel": "spot.ping",
	}
}

func (c *gateioConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// GateIOWS is a WebSocket provider for Gate.io
type GateIOWS struct {
	*BaseProvider
}

func NewGateIOWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *GateIOWS {
	config := &gateioConfig{}
	return &GateIOWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

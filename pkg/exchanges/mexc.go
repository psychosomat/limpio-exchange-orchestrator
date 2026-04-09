package exchanges

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/websocket"
)

const MEXCBaseURL = "wss://wbs-api.mexc.com/ws"

// mexcConfig implements ExchangeConfig for MEXC
type mexcConfig struct{}

func (c *mexcConfig) GetName() string {
	return "MEXC"
}

func (c *mexcConfig) GetBaseURL() string {
	return MEXCBaseURL
}

func (c *mexcConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var params []string
	for _, s := range symbols {
		params = append(params, fmt.Sprintf("spot@public.miniTicker.v3.api@%sUSDT", strings.ToUpper(s)))
	}
	msg := map[string]interface{}{
		"method": "SUBSCRIPTION",
		"params": params,
	}
	return msg, nil
}

func (c *mexcConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var resp struct {
		Channel string          `json:"c"`
		Data    json.RawMessage `json:"d"`
	}
	if err := json.Unmarshal(data, &resp); err == nil && strings.Contains(resp.Channel, "miniTicker") {
		return websocket.TickerEvent{
			Symbol: resp.Channel,
		}, nil
	}
	return websocket.TickerEvent{}, nil
}

func (c *mexcConfig) NeedsPing() bool {
	return true
}

func (c *mexcConfig) GetPingInterval() time.Duration {
	return 20 * time.Second
}

func (c *mexcConfig) BuildPingMessage() interface{} {
	return map[string]string{"method": "ping"}
}

func (c *mexcConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// MEXCWS is a WebSocket provider for MEXC
type MEXCWS struct {
	*BaseProvider
}

func NewMEXCWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *MEXCWS {
	config := &mexcConfig{}
	return &MEXCWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

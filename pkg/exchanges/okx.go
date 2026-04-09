package exchanges

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/websocket"
)

const OKXBaseURL = "wss://ws.okx.com:8443/ws/v5/public"

// okxConfig implements ExchangeConfig for OKX
type okxConfig struct{}

func (c *okxConfig) GetName() string {
	return "OKX"
}

func (c *okxConfig) GetBaseURL() string {
	return OKXBaseURL
}

func (c *okxConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var args []map[string]string
	for _, s := range symbols {
		okxSymbol := fmt.Sprintf("%s-USDT", strings.ToUpper(s))
		args = append(args, map[string]string{
			"channel": "tickers",
			"instId":  okxSymbol,
		})
	}
	if len(args) > 0 {
		msg := map[string]interface{}{
			"op":   "Subscribe",
			"args": args,
		}
		return msg, nil
	}
	return nil, nil
}

func (c *okxConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var resp struct {
		Data []struct {
			InstId string `json:"instId"`
			Last   string `json:"last"`
		} `json:"data"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return websocket.TickerEvent{}, err
	}
	if len(resp.Data) == 0 {
		return websocket.TickerEvent{}, nil
	}
	return websocket.TickerEvent{
		Symbol: resp.Data[0].InstId,
	}, nil
}

func (c *okxConfig) NeedsPing() bool {
	return true
}

func (c *okxConfig) GetPingInterval() time.Duration {
	return 20 * time.Second
}

func (c *okxConfig) BuildPingMessage() interface{} {
	return nil // OKX uses plain text "ping"
}

func (c *okxConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// OKXWS is a WebSocket provider for OKX
type OKXWS struct {
	*BaseProvider
}

func NewOKXWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *OKXWS {
	config := &okxConfig{}
	return &OKXWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

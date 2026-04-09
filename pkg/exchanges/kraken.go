package exchanges

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	gorilla "github.com/gorilla/websocket"
	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/websocket"
)

const (
	KrakenBaseURL = "wss://ws.kraken.com/v2"
)

// krakenConfig implements ExchangeConfig for Kraken
type krakenConfig struct{}

func (c *krakenConfig) GetName() string {
	return "Kraken"
}

func (c *krakenConfig) GetBaseURL() string {
	return KrakenBaseURL
}

func (c *krakenConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var syms []string
	for _, s := range symbols {
		pair := strings.ReplaceAll(s+"_USDT", "_", "/")
		syms = append(syms, pair)
	}
	msg := map[string]interface{}{
		"method": "Subscribe",
		"params": map[string]interface{}{
			"channel": "ticker",
			"symbol":  syms,
		},
	}
	return msg, nil
}

func (c *krakenConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var v2 struct {
		Channel string `json:"channel"`
		Type    string `json:"type"`
		Data    []struct {
			Symbol string      `json:"symbol"`
			Last   interface{} `json:"last"`
		} `json:"data"`
	}
	if err := json.Unmarshal(data, &v2); err != nil {
		return websocket.TickerEvent{}, err
	}
	if v2.Channel == "ticker" && len(v2.Data) > 0 {
		return websocket.TickerEvent{
			Symbol: v2.Data[0].Symbol,
		}, nil
	}
	return websocket.TickerEvent{}, nil
}

func (c *krakenConfig) NeedsPing() bool {
	return true
}

func (c *krakenConfig) GetPingInterval() time.Duration {
	return 20 * time.Second
}

func (c *krakenConfig) BuildPingMessage() interface{} {
	return nil // Kraken uses plain text JSON
}

func (c *krakenConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// KrakenWS is a WebSocket provider for Kraken
type KrakenWS struct {
	*BaseProvider
}

func NewKrakenWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *KrakenWS {
	config := &krakenConfig{}
	return &KrakenWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// readLoop overrides base to handle Kraken's JSON ping message
func (k *KrakenWS) pingLoop(ctx context.Context) {
	ticker := time.NewTicker(k.config.GetPingInterval())
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-k.Done:
			return
		case <-ticker.C:
			k.Mu.Lock()
			if k.Conn != nil {
				_ = k.Conn.WriteMessage(gorilla.TextMessage, []byte(`{"method":"ping"}`))
			}
			k.Mu.Unlock()
		}
	}
}

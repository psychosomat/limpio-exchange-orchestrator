package exchanges

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/websocket"
)

const HyperliquidBaseURL = "wss://api.hyperliquid.xyz/ws"

// hyperliquidConfig implements ExchangeConfig for Hyperliquid
type hyperliquidConfig struct{}

func (c *hyperliquidConfig) GetName() string {
	return "Hyperliquid"
}

func (c *hyperliquidConfig) GetBaseURL() string {
	return HyperliquidBaseURL
}

func normalizeHL(s string) string {
	s = strings.ToUpper(s)
	s = strings.ReplaceAll(s, "USDT", "")
	return s
}

func (c *hyperliquidConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	// Hyperliquid sends individual subscription messages
	// This returns the first symbol's message, actual implementation needs to loop
	if len(symbols) == 0 {
		return nil, nil
	}
	s := normalizeHL(symbols[0])
	msg := map[string]interface{}{
		"method": "Subscribe",
		"Subscription": map[string]interface{}{
			"type": "l2Book",
			"coin": s,
		},
	}
	return msg, nil
}

func (c *hyperliquidConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var raw map[string]interface{}
	if err := json.Unmarshal(data, &raw); err != nil {
		return websocket.TickerEvent{}, err
	}

	if channel, ok := raw["channel"].(string); ok && channel == "l2Book" {
		if data, ok := raw["data"].(map[string]interface{}); ok {
			coin, _ := data["coin"].(string)
			return websocket.TickerEvent{
				Symbol: coin,
			}, nil
		}
	}
	return websocket.TickerEvent{}, nil
}

func (c *hyperliquidConfig) NeedsPing() bool {
	return true
}

func (c *hyperliquidConfig) GetPingInterval() time.Duration {
	return 30 * time.Second
}

func (c *hyperliquidConfig) BuildPingMessage() interface{} {
	return map[string]interface{}{"method": "ping"}
}

func (c *hyperliquidConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// HyperliquidWS is a WebSocket provider for Hyperliquid
type HyperliquidWS struct {
	*BaseProvider
}

func NewHyperliquidWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *HyperliquidWS {
	config := &hyperliquidConfig{}
	return &HyperliquidWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Subscribe overrides base to handle individual subscriptions
func (h *HyperliquidWS) Subscribe(symbols []string) error {
	h.Mu.Lock()
	defer h.Mu.Unlock()

	if h.Conn == nil {
		for _, s := range symbols {
			h.Subs[normalizeHL(s)] = true
		}
		return fmt.Errorf("Connection not established")
	}

	for _, raw := range symbols {
		s := normalizeHL(raw)
		msg := map[string]interface{}{
			"method": "Subscribe",
			"Subscription": map[string]interface{}{
				"type": "l2Book",
				"coin": s,
			},
		}
		if err := h.Conn.WriteJSON(msg); err != nil {
			return err
		}
		h.Subs[s] = true
	}
	return nil
}

// Unsubscribe overrides base to use normalizeHL
func (h *HyperliquidWS) Unsubscribe(symbols []string) error {
	h.Mu.Lock()
	defer h.Mu.Unlock()
	for _, s := range symbols {
		delete(h.Subs, normalizeHL(s))
	}
	return nil
}

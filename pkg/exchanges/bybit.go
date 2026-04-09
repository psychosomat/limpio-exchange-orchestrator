package exchanges

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/websocket"
)

const (
	BybitBaseURL        = "wss://stream.bybit.com/v5/public/spot"
	BybitMaxSubsPerConn = 10
)

// bybitConfig implements ExchangeConfig for Bybit
type bybitConfig struct{}

func (c *bybitConfig) GetName() string {
	return "Bybit"
}

func (c *bybitConfig) GetBaseURL() string {
	return BybitBaseURL
}

func (c *bybitConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	// Bybit requires chunking subscriptions
	var messages []interface{}
	for i := 0; i < len(symbols); i += BybitMaxSubsPerConn {
		end := i + BybitMaxSubsPerConn
		if end > len(symbols) {
			end = len(symbols)
		}
		chunk := symbols[i:end]
		var args []string
		for _, s := range chunk {
			bybitSymbol := fmt.Sprintf("%sUSDT", strings.ToUpper(s))
			args = append(args, fmt.Sprintf("tickers.%s", bybitSymbol))
		}
		msg := map[string]interface{}{"op": "Subscribe", "args": args}
		messages = append(messages, msg)
	}
	// Return first message, caller will need to handle multiple messages
	if len(messages) > 0 {
		return messages[0], nil
	}
	return nil, nil
}

func (c *bybitConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var resp struct {
		Topic string `json:"topic"`
		Data  struct {
			Symbol    string `json:"symbol"`
			LastPrice string `json:"lastPrice"`
		} `json:"data"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return websocket.TickerEvent{}, err
	}
	if strings.HasPrefix(resp.Topic, "tickers.") {
		return websocket.TickerEvent{
			Symbol: resp.Data.Symbol,
		}, nil
	}
	return websocket.TickerEvent{}, nil
}

func (c *bybitConfig) NeedsPing() bool {
	return true
}

func (c *bybitConfig) GetPingInterval() time.Duration {
	return 20 * time.Second
}

func (c *bybitConfig) BuildPingMessage() interface{} {
	return map[string]string{"op": "ping"}
}

func (c *bybitConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// BybitWS is a WebSocket provider for Bybit
type BybitWS struct {
	*BaseProvider
}

func NewBybitWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *BybitWS {
	config := &bybitConfig{}
	return &BybitWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Subscribe overrides base to handle chunking
func (b *BybitWS) Subscribe(symbols []string) error {
	b.Mu.Lock()
	defer b.Mu.Unlock()

	if b.Conn == nil {
		for _, s := range symbols {
			b.Subs[s] = true
		}
		return fmt.Errorf("Connection not established")
	}

	for i := 0; i < len(symbols); i += BybitMaxSubsPerConn {
		end := i + BybitMaxSubsPerConn
		if end > len(symbols) {
			end = len(symbols)
		}
		chunk := symbols[i:end]
		var args []string
		for _, s := range chunk {
			bybitSymbol := fmt.Sprintf("%sUSDT", strings.ToUpper(s))
			args = append(args, fmt.Sprintf("tickers.%s", bybitSymbol))
			b.Subs[s] = true
		}
		msg := map[string]interface{}{"op": "Subscribe", "args": args}
		if err := b.Conn.WriteJSON(msg); err != nil {
			return err
		}
	}
	return nil
}

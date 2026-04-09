package exchanges

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/websocket"
)

const (
	BitgetBaseURL      = "wss://ws.bitget.com/v2/ws/public"
	BitgetChunkSize    = 10
	BitgetChunkDelayMs = 300
)

// bitgetConfig implements ExchangeConfig for Bitget
type bitgetConfig struct{}

func (c *bitgetConfig) GetName() string {
	return "Bitget"
}

func (c *bitgetConfig) GetBaseURL() string {
	return BitgetBaseURL
}

func (c *bitgetConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	// Bitget requires chunking with delays
	var args []map[string]string
	for _, s := range symbols {
		args = append(args, map[string]string{
			"instType": "SPOT",
			"channel":  "ticker",
			"instId":   fmt.Sprintf("%sUSDT", strings.ToUpper(s)),
		})
	}
	msg := map[string]interface{}{"op": "Subscribe", "args": args}
	return msg, nil
}

func (c *bitgetConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	if string(data) == "pong" || string(data) == `{"op":"pong"}` {
		return websocket.TickerEvent{}, nil
	}

	var resp struct {
		Action string `json:"action"`
		Arg    struct {
			InstId string `json:"instId"`
		} `json:"arg"`
		Data []struct {
			LastPr string `json:"lastPr"`
			Last   string `json:"last"`
		} `json:"data"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return websocket.TickerEvent{}, err
	}

	if (resp.Action == "snapshot" || resp.Action == "update") && len(resp.Data) > 0 {
		symbol := strings.Replace(resp.Arg.InstId, "USDT", "", 1)
		return websocket.TickerEvent{
			Symbol: symbol + "USDT",
		}, nil
	}
	return websocket.TickerEvent{}, nil
}

func (c *bitgetConfig) NeedsPing() bool {
	return true
}

func (c *bitgetConfig) GetPingInterval() time.Duration {
	return 20 * time.Second
}

func (c *bitgetConfig) BuildPingMessage() interface{} {
	return nil // Bitget uses plain text "ping"
}

func (c *bitgetConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// BitgetWS is a WebSocket provider for Bitget
type BitgetWS struct {
	*BaseProvider
}

func NewBitgetWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *BitgetWS {
	config := &bitgetConfig{}
	return &BitgetWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Subscribe overrides base to handle chunking with delays
func (b *BitgetWS) Subscribe(symbols []string) error {
	b.Mu.Lock()
	defer b.Mu.Unlock()

	if b.Conn == nil {
		for _, s := range symbols {
			b.Subs[s] = true
		}
		return fmt.Errorf("Connection not established")
	}

	for i := 0; i < len(symbols); i += BitgetChunkSize {
		end := i + BitgetChunkSize
		if end > len(symbols) {
			end = len(symbols)
		}
		chunk := symbols[i:end]
		var args []map[string]string
		for _, s := range chunk {
			args = append(args, map[string]string{
				"instType": "SPOT",
				"channel":  "ticker",
				"instId":   fmt.Sprintf("%sUSDT", strings.ToUpper(s)),
			})
			b.Subs[s] = true
		}
		msg := map[string]interface{}{"op": "Subscribe", "args": args}
		if err := b.Conn.WriteJSON(msg); err != nil {
			return err
		}
		if end < len(symbols) {
			time.Sleep(time.Duration(BitgetChunkDelayMs) * time.Millisecond)
		}
	}
	return nil
}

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

const GeminiBaseURL = "wss://api.gemini.com/v1/marketdata"

// geminiConfig implements ExchangeConfig for Gemini
type geminiConfig struct{}

func (c *geminiConfig) GetName() string {
	return "Gemini"
}

func (c *geminiConfig) GetBaseURL() string {
	return GeminiBaseURL
}

func (c *geminiConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		geminiSymbol := fmt.Sprintf("%sUSD", strings.ToUpper(s))
		symbolsList = append(symbolsList, geminiSymbol)
	}
	return map[string]interface{}{
		"type":    "subscribe",
		"symbols": symbolsList,
	}, nil
}

func (c *geminiConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Type    string `json:"type"`
		Symbol  string `json:"symbol"`
		Events  []struct {
			Price    string `json:"price"`
			Volume   string `json:"volume"`
		} `json:"events"`
	}

	if err := json.Unmarshal(data, &msg); err != nil {
		return websocket.TickerEvent{}, err
	}

	if len(msg.Events) == 0 {
		return websocket.TickerEvent{}, nil
	}

	price, _ := strconv.ParseFloat(msg.Events[0].Price, 64)
	volume, _ := strconv.ParseFloat(msg.Events[0].Volume, 64)

	// Extract base symbol (BTCUSD -> BTC)
	symbol := strings.TrimSuffix(msg.Symbol, "USD")

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      price,
		BaseVolume: volume,
	}, nil
}

func (c *geminiConfig) NeedsPing() bool {
	return false
}

func (c *geminiConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *geminiConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *geminiConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// GeminiWS is a WebSocket provider for Gemini
type GeminiWS struct {
	*BaseProvider
}

func NewGeminiWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *GeminiWS {
	config := &geminiConfig{}
	return &GeminiWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle Gemini's connection
func (g *GeminiWS) Connect(ctx context.Context) error {
	g.Mu.Lock()
	defer g.Mu.Unlock()

	if g.Conn != nil {
		return nil
	}

	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, g.config.GetBaseURL(), nil)
	if err != nil {
		return err
	}

	g.Conn = conn
	g.LastConnectTime = time.Now()
	g.Done = make(chan struct{})
	g.DoneOnce = sync.Once{}

	if !g.ReadLoopRunning {
		go g.readLoop(ctx)
		g.ReadLoopRunning = true
	}

	return nil
}

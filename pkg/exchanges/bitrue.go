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

const BitrueBaseURL = "wss://ws.bitrue.com/api/v1"

// bitrueConfig implements ExchangeConfig for Bitrue
type bitrueConfig struct{}

func (c *bitrueConfig) GetName() string {
	return "Bitrue"
}

func (c *bitrueConfig) GetBaseURL() string {
	return BitrueBaseURL
}

func (c *bitrueConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		bitrueSymbol := fmt.Sprintf("%s_USDT", strings.ToUpper(s))
		symbolsList = append(symbolsList, bitrueSymbol)
	}
	return map[string]interface{}{
		"event":   "sub",
		"type":    "ticker",
		"symbols": symbolsList,
	}, nil
}

func (c *bitrueConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Event  string `json:"event"`
		Symbol string `json:"symbol"`
		Price  string `json:"close"`
		Volume string `json="volume"`
	}

	if err := json.Unmarshal(data, &msg); err != nil {
		return websocket.TickerEvent{}, err
	}

	price, _ := strconv.ParseFloat(msg.Price, 64)
	volume, _ := strconv.ParseFloat(msg.Volume, 64)

	// Extract base symbol (BTC_USDT -> BTC)
	parts := strings.Split(msg.Symbol, "_")
	symbol := strings.ToUpper(parts[0])

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      price,
		BaseVolume: volume,
	}, nil
}

func (c *bitrueConfig) NeedsPing() bool {
	return false
}

func (c *bitrueConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *bitrueConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *bitrueConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// BitrueWS is a WebSocket provider for Bitrue
type BitrueWS struct {
	*BaseProvider
}

func NewBitrueWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *BitrueWS {
	config := &bitrueConfig{}
	return &BitrueWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle Bitrue's connection
func (b *BitrueWS) Connect(ctx context.Context) error {
	b.Mu.Lock()
	defer b.Mu.Unlock()

	if b.Conn != nil {
		return nil
	}

	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, b.config.GetBaseURL(), nil)
	if err != nil {
		return err
	}

	b.Conn = conn
	b.LastConnectTime = time.Now()
	b.Done = make(chan struct{})
	b.DoneOnce = sync.Once{}

	if !b.ReadLoopRunning {
		go b.readLoop(ctx)
		b.ReadLoopRunning = true
	}

	return nil
}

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

const BitDotComBaseURL = "wss://api.bit.com/ws/v1"

// bitdotcomConfig implements ExchangeConfig for Bit.com
type bitdotcomConfig struct{}

func (c *bitdotcomConfig) GetName() string {
	return "Bit.com"
}

func (c *bitdotcomConfig) GetBaseURL() string {
	return BitDotComBaseURL
}

func (c *bitdotcomConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		bitdotcomSymbol := fmt.Sprintf("%s-USDT", strings.ToUpper(s))
		symbolsList = append(symbolsList, bitdotcomSymbol)
	}
	return map[string]interface{}{
		"op":   "subscribe",
		"args": []string{fmt.Sprintf("ticker@%s", strings.Join(symbolsList, ","))},
	}, nil
}

func (c *bitdotcomConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Topic string `json:"topic"`
		Data  struct {
			Symbol string `json:"symbol"`
			Price  string `json:"last_price"`
			Volume string `json="volume"`
		} `json:"data"`
	}

	if err := json.Unmarshal(data, &msg); err != nil {
		return websocket.TickerEvent{}, err
	}

	price, _ := strconv.ParseFloat(msg.Data.Price, 64)
	volume, _ := strconv.ParseFloat(msg.Data.Volume, 64)

	// Extract base symbol (BTC-USDT -> BTC)
	parts := strings.Split(msg.Data.Symbol, "-")
	symbol := strings.ToUpper(parts[0])

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      price,
		BaseVolume: volume,
	}, nil
}

func (c *bitdotcomConfig) NeedsPing() bool {
	return false
}

func (c *bitdotcomConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *bitdotcomConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *bitdotcomConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// BitDotComWS is a WebSocket provider for Bit.com
type BitDotComWS struct {
	*BaseProvider
}

func NewBitDotComWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *BitDotComWS {
	config := &bitdotcomConfig{}
	return &BitDotComWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle Bit.com's connection
func (b *BitDotComWS) Connect(ctx context.Context) error {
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

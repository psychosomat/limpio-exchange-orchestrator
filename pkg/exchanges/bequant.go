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

const BequantBaseURL = "wss://api.bequant.io/ws"

// bequantConfig implements ExchangeConfig for Bequant
type bequantConfig struct{}

func (c *bequantConfig) GetName() string {
	return "Bequant"
}

func (c *bequantConfig) GetBaseURL() string {
	return BequantBaseURL
}

func (c *bequantConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		bequantSymbol := fmt.Sprintf("%sUSDT", strings.ToUpper(s))
		symbolsList = append(symbolsList, bequantSymbol)
	}
	return map[string]interface{}{
		"method": "SUBSCRIBE",
		"params": []string{fmt.Sprintf("ticker@%s", strings.Join(symbolsList, ","))},
		"id":     1,
	}, nil
}

func (c *bequantConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Stream string `json:"stream"`
		Data   struct {
			Symbol string `json:"s"`
			Price  string `json:"c"`
			Volume string `json:"v"`
		} `json:"data"`
	}

	if err := json.Unmarshal(data, &msg); err != nil {
		return websocket.TickerEvent{}, err
	}

	price, _ := strconv.ParseFloat(msg.Data.Price, 64)
	volume, _ := strconv.ParseFloat(msg.Data.Volume, 64)

	// Extract base symbol (BTCUSDT -> BTC)
	symbol := strings.TrimSuffix(msg.Data.Symbol, "USDT")

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      price,
		BaseVolume: volume,
	}, nil
}

func (c *bequantConfig) NeedsPing() bool {
	return false
}

func (c *bequantConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *bequantConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *bequantConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// BequantWS is a WebSocket provider for Bequant
type BequantWS struct {
	*BaseProvider
}

func NewBequantWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *BequantWS {
	config := &bequantConfig{}
	return &BequantWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle Bequant's connection
func (b *BequantWS) Connect(ctx context.Context) error {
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

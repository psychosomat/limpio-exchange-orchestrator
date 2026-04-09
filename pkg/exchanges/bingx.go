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

const BingXBaseURL = "wss://open-api-swap.bingx.com/real-time"

// bingxConfig implements ExchangeConfig for BingX
type bingxConfig struct{}

func (c *bingxConfig) GetName() string {
	return "BingX"
}

func (c *bingxConfig) GetBaseURL() string {
	return BingXBaseURL
}

func (c *bingxConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		bingxSymbol := fmt.Sprintf("%s-USDT", strings.ToUpper(s))
		symbolsList = append(symbolsList, bingxSymbol)
	}
	return map[string]interface{}{
		"method": "SUBSCRIBE",
		"params": []string{fmt.Sprintf("ticker@%s", strings.Join(symbolsList, ","))},
		"id":     1,
	}, nil
}

func (c *bingxConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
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

	// Extract base symbol (BTC-USDT -> BTC)
	parts := strings.Split(msg.Data.Symbol, "-")
	symbol := strings.ToUpper(parts[0])

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      price,
		BaseVolume: volume,
	}, nil
}

func (c *bingxConfig) NeedsPing() bool {
	return false
}

func (c *bingxConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *bingxConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *bingxConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// BingXWS is a WebSocket provider for BingX
type BingXWS struct {
	*BaseProvider
}

func NewBingXWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *BingXWS {
	config := &bingxConfig{}
	return &BingXWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle BingX's connection
func (b *BingXWS) Connect(ctx context.Context) error {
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

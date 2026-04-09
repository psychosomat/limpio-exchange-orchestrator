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

const BTSEBaseURL = "wss://ws.btse.com/ws/v2"

// btseConfig implements ExchangeConfig for BTSE
type btseConfig struct{}

func (c *btseConfig) GetName() string {
	return "BTSE"
}

func (c *btseConfig) GetBaseURL() string {
	return BTSEBaseURL
}

func (c *btseConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		btseSymbol := fmt.Sprintf("%s-USDT", strings.ToUpper(s))
		symbolsList = append(symbolsList, btseSymbol)
	}
	return map[string]interface{}{
		"op":   "subscribe",
		"args": []string{fmt.Sprintf("ticker@%s", strings.Join(symbolsList, ","))},
	}, nil
}

func (c *btseConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Topic string `json:"topic"`
		Data  struct {
			Symbol string `json:"symbol"`
			Price  string `json:"last"`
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

func (c *btseConfig) NeedsPing() bool {
	return false
}

func (c *btseConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *btseConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *btseConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// BTSEWS is a WebSocket provider for BTSE
type BTSEWS struct {
	*BaseProvider
}

func NewBTSEWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *BTSEWS {
	config := &btseConfig{}
	return &BTSEWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle BTSE's connection
func (b *BTSEWS) Connect(ctx context.Context) error {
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

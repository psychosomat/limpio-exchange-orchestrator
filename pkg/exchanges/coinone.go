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

const CoinoneBaseURL = "wss://api.coinone.co.kr/ws"

// coinoneConfig implements ExchangeConfig for Coinone
type coinoneConfig struct{}

func (c *coinoneConfig) GetName() string {
	return "Coinone"
}

func (c *coinoneConfig) GetBaseURL() string {
	return CoinoneBaseURL
}

func (c *coinoneConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		coinoneSymbol := fmt.Sprintf("%s-USDT", strings.ToUpper(s))
		symbolsList = append(symbolsList, coinoneSymbol)
	}
	return map[string]interface{}{
		"request_type": "subscribe",
		"channel":      "ticker",
		"symbols":      symbolsList,
	}, nil
}

func (c *coinoneConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Channel string `json:"channel"`
		Symbol  string `json:"symbol"`
		Price   string `json:"last_price"`
		Volume  string `json="volume"`
	}

	if err := json.Unmarshal(data, &msg); err != nil {
		return websocket.TickerEvent{}, err
	}

	price, _ := strconv.ParseFloat(msg.Price, 64)
	volume, _ := strconv.ParseFloat(msg.Volume, 64)

	// Extract base symbol (BTC-USDT -> BTC)
	parts := strings.Split(msg.Symbol, "-")
	symbol := strings.ToUpper(parts[0])

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      price,
		BaseVolume: volume,
	}, nil
}

func (c *coinoneConfig) NeedsPing() bool {
	return false
}

func (c *coinoneConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *coinoneConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *coinoneConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// CoinoneWS is a WebSocket provider for Coinone
type CoinoneWS struct {
	*BaseProvider
}

func NewCoinoneWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *CoinoneWS {
	config := &coinoneConfig{}
	return &CoinoneWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle Coinone's connection
func (c *CoinoneWS) Connect(ctx context.Context) error {
	c.Mu.Lock()
	defer c.Mu.Unlock()

	if c.Conn != nil {
		return nil
	}

	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, c.config.GetBaseURL(), nil)
	if err != nil {
		return err
	}

	c.Conn = conn
	c.LastConnectTime = time.Now()
	c.Done = make(chan struct{})
	c.DoneOnce = sync.Once{}

	if !c.ReadLoopRunning {
		go c.readLoop(ctx)
		c.ReadLoopRunning = true
	}

	return nil
}

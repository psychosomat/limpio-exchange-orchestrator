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

const CoincheckBaseURL = "wss://ws.coincheck.com"

// coincheckConfig implements ExchangeConfig for Coincheck
type coincheckConfig struct{}

func (c *coincheckConfig) GetName() string {
	return "Coincheck"
}

func (c *coincheckConfig) GetBaseURL() string {
	return CoincheckBaseURL
}

func (c *coincheckConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		coincheckSymbol := fmt.Sprintf("%s_jpy", strings.ToLower(s))
		symbolsList = append(symbolsList, coincheckSymbol)
	}
	return map[string]interface{}{
		"type":    "subscribe",
		"channel": "ticker",
		"symbols": symbolsList,
	}, nil
}

func (c *coincheckConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Type   string `json:"type"`
		Symbol string `json:"symbol"`
		Price  string `json:"last"`
		Volume string `json="volume"`
	}

	if err := json.Unmarshal(data, &msg); err != nil {
		return websocket.TickerEvent{}, err
	}

	price, _ := strconv.ParseFloat(msg.Price, 64)
	volume, _ := strconv.ParseFloat(msg.Volume, 64)

	// Extract base symbol (btc_jpy -> BTC)
	parts := strings.Split(msg.Symbol, "_")
	symbol := strings.ToUpper(parts[0])

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      price,
		BaseVolume: volume,
	}, nil
}

func (c *coincheckConfig) NeedsPing() bool {
	return false
}

func (c *coincheckConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *coincheckConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *coincheckConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// CoincheckWS is a WebSocket provider for Coincheck
type CoincheckWS struct {
	*BaseProvider
}

func NewCoincheckWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *CoincheckWS {
	config := &coincheckConfig{}
	return &CoincheckWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle Coincheck's connection
func (c *CoincheckWS) Connect(ctx context.Context) error {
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

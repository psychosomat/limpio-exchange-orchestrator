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

const CoinExBaseURL = "wss://ws.coinex.com/v1"

// coinexConfig implements ExchangeConfig for CoinEx
type coinexConfig struct{}

func (c *coinexConfig) GetName() string {
	return "CoinEx"
}

func (c *coinexConfig) GetBaseURL() string {
	return CoinExBaseURL
}

func (c *coinexConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		coinexSymbol := fmt.Sprintf("%sUSDT", strings.ToUpper(s))
		symbolsList = append(symbolsList, coinexSymbol)
	}
	return map[string]interface{}{
		"method": "state.subscribe",
		"params": symbolsList,
		"id":     1,
	}, nil
}

func (c *coinexConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Method string `json:"method"`
		Params []struct {
			Symbol string `json:"symbol"`
			Price  string `json:"last"`
			Volume string `json="volume"`
		} `json:"params"`
	}

	if err := json.Unmarshal(data, &msg); err != nil {
		return websocket.TickerEvent{}, err
	}

	if len(msg.Params) == 0 {
		return websocket.TickerEvent{}, nil
	}

	price, _ := strconv.ParseFloat(msg.Params[0].Price, 64)
	volume, _ := strconv.ParseFloat(msg.Params[0].Volume, 64)

	// Extract base symbol (BTCUSDT -> BTC)
	symbol := strings.TrimSuffix(msg.Params[0].Symbol, "USDT")

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      price,
		BaseVolume: volume,
	}, nil
}

func (c *coinexConfig) NeedsPing() bool {
	return false
}

func (c *coinexConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *coinexConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *coinexConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// CoinExWS is a WebSocket provider for CoinEx
type CoinExWS struct {
	*BaseProvider
}

func NewCoinExWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *CoinExWS {
	config := &coinexConfig{}
	return &CoinExWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle CoinEx's connection
func (c *CoinExWS) Connect(ctx context.Context) error {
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

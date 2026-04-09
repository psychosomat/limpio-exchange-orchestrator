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

const BiswapBaseURL = "wss://api.biswap.com/ws"

// biswapConfig implements ExchangeConfig for Biswap
type biswapConfig struct{}

func (c *biswapConfig) GetName() string {
	return "Biswap"
}

func (c *biswapConfig) GetBaseURL() string {
	return BiswapBaseURL
}

func (c *biswapConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		biswapSymbol := fmt.Sprintf("%s_USDT", strings.ToUpper(s))
		symbolsList = append(symbolsList, biswapSymbol)
	}
	return map[string]interface{}{
		"method":  "subscribe",
		"topic":   "ticker",
		"symbols": symbolsList,
	}, nil
}

func (c *biswapConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Method string `json:"method"`
		Topic  string `json:"topic"`
		Symbol string `json:"symbol"`
		Price  string `json:"last_price"`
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

func (c *biswapConfig) NeedsPing() bool {
	return false
}

func (c *biswapConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *biswapConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *biswapConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// BiswapWS is a WebSocket provider for Biswap
type BiswapWS struct {
	*BaseProvider
}

func NewBiswapWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *BiswapWS {
	config := &biswapConfig{}
	return &BiswapWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle Biswap's connection
func (b *BiswapWS) Connect(ctx context.Context) error {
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

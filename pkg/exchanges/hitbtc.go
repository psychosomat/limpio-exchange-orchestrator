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

const HitBTCBaseURL = "wss://api.hitbtc.com/api/3/ws/public"

// hitbtcConfig implements ExchangeConfig for HitBTC
type hitbtcConfig struct{}

func (c *hitbtcConfig) GetName() string {
	return "HitBTC"
}

func (c *hitbtcConfig) GetBaseURL() string {
	return HitBTCBaseURL
}

func (c *hitbtcConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		hitbtcSymbol := fmt.Sprintf("%sUSDT", strings.ToUpper(s))
		symbolsList = append(symbolsList, hitbtcSymbol)
	}
	return map[string]interface{}{
		"method": "subscribe",
		"ch":     "ticker",
		"params": map[string]interface{}{
			"symbols": symbolsList,
		},
		"id": 1,
	}, nil
}

func (c *hitbtcConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Method string `json:"method"`
		Params struct {
			Symbol string `json:"symbol"`
			Price  string `json:"last"`
			Volume string `json:"volume"`
		} `json:"params"`
	}

	if err := json.Unmarshal(data, &msg); err != nil {
		return websocket.TickerEvent{}, err
	}

	price, _ := strconv.ParseFloat(msg.Params.Price, 64)
	volume, _ := strconv.ParseFloat(msg.Params.Volume, 64)

	// Extract base symbol (BTCUSDT -> BTC)
	symbol := strings.TrimSuffix(msg.Params.Symbol, "USDT")

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      price,
		BaseVolume: volume,
	}, nil
}

func (c *hitbtcConfig) NeedsPing() bool {
	return false
}

func (c *hitbtcConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *hitbtcConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *hitbtcConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// HitBTCWS is a WebSocket provider for HitBTC
type HitBTCWS struct {
	*BaseProvider
}

func NewHitBTCWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *HitBTCWS {
	config := &hitbtcConfig{}
	return &HitBTCWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle HitBTC's connection
func (h *HitBTCWS) Connect(ctx context.Context) error {
	h.Mu.Lock()
	defer h.Mu.Unlock()

	if h.Conn != nil {
		return nil
	}

	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, h.config.GetBaseURL(), nil)
	if err != nil {
		return err
	}

	h.Conn = conn
	h.LastConnectTime = time.Now()
	h.Done = make(chan struct{})
	h.DoneOnce = sync.Once{}

	if !h.ReadLoopRunning {
		go h.readLoop(ctx)
		h.ReadLoopRunning = true
	}

	return nil
}

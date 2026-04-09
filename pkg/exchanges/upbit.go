package exchanges

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	gorilla "github.com/gorilla/websocket"
	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/websocket"
)

const UpbitBaseURL = "wss://api.upbit.com/websocket/v1"

// upbitConfig implements ExchangeConfig for Upbit
type upbitConfig struct{}

func (c *upbitConfig) GetName() string {
	return "Upbit"
}

func (c *upbitConfig) GetBaseURL() string {
	return UpbitBaseURL
}

func (c *upbitConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var tickets []map[string]string
	for _, s := range symbols {
		upbitSymbol := fmt.Sprintf("%s-USDT", strings.ToUpper(s))
		tickets = append(tickets, map[string]string{
			"ticket": fmt.Sprintf("ticker-%s", upbitSymbol),
		})
	}

	var types []map[string]string
	for _, s := range symbols {
		upbitSymbol := fmt.Sprintf("%s-USDT", strings.ToUpper(s))
		types = append(types, map[string]string{
			"type":    "ticker",
			"symbols": fmt.Sprintf("[\"%s\"]", upbitSymbol),
		})
	}

	return map[string]interface{}{
		"ticket": tickets[0],
		"type":   types,
	}, nil
}

func (c *upbitConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Code           string  `json:"code"`
		OpeningPrice   float64 `json:"opening_price"`
		TradePrice     float64 `json:"trade_price"`
		AccTradeVolume float64 `json:"acc_trade_volume_24h"`
	}

	if err := json.Unmarshal(data, &msg); err != nil {
		return websocket.TickerEvent{}, err
	}

	// Extract base symbol from code (KRW-BTC -> BTC)
	parts := strings.Split(msg.Code, "-")
	symbol := strings.ToUpper(parts[len(parts)-1])

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      msg.TradePrice,
		BaseVolume: msg.AccTradeVolume,
	}, nil
}

func (c *upbitConfig) NeedsPing() bool {
	return false
}

func (c *upbitConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *upbitConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *upbitConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// UpbitWS is a WebSocket provider for Upbit
type UpbitWS struct {
	*BaseProvider
}

func NewUpbitWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *UpbitWS {
	config := &upbitConfig{}
	return &UpbitWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle Upbit's connection
func (u *UpbitWS) Connect(ctx context.Context) error {
	u.Mu.Lock()
	defer u.Mu.Unlock()

	if u.Conn != nil {
		return nil
	}

	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, u.config.GetBaseURL(), nil)
	if err != nil {
		return err
	}

	u.Conn = conn
	u.LastConnectTime = time.Now()
	u.Done = make(chan struct{})
	u.DoneOnce = sync.Once{}

	if !u.ReadLoopRunning {
		go u.readLoop(ctx)
		u.ReadLoopRunning = true
	}

	return nil
}

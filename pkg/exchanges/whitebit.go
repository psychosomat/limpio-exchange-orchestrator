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

const WhiteBITBaseURL = "wss://api.whitebit.com/ws"

// whitebitConfig implements ExchangeConfig for WhiteBIT
type whitebitConfig struct{}

func (c *whitebitConfig) GetName() string {
	return "WhiteBIT"
}

func (c *whitebitConfig) GetBaseURL() string {
	return WhiteBITBaseURL
}

func (c *whitebitConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		whitebitSymbol := fmt.Sprintf("%s_USDT", strings.ToUpper(s))
		symbolsList = append(symbolsList, whitebitSymbol)
	}
	return map[string]interface{}{
		"method": "ticker.subscribe",
		"params": symbolsList,
		"id":     1,
	}, nil
}

func (c *whitebitConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Method string `json:"method"`
		Params []struct {
			Symbol string `json:"symbol"`
			Price  string `json:"last_price"`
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

	// Extract base symbol (BTC_USDT -> BTC)
	parts := strings.Split(msg.Params[0].Symbol, "_")
	symbol := strings.ToUpper(parts[0])

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      price,
		BaseVolume: volume,
	}, nil
}

func (c *whitebitConfig) NeedsPing() bool {
	return false
}

func (c *whitebitConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *whitebitConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *whitebitConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// WhiteBITWS is a WebSocket provider for WhiteBIT
type WhiteBITWS struct {
	*BaseProvider
}

func NewWhiteBITWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *WhiteBITWS {
	config := &whitebitConfig{}
	return &WhiteBITWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle WhiteBIT's connection
func (w *WhiteBITWS) Connect(ctx context.Context) error {
	w.Mu.Lock()
	defer w.Mu.Unlock()

	if w.Conn != nil {
		return nil
	}

	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, w.config.GetBaseURL(), nil)
	if err != nil {
		return err
	}

	w.Conn = conn
	w.LastConnectTime = time.Now()
	w.Done = make(chan struct{})
	w.DoneOnce = sync.Once{}

	if !w.ReadLoopRunning {
		go w.readLoop(ctx)
		w.ReadLoopRunning = true
	}

	return nil
}

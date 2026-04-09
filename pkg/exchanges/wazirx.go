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

const WazirXBaseURL = "wss://stream.wazirx.com/ws"

// wazirxConfig implements ExchangeConfig for WazirX
type wazirxConfig struct{}

func (c *wazirxConfig) GetName() string {
	return "WazirX"
}

func (c *wazirxConfig) GetBaseURL() string {
	return WazirXBaseURL
}

func (c *wazirxConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		wazirxSymbol := fmt.Sprintf("%sUSDT", strings.ToUpper(s))
		symbolsList = append(symbolsList, wazirxSymbol)
	}
	return map[string]interface{}{
		"event":   "subscribe",
		"streams": []string{fmt.Sprintf("ticker@%s", strings.Join(symbolsList, ","))},
	}, nil
}

func (c *wazirxConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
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

func (c *wazirxConfig) NeedsPing() bool {
	return false
}

func (c *wazirxConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *wazirxConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *wazirxConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// WazirXWS is a WebSocket provider for WazirX
type WazirXWS struct {
	*BaseProvider
}

func NewWazirXWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *WazirXWS {
	config := &wazirxConfig{}
	return &WazirXWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle WazirX's connection
func (w *WazirXWS) Connect(ctx context.Context) error {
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

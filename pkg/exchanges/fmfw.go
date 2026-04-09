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

const FMFWBaseURL = "wss://stream.fmfw.com"

// fmfwConfig implements ExchangeConfig for FMFW.io
type fmfwConfig struct{}

func (c *fmfwConfig) GetName() string {
	return "FMFW.io"
}

func (c *fmfwConfig) GetBaseURL() string {
	return FMFWBaseURL
}

func (c *fmfwConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		fmfwSymbol := fmt.Sprintf("%sUSDT", strings.ToUpper(s))
		symbolsList = append(symbolsList, fmfwSymbol)
	}
	return map[string]interface{}{
		"method": "SUBSCRIBE",
		"params": []string{fmt.Sprintf("ticker@%s", strings.Join(symbolsList, ","))},
		"id":     1,
	}, nil
}

func (c *fmfwConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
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

func (c *fmfwConfig) NeedsPing() bool {
	return false
}

func (c *fmfwConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *fmfwConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *fmfwConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// FMFWWS is a WebSocket provider for FMFW.io
type FMFWWS struct {
	*BaseProvider
}

func NewFMFWWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *FMFWWS {
	config := &fmfwConfig{}
	return &FMFWWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle FMFW.io's connection
func (f *FMFWWS) Connect(ctx context.Context) error {
	f.Mu.Lock()
	defer f.Mu.Unlock()

	if f.Conn != nil {
		return nil
	}

	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, f.config.GetBaseURL(), nil)
	if err != nil {
		return err
	}

	f.Conn = conn
	f.LastConnectTime = time.Now()
	f.Done = make(chan struct{})
	f.DoneOnce = sync.Once{}

	if !f.ReadLoopRunning {
		go f.readLoop(ctx)
		f.ReadLoopRunning = true
	}

	return nil
}

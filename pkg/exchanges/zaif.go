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

const ZaifBaseURL = "wss://ws.zaif.jp/ws/v1"

// zaifConfig implements ExchangeConfig for Zaif
type zaifConfig struct{}

func (c *zaifConfig) GetName() string {
	return "Zaif"
}

func (c *zaifConfig) GetBaseURL() string {
	return ZaifBaseURL
}

func (c *zaifConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		zaifSymbol := fmt.Sprintf("%s_jpy", strings.ToLower(s))
		symbolsList = append(symbolsList, zaifSymbol)
	}
	return map[string]interface{}{
		"command": "subscribe",
		"channel": "ticker",
		"symbols": symbolsList,
	}, nil
}

func (c *zaifConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Command string `json:"command"`
		Channel string `json:"channel"`
		Symbol  string `json:"symbol"`
		Price   string `json:"last"`
		Volume  string `json="volume"`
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

func (c *zaifConfig) NeedsPing() bool {
	return false
}

func (c *zaifConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *zaifConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *zaifConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// ZaifWS is a WebSocket provider for Zaif
type ZaifWS struct {
	*BaseProvider
}

func NewZaifWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *ZaifWS {
	config := &zaifConfig{}
	return &ZaifWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle Zaif's connection
func (z *ZaifWS) Connect(ctx context.Context) error {
	z.Mu.Lock()
	defer z.Mu.Unlock()

	if z.Conn != nil {
		return nil
	}

	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, z.config.GetBaseURL(), nil)
	if err != nil {
		return err
	}

	z.Conn = conn
	z.LastConnectTime = time.Now()
	z.Done = make(chan struct{})
	z.DoneOnce = sync.Once{}

	if !z.ReadLoopRunning {
		go z.readLoop(ctx)
		z.ReadLoopRunning = true
	}

	return nil
}

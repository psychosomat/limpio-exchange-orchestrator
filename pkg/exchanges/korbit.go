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

const KorbitBaseURL = "wss://api.korbit.co.kr/v1/ws"

// korbitConfig implements ExchangeConfig for Korbit
type korbitConfig struct{}

func (c *korbitConfig) GetName() string {
	return "Korbit"
}

func (c *korbitConfig) GetBaseURL() string {
	return KorbitBaseURL
}

func (c *korbitConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		korbitSymbol := fmt.Sprintf("%s_krw", strings.ToLower(s))
		symbolsList = append(symbolsList, korbitSymbol)
	}
	return map[string]interface{}{
		"event":   "subscribe",
		"channel": "ticker",
		"symbols": symbolsList,
	}, nil
}

func (c *korbitConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Event   string `json:"event"`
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

	// Extract base symbol (btc_krw -> BTC)
	parts := strings.Split(msg.Symbol, "_")
	symbol := strings.ToUpper(parts[0])

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      price,
		BaseVolume: volume,
	}, nil
}

func (c *korbitConfig) NeedsPing() bool {
	return false
}

func (c *korbitConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *korbitConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *korbitConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// KorbitWS is a WebSocket provider for Korbit
type KorbitWS struct {
	*BaseProvider
}

func NewKorbitWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *KorbitWS {
	config := &korbitConfig{}
	return &KorbitWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle Korbit's connection
func (k *KorbitWS) Connect(ctx context.Context) error {
	k.Mu.Lock()
	defer k.Mu.Unlock()

	if k.Conn != nil {
		return nil
	}

	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, k.config.GetBaseURL(), nil)
	if err != nil {
		return err
	}

	k.Conn = conn
	k.LastConnectTime = time.Now()
	k.Done = make(chan struct{})
	k.DoneOnce = sync.Once{}

	if !k.ReadLoopRunning {
		go k.readLoop(ctx)
		k.ReadLoopRunning = true
	}

	return nil
}

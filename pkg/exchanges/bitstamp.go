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

const BitstampBaseURL = "wss://ws.bitstamp.net"

// bitstampConfig implements ExchangeConfig for Bitstamp
type bitstampConfig struct{}

func (c *bitstampConfig) GetName() string {
	return "Bitstamp"
}

func (c *bitstampConfig) GetBaseURL() string {
	return BitstampBaseURL
}

func (c *bitstampConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var msgs []interface{}
	for _, s := range symbols {
		bitstampSymbol := fmt.Sprintf("%s_usd", strings.ToLower(s))
		msgs = append(msgs, map[string]interface{}{
			"event": "bts:subscribe",
			"data": map[string]string{
				"channel": fmt.Sprintf("live_ticker_%s", bitstampSymbol),
			},
		})
	}
	return msgs, nil
}

func (c *bitstampConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Event string `json:"event"`
		Data  struct {
			Channel string `json:"channel"`
			Data    struct {
				Price  string `json:"last"`
				Volume string `json:"volume"`
			} `json:"data"`
		} `json:"data"`
	}

	if err := json.Unmarshal(data, &msg); err != nil {
		return websocket.TickerEvent{}, err
	}

	price, _ := strconv.ParseFloat(msg.Data.Data.Price, 64)
	volume, _ := strconv.ParseFloat(msg.Data.Data.Volume, 64)

	// Extract symbol from channel (live_ticker_btc_usd -> BTC)
	channel := strings.TrimPrefix(msg.Data.Channel, "live_ticker_")
	parts := strings.Split(channel, "_")
	symbol := strings.ToUpper(parts[0])

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      price,
		BaseVolume: volume,
	}, nil
}

func (c *bitstampConfig) NeedsPing() bool {
	return false
}

func (c *bitstampConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *bitstampConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *bitstampConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// BitstampWS is a WebSocket provider for Bitstamp
type BitstampWS struct {
	*BaseProvider
}

func NewBitstampWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *BitstampWS {
	config := &bitstampConfig{}
	return &BitstampWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle Bitstamp's connection
func (b *BitstampWS) Connect(ctx context.Context) error {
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

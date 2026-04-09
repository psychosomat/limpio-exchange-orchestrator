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

const ZBBaseURL = "wss://api.zb.com/ws"

// zbConfig implements ExchangeConfig for ZB.com
type zbConfig struct{}

func (c *zbConfig) GetName() string {
	return "ZB.com"
}

func (c *zbConfig) GetBaseURL() string {
	return ZBBaseURL
}

func (c *zbConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		zbSymbol := fmt.Sprintf("%s_usdt", strings.ToLower(s))
		symbolsList = append(symbolsList, zbSymbol)
	}
	return map[string]interface{}{
		"event":   "addChannel",
		"channel": strings.Join(symbolsList, ","),
	}, nil
}

func (c *zbConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Channel string `json:"channel"`
		Symbol  string `json:"symbol"`
		Price   string `json:"ticker_price"`
		Volume  string `json="ticker_volume"`
	}

	if err := json.Unmarshal(data, &msg); err != nil {
		return websocket.TickerEvent{}, err
	}

	price, _ := strconv.ParseFloat(msg.Price, 64)
	volume, _ := strconv.ParseFloat(msg.Volume, 64)

	// Extract base symbol (btc_usdt -> BTC)
	parts := strings.Split(msg.Symbol, "_")
	symbol := strings.ToUpper(parts[0])

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      price,
		BaseVolume: volume,
	}, nil
}

func (c *zbConfig) NeedsPing() bool {
	return true
}

func (c *zbConfig) GetPingInterval() time.Duration {
	return 30 * time.Second
}

func (c *zbConfig) BuildPingMessage() interface{} {
	return map[string]interface{}{"event": "ping"}
}

func (c *zbConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// ZBWS is a WebSocket provider for ZB.com
type ZBWS struct {
	*BaseProvider
}

func NewZBWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *ZBWS {
	config := &zbConfig{}
	return &ZBWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// readLoop overrides base to handle ZB.com's ping
func (z *ZBWS) readLoop(ctx context.Context) {
	defer func() {
		z.Mu.Lock()
		z.ReadLoopRunning = false
		z.Mu.Unlock()
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case <-z.Done:
			return
		default:
			z.Mu.Lock()
			conn := z.Conn
			z.Mu.Unlock()

			if conn == nil {
				time.Sleep(time.Second)
				continue
			}

			_, message, err := conn.ReadMessage()
			if err != nil {
				z.Logger.Error("ZB.com read error: %v", err)
				z.handleDisconnect()
				continue
			}

			event, err := z.config.ParseTickerMessage(message)
			if err != nil {
				z.Logger.Error("ZB.com parse error: %v", err)
				continue
			}

			z.Mu.Lock()
			subscribed := z.Subs[event.Symbol]
			if !subscribed {
				for subSym := range z.Subs {
					if strings.HasPrefix(strings.ToUpper(event.Symbol), strings.ToUpper(subSym)) {
						subscribed = true
						break
					}
				}
			}
			z.Mu.Unlock()

			if subscribed {
				event.Source = z.config.GetName()
				z.Bus.Send(ctx, event)
			}
		}
	}
}

// Connect overrides base to start custom readLoop
func (z *ZBWS) Connect(ctx context.Context) error {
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

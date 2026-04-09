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

const ViteXBaseURL = "wss://api.vitex.io/vite"

// vitexConfig implements ExchangeConfig for ViteX
type vitexConfig struct{}

func (c *vitexConfig) GetName() string {
	return "ViteX"
}

func (c *vitexConfig) GetBaseURL() string {
	return ViteXBaseURL
}

func (c *vitexConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		vitexSymbol := fmt.Sprintf("%s-000", strings.ToUpper(s))
		symbolsList = append(symbolsList, vitexSymbol)
	}
	return map[string]interface{}{
		"action":  "subscribe",
		"topic":   "ticker",
		"symbols": symbolsList,
	}, nil
}

func (c *vitexConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Action string `json:"action"`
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

	// Extract base symbol (BTC-000 -> BTC)
	parts := strings.Split(msg.Symbol, "-")
	symbol := strings.ToUpper(parts[0])

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      price,
		BaseVolume: volume,
	}, nil
}

func (c *vitexConfig) NeedsPing() bool {
	return true
}

func (c *vitexConfig) GetPingInterval() time.Duration {
	return 30 * time.Second
}

func (c *vitexConfig) BuildPingMessage() interface{} {
	return map[string]interface{}{"action": "ping"}
}

func (c *vitexConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// ViteXWS is a WebSocket provider for ViteX
type ViteXWS struct {
	*BaseProvider
}

func NewViteXWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *ViteXWS {
	config := &vitexConfig{}
	return &ViteXWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// readLoop overrides base to handle ViteX's ping
func (v *ViteXWS) readLoop(ctx context.Context) {
	defer func() {
		v.Mu.Lock()
		v.ReadLoopRunning = false
		v.Mu.Unlock()
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case <-v.Done:
			return
		default:
			v.Mu.Lock()
			conn := v.Conn
			v.Mu.Unlock()

			if conn == nil {
				time.Sleep(time.Second)
				continue
			}

			_, message, err := conn.ReadMessage()
			if err != nil {
				v.Logger.Error("ViteX read error: %v", err)
				v.handleDisconnect()
				continue
			}

			event, err := v.config.ParseTickerMessage(message)
			if err != nil {
				v.Logger.Error("ViteX parse error: %v", err)
				continue
			}

			v.Mu.Lock()
			subscribed := v.Subs[event.Symbol]
			if !subscribed {
				for subSym := range v.Subs {
					if strings.HasPrefix(strings.ToUpper(event.Symbol), strings.ToUpper(subSym)) {
						subscribed = true
						break
					}
				}
			}
			v.Mu.Unlock()

			if subscribed {
				event.Source = v.config.GetName()
				v.Bus.Send(ctx, event)
			}
		}
	}
}

// Connect overrides base to start custom readLoop
func (v *ViteXWS) Connect(ctx context.Context) error {
	v.Mu.Lock()
	defer v.Mu.Unlock()

	if v.Conn != nil {
		return nil
	}

	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, v.config.GetBaseURL(), nil)
	if err != nil {
		return err
	}

	v.Conn = conn
	v.LastConnectTime = time.Now()
	v.Done = make(chan struct{})
	v.DoneOnce = sync.Once{}

	if !v.ReadLoopRunning {
		go v.readLoop(ctx)
		v.ReadLoopRunning = true
	}

	return nil
}

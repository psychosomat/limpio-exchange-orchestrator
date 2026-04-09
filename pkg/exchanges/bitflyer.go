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

const BitflyerBaseURL = "wss://ws.lightning.bitflyer.com/v1"

// bitflyerConfig implements ExchangeConfig for bitFlyer
type bitflyerConfig struct{}

func (c *bitflyerConfig) GetName() string {
	return "bitFlyer"
}

func (c *bitflyerConfig) GetBaseURL() string {
	return BitflyerBaseURL
}

func (c *bitflyerConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var msgs []interface{}
	for _, s := range symbols {
		channel := fmt.Sprintf("lightning_ticker_%s_USD", strings.ToUpper(s))
		msgs = append(msgs, map[string]interface{}{
			"method": "subscribe",
			"params": map[string]string{
				"channel": channel,
			},
		})
	}
	return msgs, nil
}

func (c *bitflyerConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Method string `json:"method"`
		Params struct {
			Channel string `json:"channel"`
			Message struct {
				ProductCode string  `json:"product_code"`
				Price       float64 `json:"ltp"`
				Volume      float64 `json:"volume"`
			} `json:"message"`
		} `json:"params"`
	}

	if err := json.Unmarshal(data, &msg); err != nil {
		return websocket.TickerEvent{}, err
	}

	// Extract base symbol from product code (BTC_USD -> BTC)
	parts := strings.Split(msg.Params.Message.ProductCode, "_")
	symbol := strings.ToUpper(parts[0])

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      msg.Params.Message.Price,
		BaseVolume: msg.Params.Message.Volume,
	}, nil
}

func (c *bitflyerConfig) NeedsPing() bool {
	return false
}

func (c *bitflyerConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *bitflyerConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *bitflyerConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// BitflyerWS is a WebSocket provider for bitFlyer
type BitflyerWS struct {
	*BaseProvider
}

func NewBitflyerWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *BitflyerWS {
	config := &bitflyerConfig{}
	return &BitflyerWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// readLoop overrides base to handle bitFlyer's JSON-RPC format
func (b *BitflyerWS) readLoop(ctx context.Context) {
	defer func() {
		b.Mu.Lock()
		b.ReadLoopRunning = false
		b.Mu.Unlock()
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case <-b.Done:
			return
		default:
			b.Mu.Lock()
			conn := b.Conn
			b.Mu.Unlock()

			if conn == nil {
				time.Sleep(time.Second)
				continue
			}

			_, message, err := conn.ReadMessage()
			if err != nil {
				b.Logger.Error("bitFlyer read error: %v", err)
				b.handleDisconnect()
				continue
			}

			event, err := b.config.ParseTickerMessage(message)
			if err != nil {
				b.Logger.Error("bitFlyer parse error: %v", err)
				continue
			}

			b.Mu.Lock()
			subscribed := b.Subs[event.Symbol]
			if !subscribed {
				for subSym := range b.Subs {
					if strings.HasPrefix(strings.ToUpper(event.Symbol), strings.ToUpper(subSym)) {
						subscribed = true
						break
					}
				}
			}
			b.Mu.Unlock()

			if subscribed {
				event.Source = b.config.GetName()
				b.Bus.Send(ctx, event)
			}
		}
	}
}

// Connect overrides base to start custom readLoop
func (b *BitflyerWS) Connect(ctx context.Context) error {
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

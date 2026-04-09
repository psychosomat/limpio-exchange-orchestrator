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

const BithumbBaseURL = "wss://global-api.bithumb.pro/message/realtime"

// bithumbConfig implements ExchangeConfig for Bithumb
type bithumbConfig struct{}

func (c *bithumbConfig) GetName() string {
	return "Bithumb"
}

func (c *bithumbConfig) GetBaseURL() string {
	return BithumbBaseURL
}

func (c *bithumbConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var topics []string
	for _, s := range symbols {
		bithumbSymbol := fmt.Sprintf("%s-USDT", strings.ToUpper(s))
		topics = append(topics, fmt.Sprintf("ticker:%s", bithumbSymbol))
	}
	return map[string]interface{}{
		"cmd":   "sub",
		"topic": topics,
	}, nil
}

func (c *bithumbConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Code string `json:"code"`
		Msg  string `json:"msg"`
		Data struct {
			Symbol string `json:"symbol"`
			Price  string `json:"c"`
			Volume string `json:"v"`
		} `json:"data"`
	}

	if err := json.Unmarshal(data, &msg); err != nil {
		return websocket.TickerEvent{}, err
	}

	price, _ := strconv.ParseFloat(msg.Data.Price, 64)
	volume, _ := strconv.ParseFloat(msg.Data.Volume, 64)

	// Extract base symbol (BTC-USDT -> BTC)
	parts := strings.Split(msg.Data.Symbol, "-")
	symbol := strings.ToUpper(parts[0])

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      price,
		BaseVolume: volume,
	}, nil
}

func (c *bithumbConfig) NeedsPing() bool {
	return true
}

func (c *bithumbConfig) GetPingInterval() time.Duration {
	return 30 * time.Second
}

func (c *bithumbConfig) BuildPingMessage() interface{} {
	return map[string]string{"cmd": "ping"}
}

func (c *bithumbConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// BithumbWS is a WebSocket provider for Bithumb
type BithumbWS struct {
	*BaseProvider
}

func NewBithumbWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *BithumbWS {
	config := &bithumbConfig{}
	return &BithumbWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// readLoop overrides base to handle Bithumb's ping/pong
func (b *BithumbWS) readLoop(ctx context.Context) {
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
				b.Logger.Error("Bithumb read error: %v", err)
				b.handleDisconnect()
				continue
			}

			// Handle pong response
			var pong struct {
				Code string `json:"code"`
				Msg  string `json:"msg"`
			}
			if err := json.Unmarshal(message, &pong); err == nil && pong.Msg == "pong" {
				continue
			}

			event, err := b.config.ParseTickerMessage(message)
			if err != nil {
				b.Logger.Error("Bithumb parse error: %v", err)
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
func (b *BithumbWS) Connect(ctx context.Context) error {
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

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

const BitmartBaseURL = "wss://ws-manager-compress.bitmart.com/api/v1"

// bitmartConfig implements ExchangeConfig for BitMart
type bitmartConfig struct{}

func (c *bitmartConfig) GetName() string {
	return "BitMart"
}

func (c *bitmartConfig) GetBaseURL() string {
	return BitmartBaseURL
}

func (c *bitmartConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		bitmartSymbol := fmt.Sprintf("%s_USDT", strings.ToUpper(s))
		symbolsList = append(symbolsList, bitmartSymbol)
	}
	return map[string]interface{}{
		"op": "subscribe",
		"args": []map[string]string{
			{"channel": "ticker", "symbols": strings.Join(symbolsList, ",")},
		},
	}, nil
}

func (c *bitmartConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Table string `json:"table"`
		Data  []struct {
			Symbol string `json:"symbol"`
			Price  string `json:"last_price"`
			Volume string `json:"volume_24h"`
		} `json:"data"`
	}

	if err := json.Unmarshal(data, &msg); err != nil {
		return websocket.TickerEvent{}, err
	}

	if len(msg.Data) == 0 {
		return websocket.TickerEvent{}, nil
	}

	price, _ := strconv.ParseFloat(msg.Data[0].Price, 64)
	volume, _ := strconv.ParseFloat(msg.Data[0].Volume, 64)

	// Extract base symbol (BTC_USDT -> BTC)
	parts := strings.Split(msg.Data[0].Symbol, "_")
	symbol := strings.ToUpper(parts[0])

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      price,
		BaseVolume: volume,
	}, nil
}

func (c *bitmartConfig) NeedsPing() bool {
	return true
}

func (c *bitmartConfig) GetPingInterval() time.Duration {
	return 30 * time.Second
}

func (c *bitmartConfig) BuildPingMessage() interface{} {
	return map[string]interface{}{"op": "ping"}
}

func (c *bitmartConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// BitMartWS is a WebSocket provider for BitMart
type BitMartWS struct {
	*BaseProvider
}

func NewBitMartWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *BitMartWS {
	config := &bitmartConfig{}
	return &BitMartWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// readLoop overrides base to handle BitMart's ping
func (b *BitMartWS) readLoop(ctx context.Context) {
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
				b.Logger.Error("BitMart read error: %v", err)
				b.handleDisconnect()
				continue
			}

			event, err := b.config.ParseTickerMessage(message)
			if err != nil {
				b.Logger.Error("BitMart parse error: %v", err)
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
func (b *BitMartWS) Connect(ctx context.Context) error {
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

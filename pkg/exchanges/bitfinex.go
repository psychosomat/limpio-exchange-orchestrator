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

const BitfinexBaseURL = "wss://api-pub.bitfinex.com/ws/2"

// bitfinexConfig implements ExchangeConfig for Bitfinex
type bitfinexConfig struct{}

func (c *bitfinexConfig) GetName() string {
	return "Bitfinex"
}

func (c *bitfinexConfig) GetBaseURL() string {
	return BitfinexBaseURL
}

func (c *bitfinexConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var msgs []interface{}
	for _, s := range symbols {
		bitfinexSymbol := fmt.Sprintf("t%sUSD", strings.ToUpper(s))
		msgs = append(msgs, map[string]interface{}{
			"event":   "subscribe",
			"channel": "ticker",
			"symbol":  bitfinexSymbol,
		})
	}
	return msgs, nil
}

func (c *bitfinexConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	// Bitfinex sends array-based messages: [CHANNEL_ID, [BID, BID_SIZE, ASK, ASK_SIZE, DAILY_CHANGE, DAILY_CHANGE_PERC, LAST_PRICE, VOLUME, HIGH, LOW]]
	var msg []interface{}
	if err := json.Unmarshal(data, &msg); err != nil {
		return websocket.TickerEvent{}, err
	}

	if len(msg) < 2 {
		return websocket.TickerEvent{}, nil
	}

	ticker, ok := msg[1].([]interface{})
	if !ok || len(ticker) < 9 {
		return websocket.TickerEvent{}, nil
	}

	price, _ := strconv.ParseFloat(fmt.Sprintf("%v", ticker[6]), 64)
	volume, _ := strconv.ParseFloat(fmt.Sprintf("%v", ticker[7]), 64)

	// Extract symbol from channel info if available
	// For now, we'll parse it from the message format
	return websocket.TickerEvent{
		Price:      price,
		BaseVolume: volume,
	}, nil
}

func (c *bitfinexConfig) NeedsPing() bool {
	return false
}

func (c *bitfinexConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *bitfinexConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *bitfinexConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// BitfinexWS is a WebSocket provider for Bitfinex
type BitfinexWS struct {
	*BaseProvider
	channelMap map[int]string // Maps channel ID to symbol
}

func NewBitfinexWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *BitfinexWS {
	config := &bitfinexConfig{}
	return &BitfinexWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
		channelMap:   make(map[int]string),
	}
}

// readLoop overrides base to handle Bitfinex's array-based messages
func (b *BitfinexWS) readLoop(ctx context.Context) {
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
				b.Logger.Error("Bitfinex read error: %v", err)
				b.handleDisconnect()
				continue
			}

			var msg []interface{}
			if err := json.Unmarshal(message, &msg); err != nil {
				continue
			}

			// Handle subscription confirmation
			if len(msg) > 0 {
				if event, ok := msg[0].(string); ok && event == "event" {
					if len(msg) > 3 && msg[1] == "subscribed" {
						// Store channel mapping
						if chanInfo, ok := msg[3].(map[string]interface{}); ok {
							if chanID, ok := chanInfo["chanId"].(float64); ok {
								if symbol, ok := chanInfo["symbol"].(string); ok {
									b.channelMap[int(chanID)] = symbol
								}
							}
						}
					}
					continue
				}
			}

			// Handle ticker update
			if len(msg) >= 2 {
				if chanID, ok := msg[0].(float64); ok {
					symbol := b.channelMap[int(chanID)]
					if symbol == "" {
						continue
					}

					ticker, ok := msg[1].([]interface{})
					if !ok || len(ticker) < 9 {
						continue
					}

					price, _ := strconv.ParseFloat(fmt.Sprintf("%v", ticker[6]), 64)
					volume, _ := strconv.ParseFloat(fmt.Sprintf("%v", ticker[7]), 64)

					// Extract base symbol (tBTCUSD -> BTC)
					symbol = strings.TrimPrefix(symbol, "t")
					symbol = strings.TrimSuffix(symbol, "USD")
					symbol = strings.ToUpper(symbol)

					b.Mu.Lock()
					subscribed := b.Subs[symbol]
					if !subscribed {
						for subSym := range b.Subs {
							if strings.HasPrefix(strings.ToUpper(symbol), strings.ToUpper(subSym)) {
								subscribed = true
								break
							}
						}
					}
					b.Mu.Unlock()

					if subscribed {
						b.Bus.Send(ctx, websocket.TickerEvent{
							Symbol:     symbol,
							Source:     "Bitfinex",
							Price:      price,
							BaseVolume: volume,
						})
					}
				}
			}
		}
	}
}

// Connect overrides base to start custom readLoop
func (b *BitfinexWS) Connect(ctx context.Context) error {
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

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

const PoloniexBaseURL = "wss://api2.poloniex.com"

// poloniexConfig implements ExchangeConfig for Poloniex
type poloniexConfig struct{}

func (c *poloniexConfig) GetName() string {
	return "Poloniex"
}

func (c *poloniexConfig) GetBaseURL() string {
	return PoloniexBaseURL
}

func (c *poloniexConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		poloniexSymbol := fmt.Sprintf("%s_USDT", strings.ToUpper(s))
		symbolsList = append(symbolsList, poloniexSymbol)
	}
	return map[string]interface{}{
		"event":   "subscribe",
		"channel": "ticker",
		"symbols": symbolsList,
	}, nil
}

func (c *poloniexConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg []interface{}
	if err := json.Unmarshal(data, &msg); err != nil {
		return websocket.TickerEvent{}, err
	}

	if len(msg) < 2 {
		return websocket.TickerEvent{}, nil
	}

	ticker, ok := msg[1].([]interface{})
	if !ok || len(ticker) < 3 {
		return websocket.TickerEvent{}, nil
	}

	price, _ := strconv.ParseFloat(fmt.Sprintf("%v", ticker[1]), 64)
	volume, _ := strconv.ParseFloat(fmt.Sprintf("%v", ticker[2]), 64)

	symbolStr, ok := msg[0].(string)
	if !ok {
		return websocket.TickerEvent{}, nil
	}

	// Extract base symbol (BTC_USDT -> BTC)
	parts := strings.Split(symbolStr, "_")
	symbol := strings.ToUpper(parts[0])

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      price,
		BaseVolume: volume,
	}, nil
}

func (c *poloniexConfig) NeedsPing() bool {
	return true
}

func (c *poloniexConfig) GetPingInterval() time.Duration {
	return 10 * time.Second
}

func (c *poloniexConfig) BuildPingMessage() interface{} {
	return map[string]interface{}{"event": "ping"}
}

func (c *poloniexConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// PoloniexWS is a WebSocket provider for Poloniex
type PoloniexWS struct {
	*BaseProvider
}

func NewPoloniexWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *PoloniexWS {
	config := &poloniexConfig{}
	return &PoloniexWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// readLoop overrides base to handle Poloniex's ping
func (p *PoloniexWS) readLoop(ctx context.Context) {
	defer func() {
		p.Mu.Lock()
		p.ReadLoopRunning = false
		p.Mu.Unlock()
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case <-p.Done:
			return
		default:
			p.Mu.Lock()
			conn := p.Conn
			p.Mu.Unlock()

			if conn == nil {
				time.Sleep(time.Second)
				continue
			}

			_, message, err := conn.ReadMessage()
			if err != nil {
				p.Logger.Error("Poloniex read error: %v", err)
				p.handleDisconnect()
				continue
			}

			event, err := p.config.ParseTickerMessage(message)
			if err != nil {
				p.Logger.Error("Poloniex parse error: %v", err)
				continue
			}

			p.Mu.Lock()
			subscribed := p.Subs[event.Symbol]
			if !subscribed {
				for subSym := range p.Subs {
					if strings.HasPrefix(strings.ToUpper(event.Symbol), strings.ToUpper(subSym)) {
						subscribed = true
						break
					}
				}
			}
			p.Mu.Unlock()

			if subscribed {
				event.Source = p.config.GetName()
				p.Bus.Send(ctx, event)
			}
		}
	}
}

// Connect overrides base to start custom readLoop
func (p *PoloniexWS) Connect(ctx context.Context) error {
	p.Mu.Lock()
	defer p.Mu.Unlock()

	if p.Conn != nil {
		return nil
	}

	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, p.config.GetBaseURL(), nil)
	if err != nil {
		return err
	}

	p.Conn = conn
	p.LastConnectTime = time.Now()
	p.Done = make(chan struct{})
	p.DoneOnce = sync.Once{}

	if !p.ReadLoopRunning {
		go p.readLoop(ctx)
		p.ReadLoopRunning = true
	}

	return nil
}

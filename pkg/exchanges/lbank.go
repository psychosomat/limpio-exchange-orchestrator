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

const LBankBaseURL = "wss://api.lbkex.com/ws/v2"

// lbankConfig implements ExchangeConfig for LBank
type lbankConfig struct{}

func (c *lbankConfig) GetName() string {
	return "LBank"
}

func (c *lbankConfig) GetBaseURL() string {
	return LBankBaseURL
}

func (c *lbankConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		lbankSymbol := fmt.Sprintf("%s_usdt", strings.ToLower(s))
		symbolsList = append(symbolsList, lbankSymbol)
	}
	return map[string]interface{}{
		"action": "subscribe",
		"topic":  "ticker",
		"symbol": symbolsList,
	}, nil
}

func (c *lbankConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Action string `json:"action"`
		Topic  string `json:"topic"`
		Data   struct {
			Symbol string `json:"symbol"`
			Price  string `json:"ticker_price"`
			Volume string `json="ticker_volume"`
		} `json:"data"`
	}

	if err := json.Unmarshal(data, &msg); err != nil {
		return websocket.TickerEvent{}, err
	}

	price, _ := strconv.ParseFloat(msg.Data.Price, 64)
	volume, _ := strconv.ParseFloat(msg.Data.Volume, 64)

	// Extract base symbol (btc_usdt -> BTC)
	parts := strings.Split(msg.Data.Symbol, "_")
	symbol := strings.ToUpper(parts[0])

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      price,
		BaseVolume: volume,
	}, nil
}

func (c *lbankConfig) NeedsPing() bool {
	return true
}

func (c *lbankConfig) GetPingInterval() time.Duration {
	return 30 * time.Second
}

func (c *lbankConfig) BuildPingMessage() interface{} {
	return map[string]interface{}{"action": "ping"}
}

func (c *lbankConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// LBankWS is a WebSocket provider for LBank
type LBankWS struct {
	*BaseProvider
}

func NewLBankWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *LBankWS {
	config := &lbankConfig{}
	return &LBankWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// readLoop overrides base to handle LBank's ping
func (l *LBankWS) readLoop(ctx context.Context) {
	defer func() {
		l.Mu.Lock()
		l.ReadLoopRunning = false
		l.Mu.Unlock()
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case <-l.Done:
			return
		default:
			l.Mu.Lock()
			conn := l.Conn
			l.Mu.Unlock()

			if conn == nil {
				time.Sleep(time.Second)
				continue
			}

			_, message, err := conn.ReadMessage()
			if err != nil {
				l.Logger.Error("LBank read error: %v", err)
				l.handleDisconnect()
				continue
			}

			event, err := l.config.ParseTickerMessage(message)
			if err != nil {
				l.Logger.Error("LBank parse error: %v", err)
				continue
			}

			l.Mu.Lock()
			subscribed := l.Subs[event.Symbol]
			if !subscribed {
				for subSym := range l.Subs {
					if strings.HasPrefix(strings.ToUpper(event.Symbol), strings.ToUpper(subSym)) {
						subscribed = true
						break
					}
				}
			}
			l.Mu.Unlock()

			if subscribed {
				event.Source = l.config.GetName()
				l.Bus.Send(ctx, event)
			}
		}
	}
}

// Connect overrides base to start custom readLoop
func (l *LBankWS) Connect(ctx context.Context) error {
	l.Mu.Lock()
	defer l.Mu.Unlock()

	if l.Conn != nil {
		return nil
	}

	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, l.config.GetBaseURL(), nil)
	if err != nil {
		return err
	}

	l.Conn = conn
	l.LastConnectTime = time.Now()
	l.Done = make(chan struct{})
	l.DoneOnce = sync.Once{}

	if !l.ReadLoopRunning {
		go l.readLoop(ctx)
		l.ReadLoopRunning = true
	}

	return nil
}

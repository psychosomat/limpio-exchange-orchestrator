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

const CoinDCXBaseURL = "wss://stream.coindcx.com"

// coindcxConfig implements ExchangeConfig for CoinDCX
type coindcxConfig struct{}

func (c *coindcxConfig) GetName() string {
	return "CoinDCX"
}

func (c *coindcxConfig) GetBaseURL() string {
	return CoinDCXBaseURL
}

func (c *coindcxConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		coindcxSymbol := fmt.Sprintf("%s-USDT", strings.ToUpper(s))
		symbolsList = append(symbolsList, coindcxSymbol)
	}
	return map[string]interface{}{
		"channel": "ticker",
		"market":  symbolsList,
	}, nil
}

func (c *coindcxConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Channel string `json:"channel"`
		Data    struct {
			Market string `json:"market"`
			Price  string `json:"last_price"`
			Volume string `json="volume"`
		} `json:"data"`
	}

	if err := json.Unmarshal(data, &msg); err != nil {
		return websocket.TickerEvent{}, err
	}

	price, _ := strconv.ParseFloat(msg.Data.Price, 64)
	volume, _ := strconv.ParseFloat(msg.Data.Volume, 64)

	// Extract base symbol (BTC-USDT -> BTC)
	parts := strings.Split(msg.Data.Market, "-")
	symbol := strings.ToUpper(parts[0])

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      price,
		BaseVolume: volume,
	}, nil
}

func (c *coindcxConfig) NeedsPing() bool {
	return true
}

func (c *coindcxConfig) GetPingInterval() time.Duration {
	return 30 * time.Second
}

func (c *coindcxConfig) BuildPingMessage() interface{} {
	return map[string]interface{}{"channel": "ping"}
}

func (c *coindcxConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// CoinDCXWS is a WebSocket provider for CoinDCX
type CoinDCXWS struct {
	*BaseProvider
}

func NewCoinDCXWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *CoinDCXWS {
	config := &coindcxConfig{}
	return &CoinDCXWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// readLoop overrides base to handle CoinDCX's ping
func (c *CoinDCXWS) readLoop(ctx context.Context) {
	defer func() {
		c.Mu.Lock()
		c.ReadLoopRunning = false
		c.Mu.Unlock()
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case <-c.Done:
			return
		default:
			c.Mu.Lock()
			conn := c.Conn
			c.Mu.Unlock()

			if conn == nil {
				time.Sleep(time.Second)
				continue
			}

			_, message, err := conn.ReadMessage()
			if err != nil {
				c.Logger.Error("CoinDCX read error: %v", err)
				c.handleDisconnect()
				continue
			}

			event, err := c.config.ParseTickerMessage(message)
			if err != nil {
				c.Logger.Error("CoinDCX parse error: %v", err)
				continue
			}

			c.Mu.Lock()
			subscribed := c.Subs[event.Symbol]
			if !subscribed {
				for subSym := range c.Subs {
					if strings.HasPrefix(strings.ToUpper(event.Symbol), strings.ToUpper(subSym)) {
						subscribed = true
						break
					}
				}
			}
			c.Mu.Unlock()

			if subscribed {
				event.Source = c.config.GetName()
				c.Bus.Send(ctx, event)
			}
		}
	}
}

// Connect overrides base to start custom readLoop
func (c *CoinDCXWS) Connect(ctx context.Context) error {
	c.Mu.Lock()
	defer c.Mu.Unlock()

	if c.Conn != nil {
		return nil
	}

	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, c.config.GetBaseURL(), nil)
	if err != nil {
		return err
	}

	c.Conn = conn
	c.LastConnectTime = time.Now()
	c.Done = make(chan struct{})
	c.DoneOnce = sync.Once{}

	if !c.ReadLoopRunning {
		go c.readLoop(ctx)
		c.ReadLoopRunning = true
	}

	return nil
}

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

const AscendExBaseURL = "wss://ascendex.com/api/pro/v1/stream"

// ascendexConfig implements ExchangeConfig for AscendEX
type ascendexConfig struct{}

func (c *ascendexConfig) GetName() string {
	return "AscendEX"
}

func (c *ascendexConfig) GetBaseURL() string {
	return AscendExBaseURL
}

func (c *ascendexConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		ascendexSymbol := fmt.Sprintf("%s/USDT", strings.ToUpper(s))
		symbolsList = append(symbolsList, ascendexSymbol)
	}
	return map[string]interface{}{
		"op": "sub",
		"ch": fmt.Sprintf("ticker:%s", strings.Join(symbolsList, ",")),
	}, nil
}

func (c *ascendexConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		M    string `json:"m"`
		S    string `json:"s"`
		Data struct {
			Symbol string `json:"s"`
			Price  string `json:"c"`
			Volume string `json="v"`
		} `json:"data"`
	}

	if err := json.Unmarshal(data, &msg); err != nil {
		return websocket.TickerEvent{}, err
	}

	price, _ := strconv.ParseFloat(msg.Data.Price, 64)
	volume, _ := strconv.ParseFloat(msg.Data.Volume, 64)

	// Extract base symbol (BTC/USDT -> BTC)
	parts := strings.Split(msg.Data.Symbol, "/")
	symbol := strings.ToUpper(parts[0])

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      price,
		BaseVolume: volume,
	}, nil
}

func (c *ascendexConfig) NeedsPing() bool {
	return true
}

func (c *ascendexConfig) GetPingInterval() time.Duration {
	return 30 * time.Second
}

func (c *ascendexConfig) BuildPingMessage() interface{} {
	return map[string]interface{}{"op": "ping"}
}

func (c *ascendexConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// AscendExWS is a WebSocket provider for AscendEX
type AscendExWS struct {
	*BaseProvider
}

func NewAscendExWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *AscendExWS {
	config := &ascendexConfig{}
	return &AscendExWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// readLoop overrides base to handle AscendEX's ping
func (a *AscendExWS) readLoop(ctx context.Context) {
	defer func() {
		a.Mu.Lock()
		a.ReadLoopRunning = false
		a.Mu.Unlock()
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case <-a.Done:
			return
		default:
			a.Mu.Lock()
			conn := a.Conn
			a.Mu.Unlock()

			if conn == nil {
				time.Sleep(time.Second)
				continue
			}

			_, message, err := conn.ReadMessage()
			if err != nil {
				a.Logger.Error("AscendEX read error: %v", err)
				a.handleDisconnect()
				continue
			}

			event, err := a.config.ParseTickerMessage(message)
			if err != nil {
				a.Logger.Error("AscendEX parse error: %v", err)
				continue
			}

			a.Mu.Lock()
			subscribed := a.Subs[event.Symbol]
			if !subscribed {
				for subSym := range a.Subs {
					if strings.HasPrefix(strings.ToUpper(event.Symbol), strings.ToUpper(subSym)) {
						subscribed = true
						break
					}
				}
			}
			a.Mu.Unlock()

			if subscribed {
				event.Source = a.config.GetName()
				a.Bus.Send(ctx, event)
			}
		}
	}
}

// Connect overrides base to start custom readLoop
func (a *AscendExWS) Connect(ctx context.Context) error {
	a.Mu.Lock()
	defer a.Mu.Unlock()

	if a.Conn != nil {
		return nil
	}

	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, a.config.GetBaseURL(), nil)
	if err != nil {
		return err
	}

	a.Conn = conn
	a.LastConnectTime = time.Now()
	a.Done = make(chan struct{})
	a.DoneOnce = sync.Once{}

	if !a.ReadLoopRunning {
		go a.readLoop(ctx)
		a.ReadLoopRunning = true
	}

	return nil
}

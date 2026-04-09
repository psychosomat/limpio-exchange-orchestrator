package exchanges

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"sync"
	"time"

	gorilla "github.com/gorilla/websocket"
	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/websocket"
)

const (
	BinanceBaseURL = "wss://stream.binance.com:9443/stream?streams=!ticker@arr"
)

// binanceConfig implements ExchangeConfig for Binance
type binanceConfig struct{}

func (c *binanceConfig) GetName() string {
	return "Binance"
}

func (c *binanceConfig) GetBaseURL() string {
	return BinanceBaseURL
}

func (c *binanceConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	// Binance streams all tickers via !ticker@arr, so no subscribe message needed
	return nil, nil
}

func (c *binanceConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	// Not used - Binance overrides readLoop to handle arrays
	return websocket.TickerEvent{}, nil
}

func (c *binanceConfig) NeedsPing() bool {
	return false
}

func (c *binanceConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *binanceConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *binanceConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// BinanceWS is a WebSocket provider for Binance
type BinanceWS struct {
	*BaseProvider
}

func NewBinanceWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *BinanceWS {
	config := &binanceConfig{}
	return &BinanceWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// readLoop overrides the base implementation to handle Binance's array-based ticker messages
func (b *BinanceWS) readLoop(ctx context.Context) {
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
				b.Logger.Error("Binance read error: %v", err)
				b.handleDisconnect()
				continue
			}

			var payload struct {
				Stream string `json:"stream"`
				Data   []struct {
					Symbol      string `json:"s"`
					Price       string `json:"c"`
					QuoteVolume string `json:"q"`
					BaseVolume  string `json:"v"`
				} `json:"data"`
			}

			if err := json.Unmarshal(message, &payload); err != nil {
				continue
			}

			for _, ticker := range payload.Data {
				symbol := strings.ToUpper(ticker.Symbol)
				b.Mu.Lock()
				subscribed := b.Subs[symbol]
				// If not directly subscribed, check if any subscribed symbol is a prefix
				if !subscribed {
					for subSym := range b.Subs {
						if strings.HasPrefix(symbol, strings.ToUpper(subSym)) {
							subscribed = true
							break
						}
					}
				}
				b.Mu.Unlock()

				if subscribed {
					price, _ := strconv.ParseFloat(ticker.Price, 64)
					qVol, _ := strconv.ParseFloat(ticker.QuoteVolume, 64)
					bVol, _ := strconv.ParseFloat(ticker.BaseVolume, 64)

					b.Bus.Send(ctx, websocket.TickerEvent{
						Symbol:      symbol,
						Source:      "Binance",
						Price:       price,
						QuoteVolume: qVol,
						BaseVolume:  bVol,
					})
				}
			}
		}
	}
}

// Connect overrides base to not start ping loop and start custom readLoop
func (b *BinanceWS) Connect(ctx context.Context) error {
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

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

const ProBitBaseURL = "wss://api.probit.com/api/exchange/v1/ws"

// probitConfig implements ExchangeConfig for ProBit
type probitConfig struct{}

func (c *probitConfig) GetName() string {
	return "ProBit"
}

func (c *probitConfig) GetBaseURL() string {
	return ProBitBaseURL
}

func (c *probitConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		probitSymbol := fmt.Sprintf("%s-USDT", strings.ToUpper(s))
		symbolsList = append(symbolsList, probitSymbol)
	}
	return map[string]interface{}{
		"channel":    "ticker",
		"market_ids": symbolsList,
	}, nil
}

func (c *probitConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Channel string `json:"channel"`
		Data    []struct {
			MarketID string `json:"market_id"`
			Price    string `json:"last_price"`
			Volume   string `json="volume"`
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

	// Extract base symbol (BTC-USDT -> BTC)
	parts := strings.Split(msg.Data[0].MarketID, "-")
	symbol := strings.ToUpper(parts[0])

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      price,
		BaseVolume: volume,
	}, nil
}

func (c *probitConfig) NeedsPing() bool {
	return false
}

func (c *probitConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *probitConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *probitConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// ProBitWS is a WebSocket provider for ProBit
type ProBitWS struct {
	*BaseProvider
}

func NewProBitWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *ProBitWS {
	config := &probitConfig{}
	return &ProBitWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle ProBit's connection
func (p *ProBitWS) Connect(ctx context.Context) error {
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

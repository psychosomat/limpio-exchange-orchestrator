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

const BlockchainBaseURL = "wss://ws.blockchain.com/mercury-gateway/v1/ws"

// blockchainConfig implements ExchangeConfig for Blockchain.com
type blockchainConfig struct{}

func (c *blockchainConfig) GetName() string {
	return "Blockchain.com"
}

func (c *blockchainConfig) GetBaseURL() string {
	return BlockchainBaseURL
}

func (c *blockchainConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var symbolsList []string
	for _, s := range symbols {
		blockchainSymbol := fmt.Sprintf("%s-USD", strings.ToUpper(s))
		symbolsList = append(symbolsList, blockchainSymbol)
	}
	return map[string]interface{}{
		"action":  "subscribe",
		"channel": "ticker",
		"symbols": symbolsList,
	}, nil
}

func (c *blockchainConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Action string  `json:"action"`
		Symbol string  `json:"symbol"`
		Price  float64 `json:"price"`
		Volume float64 `json:"volume"`
	}

	if err := json.Unmarshal(data, &msg); err != nil {
		return websocket.TickerEvent{}, err
	}

	// Extract base symbol (BTC-USD -> BTC)
	parts := strings.Split(msg.Symbol, "-")
	symbol := strings.ToUpper(parts[0])

	return websocket.TickerEvent{
		Symbol:     symbol,
		Price:      msg.Price,
		BaseVolume: msg.Volume,
	}, nil
}

func (c *blockchainConfig) NeedsPing() bool {
	return false
}

func (c *blockchainConfig) GetPingInterval() time.Duration {
	return 0
}

func (c *blockchainConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *blockchainConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// BlockchainWS is a WebSocket provider for Blockchain.com
type BlockchainWS struct {
	*BaseProvider
}

func NewBlockchainWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *BlockchainWS {
	config := &blockchainConfig{}
	return &BlockchainWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle Blockchain.com's connection
func (b *BlockchainWS) Connect(ctx context.Context) error {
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

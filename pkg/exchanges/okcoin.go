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

const OKCoinBaseURL = "wss://real.okcoin.com:8443/ws/v3"

// okcoinConfig implements ExchangeConfig for OKCoin
type okcoinConfig struct{}

func (c *okcoinConfig) GetName() string {
	return "OKCoin"
}

func (c *okcoinConfig) GetBaseURL() string {
	return OKCoinBaseURL
}

func (c *okcoinConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var args []map[string]string
	for _, s := range symbols {
		okcoinSymbol := fmt.Sprintf("%s-USD", strings.ToUpper(s))
		args = append(args, map[string]string{
			"channel": fmt.Sprintf("spot/ticker:%s", okcoinSymbol),
		})
	}
	if len(args) > 0 {
		msg := map[string]interface{}{
			"op":   "subscribe",
			"args": args,
		}
		return msg, nil
	}
	return nil, nil
}

func (c *okcoinConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var resp struct {
		Data []struct {
			InstId string `json:"instId"`
			Last   string `json:"last"`
		} `json:"data"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return websocket.TickerEvent{}, err
	}
	if len(resp.Data) == 0 {
		return websocket.TickerEvent{}, nil
	}
	return websocket.TickerEvent{
		Symbol: resp.Data[0].InstId,
	}, nil
}

func (c *okcoinConfig) NeedsPing() bool {
	return true
}

func (c *okcoinConfig) GetPingInterval() time.Duration {
	return 20 * time.Second
}

func (c *okcoinConfig) BuildPingMessage() interface{} {
	return nil
}

func (c *okcoinConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// OKCoinWS is a WebSocket provider for OKCoin
type OKCoinWS struct {
	*BaseProvider
}

func NewOKCoinWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *OKCoinWS {
	config := &okcoinConfig{}
	return &OKCoinWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
	}
}

// Connect overrides base to handle OKCoin's connection
func (o *OKCoinWS) Connect(ctx context.Context) error {
	o.Mu.Lock()
	defer o.Mu.Unlock()

	if o.Conn != nil {
		return nil
	}

	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, o.config.GetBaseURL(), nil)
	if err != nil {
		return err
	}

	o.Conn = conn
	o.LastConnectTime = time.Now()
	o.Done = make(chan struct{})
	o.DoneOnce = sync.Once{}

	if !o.ReadLoopRunning {
		go o.readLoop(ctx)
		o.ReadLoopRunning = true
	}

	return nil
}

package exchanges

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	gorilla "github.com/gorilla/websocket"
	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/websocket"
)

const (
	KuCoinTokenURL = "https://api.kucoin.com/api/v1/bullet-public"
)

// kucoinConfig implements ExchangeConfig for KuCoin
type kucoinConfig struct {
	token       string
	tokenExpiry time.Time
	wsEndpoint  string
	httpClient  *http.Client
}

func NewKucoinConfig() *kucoinConfig {
	return &kucoinConfig{
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

func (c *kucoinConfig) GetName() string {
	return "KuCoin"
}

func (c *kucoinConfig) GetBaseURL() string {
	// KuCoin requires dynamic URL with token, handled in Connect override
	return ""
}

func (c *kucoinConfig) getToken(ctx context.Context) error {
	if c.token != "" && time.Now().Before(c.tokenExpiry.Add(-5*time.Minute)) {
		return nil
	}

	req, err := http.NewRequestWithContext(ctx, "POST", KuCoinTokenURL, bytes.NewBuffer([]byte("{}")))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	var tokenResp struct {
		Code string `json:"code"`
		Data struct {
			Token           string `json:"token"`
			InstanceServers []struct {
				Endpoint string `json:"endpoint"`
			} `json:"instanceServers"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&tokenResp); err != nil {
		return err
	}

	if tokenResp.Code != "200000" || len(tokenResp.Data.InstanceServers) == 0 {
		return fmt.Errorf("failed to get token")
	}

	c.token = tokenResp.Data.Token
	c.tokenExpiry = time.Now().Add(20 * time.Hour)
	c.wsEndpoint = tokenResp.Data.InstanceServers[0].Endpoint
	return nil
}

func (c *kucoinConfig) BuildSubscribeMessage(symbols []string) (interface{}, error) {
	var pairs []string
	for _, s := range symbols {
		pairs = append(pairs, fmt.Sprintf("%s-USDT", strings.ToUpper(s)))
	}
	msg := map[string]interface{}{
		"id":             time.Now().UnixMilli(),
		"type":           "Subscribe",
		"topic":          "/market/ticker:" + strings.Join(pairs, ","),
		"privateChannel": false,
		"response":       true,
	}
	return msg, nil
}

func (c *kucoinConfig) ParseTickerMessage(data []byte) (websocket.TickerEvent, error) {
	var msg struct {
		Type  string `json:"type"`
		Topic string `json:"topic"`
		Data  struct {
			Price string `json:"price"`
		} `json:"data"`
	}
	if err := json.Unmarshal(data, &msg); err == nil && msg.Type == "message" {
		return websocket.TickerEvent{
			Symbol: msg.Topic,
		}, nil
	}
	return websocket.TickerEvent{}, nil
}

func (c *kucoinConfig) NeedsPing() bool {
	return true
}

func (c *kucoinConfig) GetPingInterval() time.Duration {
	return 20 * time.Second
}

func (c *kucoinConfig) BuildPingMessage() interface{} {
	return map[string]interface{}{
		"id":   time.Now().UnixMilli(),
		"type": "ping",
	}
}

func (c *kucoinConfig) GetReconnectDelay() time.Duration {
	return 2 * time.Second
}

// KuCoinWS is a WebSocket provider for KuCoin
type KuCoinWS struct {
	*BaseProvider
	config *kucoinConfig
}

func NewKuCoinWS(c websocket.Cache, l websocket.Logger, bus websocket.TickerEventBus) *KuCoinWS {
	config := NewKucoinConfig()
	return &KuCoinWS{
		BaseProvider: NewBaseProvider(c, l, bus, config),
		config:       config,
	}
}

// Connect overrides base to fetch token before connecting
func (k *KuCoinWS) Connect(ctx context.Context) error {
	k.Mu.Lock()
	defer k.Mu.Unlock()

	if k.Conn != nil {
		k.Conn.Close()
		k.Conn = nil
	}

	select {
	case <-k.Done:
		k.Done = make(chan struct{})
		k.DoneOnce = sync.Once{}
		k.PingLoopStop = make(chan struct{})
	default:
	}

	if err := k.config.getToken(ctx); err != nil {
		return err
	}

	wsURL := fmt.Sprintf("%s?token=%s&ConnectId=%d", k.config.wsEndpoint, k.config.token, time.Now().UnixMilli())
	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.Dial(wsURL, nil)
	if err != nil {
		return err
	}
	k.Conn = conn
	k.LastConnectTime = time.Now()

	if !k.ReadLoopRunning {
		k.ReadLoopRunning = true
		go k.readLoop(ctx)
	}

	if k.config.NeedsPing() && !k.pingStarted {
		k.pingStarted = true
		go k.pingLoop(ctx)
	}

	return nil
}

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

type KuCoinWS struct {
	Conn            *gorilla.Conn
	Cache           websocket.Cache
	Bus             websocket.TickerEventBus
	Logger          websocket.Logger
	Mu              sync.Mutex
	Done            chan struct{}
	DoneOnce        sync.Once
	Subs            map[string]bool
	LastConnectTime time.Time
	pingStarted     bool
	PingLoopStop    chan struct{}
	ReadLoopRunning bool
	token           string
	tokenExpiry     time.Time
	wsEndpoint      string
	httpClient      *http.Client
}

func NewKuCoinWS(c websocket.Cache, l websocket.Logger, Bus websocket.TickerEventBus) *KuCoinWS {
	return &KuCoinWS{
		Cache:  c,
		Bus:    Bus,
		Logger: l,
		Done:   make(chan struct{}),
		Subs:   make(map[string]bool),
		PingLoopStop:  make(chan struct{}),
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

func (k *KuCoinWS) Name() string {
	return "KuCoin"
}

func (k *KuCoinWS) getToken(ctx context.Context) error {
	if k.token != "" && time.Now().Before(k.tokenExpiry.Add(-5*time.Minute)) {
		return nil
	}

	req, err := http.NewRequestWithContext(ctx, "POST", KuCoinTokenURL, bytes.NewBuffer([]byte("{}")))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := k.httpClient.Do(req)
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

	k.token = tokenResp.Data.Token
	k.tokenExpiry = time.Now().Add(20 * time.Hour)
	k.wsEndpoint = tokenResp.Data.InstanceServers[0].Endpoint
	return nil
}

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

	if err := k.getToken(ctx); err != nil {
		return err
	}

	wsURL := fmt.Sprintf("%s?token=%s&ConnectId=%d", k.wsEndpoint, k.token, time.Now().UnixMilli())
	conn, _, err := gorilla.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		return err
	}
	k.Conn = conn
	k.LastConnectTime = time.Now()

	if !k.ReadLoopRunning {
		k.ReadLoopRunning = true
		go k.readLoop(ctx)
	}

	if !k.pingStarted {
		k.pingStarted = true
		go k.pingLoop(ctx)
	}

	return nil
}

func (k *KuCoinWS) Subscribe(symbols []string) error {
	k.Mu.Lock()
	defer k.Mu.Unlock()

	if k.Conn == nil {
		for _, s := range symbols {
			k.Subs[s] = true
		}
		return fmt.Errorf("Connection not established")
	}

	var pairs []string
	for _, s := range symbols {
		pairs = append(pairs, fmt.Sprintf("%s-USDT", strings.ToUpper(s)))
		k.Subs[s] = true
	}

	msg := map[string]interface{}{
		"id":             time.Now().UnixMilli(),
		"type":           "Subscribe",
		"topic":          "/market/ticker:" + strings.Join(pairs, ","),
		"privateChannel": false,
		"response":       true,
	}
	return k.Conn.WriteJSON(msg)
}

func (k *KuCoinWS) Unsubscribe(symbols []string) error {
	k.Mu.Lock()
	defer k.Mu.Unlock()
	for _, s := range symbols {
		delete(k.Subs, s)
	}
	return nil
}

func (k *KuCoinWS) Close() error {
	k.Mu.Lock()
	defer k.Mu.Unlock()
	k.DoneOnce.Do(func() { close(k.Done) })
	if k.Conn != nil {
		k.Conn.Close()
		k.Conn = nil
	}
	k.ReadLoopRunning = false
	k.pingStarted = false
	return nil
}

func (k *KuCoinWS) readLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-k.Done:
			return
		default:
			k.Mu.Lock()
			Conn := k.Conn
			k.Mu.Unlock()
			if Conn == nil {
				time.Sleep(time.Second)
				continue
			}

			_, message, err := Conn.ReadMessage()
			if err != nil {
				k.handleDisconnect()
				continue
			}

			var msg struct {
				Type  string `json:"type"`
				Topic string `json:"topic"`
				Data  struct {
					Price string `json:"price"`
				} `json:"data"`
			}
			if err := json.Unmarshal(message, &msg); err == nil && msg.Type == "message" {
				k.Bus.Send(ctx, websocket.TickerEvent{
					Symbol: msg.Topic,
					Source: "KuCoin",
				})
			}
		}
	}
}

func (k *KuCoinWS) pingLoop(ctx context.Context) {
	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-k.Done:
			return
		case <-ticker.C:
			k.Mu.Lock()
			if k.Conn != nil {
				_ = k.Conn.WriteJSON(map[string]interface{}{
					"id":   time.Now().UnixMilli(),
					"type": "ping",
				})
			}
			k.Mu.Unlock()
		}
	}
}

func (k *KuCoinWS) handleDisconnect() {
	k.Mu.Lock()
	if k.Conn != nil {
		k.Conn.Close()
		k.Conn = nil
	}
	k.Mu.Unlock()
	time.Sleep(2 * time.Second)
	k.Connect(context.Background())
}

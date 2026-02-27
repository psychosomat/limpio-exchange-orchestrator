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

const (
	KrakenBaseURL        = "wss://ws.kraken.com/v2"
	KrakenMaxSubsPerConn = 20
)

type KrakenWS struct {
	Conn            *gorilla.Conn
	Cache           websocket.Cache
	Bus             websocket.TickerEventBus
	Logger          websocket.Logger
	Mu              sync.Mutex
	Done            chan struct{}
	DoneOnce        sync.Once
	Subs            map[string]bool
	LastConnectTime time.Time
	ReadLoopRunning bool
	pingStarted      bool
	PingLoopStop     chan struct{}
}

func NewKrakenWS(c websocket.Cache, l websocket.Logger, Bus websocket.TickerEventBus) *KrakenWS {
	return &KrakenWS{
		Cache:        c,
		Bus:          Bus,
		Logger:       l,
		Done:         make(chan struct{}),
		Subs:         make(map[string]bool),
		PingLoopStop: make(chan struct{}),
	}
}

func (k *KrakenWS) Name() string {
	return "Kraken"
}

func (k *KrakenWS) Connect(ctx context.Context) error {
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
	default:
	}

	conn, _, err := gorilla.DefaultDialer.Dial(KrakenBaseURL, nil)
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

func (k *KrakenWS) Subscribe(symbols []string) error {
	k.Mu.Lock()
	defer k.Mu.Unlock()

	if k.Conn == nil {
		for _, s := range symbols {
			k.Subs[s] = true
		}
		return fmt.Errorf("Connection not established")
	}

	var syms []string
	for _, s := range symbols {
		pair := strings.ReplaceAll(s+"_USDT", "_", "/")
		syms = append(syms, pair)
		k.Subs[s] = true
	}

	msg := map[string]interface{}{
		"method": "Subscribe",
		"params": map[string]interface{}{
			"channel": "ticker",
			"symbol":  syms,
		},
	}
	return k.Conn.WriteJSON(msg)
}

func (k *KrakenWS) Unsubscribe(symbols []string) error {
	k.Mu.Lock()
	defer k.Mu.Unlock()
	for _, s := range symbols {
		delete(k.Subs, s)
	}
	return nil
}

func (k *KrakenWS) Close() error {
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

func (k *KrakenWS) readLoop(ctx context.Context) {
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

			var v2 struct {
				Channel string `json:"channel"`
				Type    string `json:"type"`
				Data    []struct {
					Symbol string `json:"symbol"`
					Last   interface{} `json:"last"`
				} `json:"data"`
			}
			if err := json.Unmarshal(message, &v2); err == nil && v2.Channel == "ticker" {
				for _, d := range v2.Data {
					k.Bus.Send(ctx, websocket.TickerEvent{
						Symbol: d.Symbol,
						Source: "Kraken",
					})
				}
			}
		}
	}
}

func (k *KrakenWS) pingLoop(ctx context.Context) {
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
				_ = k.Conn.WriteMessage(gorilla.TextMessage, []byte(`{"method":"ping"}`))
			}
			k.Mu.Unlock()
		}
	}
}

func (k *KrakenWS) handleDisconnect() {
	k.Mu.Lock()
	if k.Conn != nil {
		k.Conn.Close()
		k.Conn = nil
	}
	k.Mu.Unlock()
	time.Sleep(2 * time.Second)
	k.Connect(context.Background())
}

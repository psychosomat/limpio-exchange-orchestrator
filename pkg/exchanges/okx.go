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

const OKXBaseURL = "wss://ws.okx.com:8443/ws/v5/public"

type OKXWS struct {
	Conn            *gorilla.Conn
	Cache           websocket.Cache
	Bus             websocket.TickerEventBus
	Logger          websocket.Logger
	Mu              sync.Mutex
	Done            chan struct{}
	DoneOnce        sync.Once
	Subs            map[string]bool
	pingStarted     bool
	PingLoopStop    chan struct{}
	ReadLoopRunning bool
}

func NewOKXWS(c websocket.Cache, l websocket.Logger, Bus websocket.TickerEventBus) *OKXWS {
	return &OKXWS{
		Cache:        c,
		Bus:          Bus,
		Logger:       l,
		Done:         make(chan struct{}),
		Subs:         make(map[string]bool),
		PingLoopStop: make(chan struct{}),
	}
}

func (o *OKXWS) Name() string {
	return "OKX"
}

func (o *OKXWS) Connect(ctx context.Context) error {
	o.Mu.Lock()
	defer o.Mu.Unlock()

	if o.Conn != nil {
		o.Conn.Close()
		o.Conn = nil
	}

	select {
	case <-o.Done:
		o.Done = make(chan struct{})
		o.DoneOnce = sync.Once{}
		o.PingLoopStop = make(chan struct{})
	default:
	}

	conn, _, err := gorilla.DefaultDialer.Dial(OKXBaseURL, nil)
	if err != nil {
		return err
	}
	o.Conn = conn

	if !o.ReadLoopRunning {
		o.ReadLoopRunning = true
		go o.readLoop(ctx)
	}

	if !o.pingStarted {
		o.pingStarted = true
		go o.pingLoop(ctx)
	}

	return nil
}

func (o *OKXWS) Subscribe(symbols []string) error {
	o.Mu.Lock()
	defer o.Mu.Unlock()

	if o.Conn == nil {
		for _, s := range symbols {
			o.Subs[s] = true
		}
		return fmt.Errorf("Connection not established")
	}

	var args []map[string]string
	for _, s := range symbols {
		okxSymbol := fmt.Sprintf("%s-USDT", strings.ToUpper(s))
		args = append(args, map[string]string{
			"channel": "tickers",
			"instId":  okxSymbol,
		})
		o.Subs[s] = true
	}

	if len(args) > 0 {
		msg := map[string]interface{}{
			"op":   "Subscribe",
			"args": args,
		}
		return o.Conn.WriteJSON(msg)
	}
	return nil
}

func (o *OKXWS) Unsubscribe(symbols []string) error {
	o.Mu.Lock()
	defer o.Mu.Unlock()
	for _, s := range symbols {
		delete(o.Subs, s)
	}
	return nil
}

func (o *OKXWS) Close() error {
	o.Mu.Lock()
	defer o.Mu.Unlock()
	o.DoneOnce.Do(func() { close(o.Done) })
	if o.Conn != nil {
		o.Conn.Close()
		o.Conn = nil
	}
	o.ReadLoopRunning = false
	o.pingStarted = false
	return nil
}

func (o *OKXWS) readLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-o.Done:
			return
		default:
			o.Mu.Lock()
			Conn := o.Conn
			o.Mu.Unlock()

			if Conn == nil {
				time.Sleep(time.Second)
				continue
			}

			_, message, err := Conn.ReadMessage()
			if err != nil {
				o.handleDisconnect()
				continue
			}

			var resp struct {
				Data []struct {
					InstId string `json:"instId"`
					Last   string `json:"last"`
				} `json:"data"`
			}
			if err := json.Unmarshal(message, &resp); err == nil {
				for _, d := range resp.Data {
					o.Bus.Send(ctx, websocket.TickerEvent{
						Symbol: d.InstId,
						Source: "OKX",
					})
				}
			}
		}
	}
}

func (o *OKXWS) pingLoop(ctx context.Context) {
	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-o.Done:
			return
		case <-ticker.C:
			o.Mu.Lock()
			if o.Conn != nil {
				_ = o.Conn.WriteMessage(gorilla.TextMessage, []byte("ping"))
			}
			o.Mu.Unlock()
		}
	}
}

func (o *OKXWS) handleDisconnect() {
	o.Mu.Lock()
	if o.Conn != nil {
		o.Conn.Close()
		o.Conn = nil
	}
	o.Mu.Unlock()
	time.Sleep(2 * time.Second)
	o.Connect(context.Background())
}

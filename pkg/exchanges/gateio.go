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
	GateIOBaseURL        = "wss://api.gateio.ws/ws/v4/"
	GateIOMaxSubsPerConn = 300
)

type GateIOWS struct {
	Conn            *gorilla.Conn
	Cache           websocket.Cache
	Bus             websocket.TickerEventBus
	Logger          websocket.Logger
	Mu              sync.Mutex
	Done            chan struct{}
	DoneOnce        sync.Once
	Subs            map[string]bool
	LastConnectTime time.Time
	pingStarted      bool
	PingLoopStop     chan struct{}
	ReadLoopRunning  bool
}

func NewGateIOWS(c websocket.Cache, l websocket.Logger, Bus websocket.TickerEventBus) *GateIOWS {
	return &GateIOWS{
		Cache:          c,
		Bus:            Bus,
		Logger:         l,
		Done:           make(chan struct{}),
		Subs:           make(map[string]bool),
		PingLoopStop:  make(chan struct{}),
	}
}

func (g *GateIOWS) Name() string {
	return "Gate.io"
}

func (g *GateIOWS) Connect(ctx context.Context) error {
	g.Mu.Lock()
	defer g.Mu.Unlock()

	if g.Conn != nil {
		g.Conn.Close()
		g.Conn = nil
	}

	select {
	case <-g.Done:
		g.Done = make(chan struct{})
		g.DoneOnce = sync.Once{}
		g.PingLoopStop = make(chan struct{})
	default:
	}

	conn, _, err := gorilla.DefaultDialer.Dial(GateIOBaseURL, nil)
	if err != nil {
		return err
	}
	g.Conn = conn
	g.LastConnectTime = time.Now()

	if !g.ReadLoopRunning {
		g.ReadLoopRunning = true
		go g.readLoop(ctx)
	}

	if !g.pingStarted {
		g.pingStarted = true
		go g.pingLoop(ctx)
	}

	return nil
}

func (g *GateIOWS) Subscribe(symbols []string) error {
	g.Mu.Lock()
	defer g.Mu.Unlock()

	if g.Conn == nil {
		for _, s := range symbols {
			g.Subs[s] = true
		}
		return fmt.Errorf("Connection not established")
	}

	var payload []string
	for _, s := range symbols {
		payload = append(payload, fmt.Sprintf("%s_USDT", strings.ToUpper(s)))
		g.Subs[s] = true
	}

	msg := map[string]interface{}{
		"time":    time.Now().Unix(),
		"channel": "spot.tickers",
		"event":   "Subscribe",
		"payload": payload,
	}
	return g.Conn.WriteJSON(msg)
}

func (g *GateIOWS) Unsubscribe(symbols []string) error {
	g.Mu.Lock()
	defer g.Mu.Unlock()
	for _, s := range symbols {
		delete(g.Subs, s)
	}
	return nil
}

func (g *GateIOWS) Close() error {
	g.Mu.Lock()
	defer g.Mu.Unlock()
	g.DoneOnce.Do(func() { close(g.Done) })
	if g.Conn != nil {
		g.Conn.Close()
		g.Conn = nil
	}
	g.ReadLoopRunning = false
	g.pingStarted = false
	return nil
}

func (g *GateIOWS) readLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-g.Done:
			return
		default:
			g.Mu.Lock()
			Conn := g.Conn
			g.Mu.Unlock()

			if Conn == nil {
				time.Sleep(time.Second)
				continue
			}

			_, message, err := Conn.ReadMessage()
			if err != nil {
				g.handleDisconnect()
				continue
			}

			var resp struct {
				Channel string `json:"channel"`
				Event   string `json:"event"`
				Result  struct {
					CurrencyPair string `json:"currency_pair"`
					Last         string `json:"last"`
				} `json:"result"`
			}
			if err := json.Unmarshal(message, &resp); err != nil {
				continue
			}

			if resp.Channel == "spot.tickers" && resp.Event == "update" {
				g.Bus.Send(ctx, websocket.TickerEvent{
					Symbol: resp.Result.CurrencyPair,
					Source: "Gate.io",
				})
			}
		}
	}
}

func (g *GateIOWS) pingLoop(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-g.Done:
			return
		case <-ticker.C:
			g.Mu.Lock()
			if g.Conn != nil {
				_ = g.Conn.WriteJSON(map[string]interface{}{
					"time":    time.Now().Unix(),
					"channel": "spot.ping",
				})
			}
			g.Mu.Unlock()
		}
	}
}

func (g *GateIOWS) handleDisconnect() {
	g.Mu.Lock()
	if g.Conn != nil {
		g.Conn.Close()
		g.Conn = nil
	}
	g.Mu.Unlock()
	time.Sleep(2 * time.Second)
	g.Connect(context.Background())
}

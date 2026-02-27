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

const MEXCBaseURL = "wss://wbs-api.mexc.com/ws"

type MEXCWS struct {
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
}

func NewMEXCWS(c websocket.Cache, l websocket.Logger, Bus websocket.TickerEventBus) *MEXCWS {
	return &MEXCWS{
		Cache:         c,
		Bus:           Bus,
		Logger:        l,
		Done:          make(chan struct{}),
		Subs:          make(map[string]bool),
		PingLoopStop:  make(chan struct{}),
	}
}

func (m *MEXCWS) Name() string {
	return "MEXC"
}

func (m *MEXCWS) Connect(ctx context.Context) error {
	m.Mu.Lock()
	defer m.Mu.Unlock()

	if m.Conn != nil {
		m.Conn.Close()
		m.Conn = nil
	}

	select {
	case <-m.Done:
		m.Done = make(chan struct{})
		m.DoneOnce = sync.Once{}
		m.PingLoopStop = make(chan struct{})
	default:
	}

	conn, _, err := gorilla.DefaultDialer.Dial(MEXCBaseURL, nil)
	if err != nil {
		return err
	}
	m.Conn = conn
	m.LastConnectTime = time.Now()

	if !m.ReadLoopRunning {
		m.ReadLoopRunning = true
		go m.readLoop(ctx)
	}

	if !m.pingStarted {
		m.pingStarted = true
		go m.pingLoop(ctx)
	}

	return nil
}

func (m *MEXCWS) Subscribe(symbols []string) error {
	m.Mu.Lock()
	defer m.Mu.Unlock()

	if m.Conn == nil {
		for _, s := range symbols {
			m.Subs[s] = true
		}
		return fmt.Errorf("Connection not established")
	}

	var params []string
	for _, s := range symbols {
		params = append(params, fmt.Sprintf("spot@public.miniTicker.v3.api@%sUSDT", strings.ToUpper(s)))
		m.Subs[s] = true
	}
	msg := map[string]interface{}{
		"method": "SUBSCRIPTION",
		"params": params,
	}
	return m.Conn.WriteJSON(msg)
}

func (m *MEXCWS) Unsubscribe(symbols []string) error {
	m.Mu.Lock()
	defer m.Mu.Unlock()
	for _, s := range symbols {
		delete(m.Subs, s)
	}
	return nil
}

func (m *MEXCWS) Close() error {
	m.Mu.Lock()
	defer m.Mu.Unlock()
	m.DoneOnce.Do(func() { close(m.Done) })
	if m.Conn != nil {
		m.Conn.Close()
		m.Conn = nil
	}
	m.ReadLoopRunning = false
	m.pingStarted = false
	return nil
}

func (m *MEXCWS) readLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-m.Done:
			return
		default:
			m.Mu.Lock()
			Conn := m.Conn
			m.Mu.Unlock()

			if Conn == nil {
				time.Sleep(time.Second)
				continue
			}

			_, message, err := Conn.ReadMessage()
			if err != nil {
				m.handleDisconnect()
				continue
			}

			var resp struct {
				Channel string `json:"c"`
				Data    json.RawMessage `json:"d"`
			}
			if err := json.Unmarshal(message, &resp); err == nil && strings.Contains(resp.Channel, "miniTicker") {
				m.Bus.Send(ctx, websocket.TickerEvent{
					Symbol: resp.Channel,
					Source: "MEXC",
				})
			}
		}
	}
}

func (m *MEXCWS) pingLoop(ctx context.Context) {
	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-m.Done:
			return
		case <-ticker.C:
			m.Mu.Lock()
			if m.Conn != nil {
				_ = m.Conn.WriteJSON(map[string]string{"method": "ping"})
			}
			m.Mu.Unlock()
		}
	}
}

func (m *MEXCWS) handleDisconnect() {
	m.Mu.Lock()
	if m.Conn != nil {
		m.Conn.Close()
		m.Conn = nil
	}
	m.Mu.Unlock()
	time.Sleep(2 * time.Second)
	m.Connect(context.Background())
}

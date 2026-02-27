package api

import (
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
	gorilla "github.com/gorilla/websocket"
	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/websocket"
)

const (
	wsPongWait        = 60 * time.Second
	wsPingPeriod      = 25 * time.Second
	wsWriteWait       = 10 * time.Second
	wsMaxMessageSize  = 64 * 1024
	wsMaxMsgPerMinute = 60
)

type WSHandler struct {
	Manager        *websocket.WSManager
	Logger         websocket.Logger
	Upgrader       gorilla.Upgrader
	ActiveWSConns  int32
	MaxWSConns     int32
	WsConnCounter  atomic.Uint64
}

func NewWSHandler(m *websocket.WSManager, l websocket.Logger, maxConns int32) *WSHandler {
	return &WSHandler{
		Manager:    m,
		Logger:     l,
		MaxWSConns: maxConns,
		Upgrader: gorilla.Upgrader{
			ReadBufferSize:  1024,
			WriteBufferSize: 1024,
			CheckOrigin: func(r *http.Request) bool {
				return true
			},
		},
	}
}

func (h *WSHandler) HandleWebSocket(c *gin.Context) {
	if atomic.LoadInt32(&h.ActiveWSConns) >= h.MaxWSConns {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "Maximum connections reached"})
		return
	}

	symbolsParam := c.Query("symbols")
	if symbolsParam == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "symbols parameter required"})
		return
	}
	symbols := strings.Split(strings.ToUpper(symbolsParam), ",")

	conn, err := h.Upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		h.Logger.Error("Upgrade failed: %v", err)
		return
	}
	defer conn.Close()

	atomic.AddInt32(&h.ActiveWSConns, 1)
	defer atomic.AddInt32(&h.ActiveWSConns, -1)

	for _, s := range symbols {
		h.Manager.SubscribeToPair(strings.TrimSpace(s))
	}

	done := make(chan struct{})
	go h.ReadPump(conn, done)
	h.WritePump(conn, done)
}

func (h *WSHandler) ReadPump(conn *gorilla.Conn, done chan struct{}) {
	defer close(done)
	conn.SetReadLimit(wsMaxMessageSize)
	conn.SetReadDeadline(time.Now().Add(wsPongWait))
	conn.SetPongHandler(func(string) error {
		conn.SetReadDeadline(time.Now().Add(wsPongWait))
		return nil
	})

	for {
		_, _, err := conn.ReadMessage()
		if err != nil {
			break
		}
	}
}

func (h *WSHandler) WritePump(conn *gorilla.Conn, done chan struct{}) {
	ticker := time.NewTicker(wsPingPeriod)
	defer ticker.Stop()

	for {
		select {
		case <-done:
			return
		case <-ticker.C:
			conn.SetWriteDeadline(time.Now().Add(wsWriteWait))
			if err := conn.WriteMessage(gorilla.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

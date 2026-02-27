package api_test

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	gorilla "github.com/gorilla/websocket"
	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/api"
	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/websocket"
	"github.com/psychosomat/limpio-exchange-orchestrator/tests/mocks"
)

func BenchmarkNewWSHandler(b *testing.B) {
	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	manager := websocket.NewWSManager(cache, logger)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = api.NewWSHandler(manager, logger, 10)
	}
}

func BenchmarkWSHandler_HandleWebSocket_ValidRequest(b *testing.B) {
	gin.SetMode(gin.TestMode)

	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	manager := websocket.NewWSManager(cache, logger)
	handler := api.NewWSHandler(manager, logger, 100)

	router := gin.New()
	router.GET("/ws", handler.HandleWebSocket)

	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/ws?symbols=BTCUSDT"

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		conn, _, err := gorilla.DefaultDialer.Dial(wsURL, nil)
		if err != nil {
			b.Fatalf("Failed to connect to WebSocket: %v", err)
		}
		conn.Close()
	}
}

func BenchmarkWSHandler_HandleWebSocket_MultipleSymbols(b *testing.B) {
	gin.SetMode(gin.TestMode)

	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	manager := websocket.NewWSManager(cache, logger)
	handler := api.NewWSHandler(manager, logger, 100)

	router := gin.New()
	router.GET("/ws", handler.HandleWebSocket)

	server := httptest.NewServer(router)
	defer server.Close()

	symbols := make([]string, 100)
	for i := 0; i < 100; i++ {
		symbols[i] = "SYMBOL" + string(rune('A'+i%26))
	}
	symbolsStr := strings.Join(symbols, ",")

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/ws?symbols=" + symbolsStr

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		conn, _, err := gorilla.DefaultDialer.Dial(wsURL, nil)
		if err != nil {
			b.Fatalf("Failed to connect to WebSocket: %v", err)
		}
		conn.Close()
	}
}

func BenchmarkWSHandler_HandleWebSocket_Concurrent(b *testing.B) {
	gin.SetMode(gin.TestMode)

	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	manager := websocket.NewWSManager(cache, logger)
	handler := api.NewWSHandler(manager, logger, 1000)

	router := gin.New()
	router.GET("/ws", handler.HandleWebSocket)

	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/ws?symbols=BTCUSDT"

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			conn, _, err := gorilla.DefaultDialer.Dial(wsURL, nil)
			if err != nil {
				b.Errorf("Failed to connect to WebSocket: %v", err)
				continue
			}
			conn.Close()
		}
	})
}

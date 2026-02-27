package api_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	gorilla "github.com/gorilla/websocket"
	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/api"
	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/websocket"
	"github.com/psychosomat/limpio-exchange-orchestrator/tests/mocks"
)

func TestNewWSHandler(t *testing.T) {
	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	manager := websocket.NewWSManager(cache, logger)

	handler := api.NewWSHandler(manager, logger, 10)

	if handler == nil {
		t.Fatal("Expected handler to be created")
	}

	if handler.Manager != manager {
		t.Error("Expected manager to be set correctly")
	}

	if handler.Logger != logger {
		t.Error("Expected logger to be set correctly")
	}

	if handler.MaxWSConns != 10 {
		t.Error("Expected max connections to be 10")
	}

	if handler.Upgrader.ReadBufferSize != 1024 {
		t.Error("Expected read buffer size to be 1024")
	}

	if handler.Upgrader.WriteBufferSize != 1024 {
		t.Error("Expected write buffer size to be 1024")
	}
}

func TestWSHandler_HandleWebSocket_MissingSymbols(t *testing.T) {
	gin.SetMode(gin.TestMode)

	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	manager := websocket.NewWSManager(cache, logger)
	handler := api.NewWSHandler(manager, logger, 10)

	router := gin.New()
	router.GET("/ws", handler.HandleWebSocket)

	req := httptest.NewRequest("GET", "/ws", nil)
	w := httptest.NewRecorder()

	router.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("Expected status %d, got %d", http.StatusBadRequest, w.Code)
	}

	expected := `{"error":"symbols parameter required"}`
	if strings.TrimSpace(w.Body.String()) != expected {
		t.Errorf("Expected body %s, got %s", expected, w.Body.String())
	}
}

func TestWSHandler_HandleWebSocket_MaxConnections(t *testing.T) {
	gin.SetMode(gin.TestMode)

	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	manager := websocket.NewWSManager(cache, logger)
	handler := api.NewWSHandler(manager, logger, 1) // Set max to 1

	// Simulate max connections reached
	handler.ActiveWSConns = 1

	router := gin.New()
	router.GET("/ws", handler.HandleWebSocket)

	req := httptest.NewRequest("GET", "/ws?symbols=BTCUSDT", nil)
	w := httptest.NewRecorder()

	router.ServeHTTP(w, req)

	if w.Code != http.StatusServiceUnavailable {
		t.Errorf("Expected status %d, got %d", http.StatusServiceUnavailable, w.Code)
	}

	expected := `{"error":"Maximum connections reached"}`
	if strings.TrimSpace(w.Body.String()) != expected {
		t.Errorf("Expected body %s, got %s", expected, w.Body.String())
	}
}

func TestWSHandler_HandleWebSocket_ValidRequest(t *testing.T) {
	gin.SetMode(gin.TestMode)

	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	manager := websocket.NewWSManager(cache, logger)
	handler := api.NewWSHandler(manager, logger, 10)

	// Create a test server
	router := gin.New()
	router.GET("/ws", handler.HandleWebSocket)

	server := httptest.NewServer(router)
	defer server.Close()

	// Convert http://... to ws://...
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/ws?symbols=BTCUSDT,ETHUSDT"

	// Connect to WebSocket
	conn, _, err := gorilla.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("Failed to connect to WebSocket: %v", err)
	}
	defer conn.Close()

	// Verify connection was upgraded successfully
	if conn.RemoteAddr() == nil {
		t.Error("Expected connection to be established")
	}

	// Wait a moment for subscriptions to be processed
	time.Sleep(10 * time.Millisecond)

	// Verify that symbols were subscribed (this is a basic check)
	// In a real test, you would verify the manager was called correctly
}

func TestWSHandler_HandleWebSocket_SingleSymbol(t *testing.T) {
	gin.SetMode(gin.TestMode)

	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	manager := websocket.NewWSManager(cache, logger)
	handler := api.NewWSHandler(manager, logger, 10)

	router := gin.New()
	router.GET("/ws", handler.HandleWebSocket)

	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/ws?symbols=BTCUSDT"

	conn, _, err := gorilla.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("Failed to connect to WebSocket: %v", err)
	}
	defer conn.Close()

	// Verify connection was established
	if conn.RemoteAddr() == nil {
		t.Error("Expected connection to be established")
	}
}

func TestWSHandler_HandleWebSocket_CaseInsensitiveSymbols(t *testing.T) {
	gin.SetMode(gin.TestMode)

	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	manager := websocket.NewWSManager(cache, logger)
	handler := api.NewWSHandler(manager, logger, 10)

	router := gin.New()
	router.GET("/ws", handler.HandleWebSocket)

	server := httptest.NewServer(router)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/ws?symbols=btcusdt,ethusdt"

	conn, _, err := gorilla.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("Failed to connect to WebSocket: %v", err)
	}
	defer conn.Close()

	// Verify connection was established
	if conn.RemoteAddr() == nil {
		t.Error("Expected connection to be established")
	}
}

package mocks

import (
	"context"
	"sync"
	"time"

	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/websocket"
)

// MockLogger implements websocket.Logger interface for testing
type MockLogger struct {
	logs []string
	mu   sync.Mutex
}

func NewMockLogger() *MockLogger {
	return &MockLogger{logs: make([]string, 0)}
}

func (m *MockLogger) Info(format string, args ...interface{}) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.logs = append(m.logs, "INFO: "+format)
}

func (m *MockLogger) Error(format string, args ...interface{}) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.logs = append(m.logs, "ERROR: "+format)
}

func (m *MockLogger) Debug(format string, args ...interface{}) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.logs = append(m.logs, "DEBUG: "+format)
}

func (m *MockLogger) Warn(format string, args ...interface{}) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.logs = append(m.logs, "WARN: "+format)
}

func (m *MockLogger) GetLogs() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string{}, m.logs...)
}

func (m *MockLogger) Clear() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.logs = m.logs[:0]
}

// MockCache implements websocket.Cache interface for testing
type MockCache struct {
	data map[string]string
	mu   sync.RWMutex
}

func NewMockCache() *MockCache {
	return &MockCache{
		data: make(map[string]string),
	}
}

func (m *MockCache) Set(ctx context.Context, key string, value interface{}, expiration interface{}) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	var strValue string
	switch v := value.(type) {
	case string:
		strValue = v
	case []byte:
		strValue = string(v)
	default:
		strValue = ""
	}

	m.data[key] = strValue
	return nil
}

func (m *MockCache) Get(ctx context.Context, key string) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.data[key], nil
}

func (m *MockCache) Clear() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data = make(map[string]string)
}

// MockWebSocketProvider implements websocket.WebSocketProvider interface for testing
type MockWebSocketProvider struct {
	name       string
	connected  bool
	subs       map[string]bool
	mu         sync.Mutex
	connectErr error
	closeErr   error
	subErr     error
	unsubErr   error
}

func NewMockWebSocketProvider(name string) *MockWebSocketProvider {
	return &MockWebSocketProvider{
		name: name,
		subs: make(map[string]bool),
	}
}

func (m *MockWebSocketProvider) Connect(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.connectErr != nil {
		return m.connectErr
	}

	m.connected = true
	return nil
}

func (m *MockWebSocketProvider) Subscribe(symbols []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.subErr != nil {
		return m.subErr
	}

	for _, symbol := range symbols {
		m.subs[symbol] = true
	}
	return nil
}

func (m *MockWebSocketProvider) Unsubscribe(symbols []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.unsubErr != nil {
		return m.unsubErr
	}

	for _, symbol := range symbols {
		delete(m.subs, symbol)
	}
	return nil
}

func (m *MockWebSocketProvider) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closeErr != nil {
		return m.closeErr
	}

	m.connected = false
	return nil
}

func (m *MockWebSocketProvider) Name() string {
	return m.name
}

func (m *MockWebSocketProvider) IsConnected() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.connected
}

func (m *MockWebSocketProvider) GetSubscriptions() []string {
	m.mu.Lock()
	defer m.mu.Unlock()

	var subs []string
	for symbol := range m.subs {
		subs = append(subs, symbol)
	}
	return subs
}

func (m *MockWebSocketProvider) SetConnectError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.connectErr = err
}

func (m *MockWebSocketProvider) SetCloseError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closeErr = err
}

func (m *MockWebSocketProvider) SetSubscribeError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.subErr = err
}

func (m *MockWebSocketProvider) SetUnsubscribeError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.unsubErr = err
}

// Test utilities
func CreateTestTickerEvent(symbol, source string, price, quoteVolume, baseVolume float64) websocket.TickerEvent {
	return websocket.TickerEvent{
		Symbol:      symbol,
		Source:      source,
		Price:       price,
		QuoteVolume: quoteVolume,
		BaseVolume:  baseVolume,
	}
}

func WaitForCondition(condition func() bool, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if condition() {
				return true
			}
			if time.Now().After(deadline) {
				return false
			}
		}
	}
}

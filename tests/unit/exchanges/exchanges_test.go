package exchanges_test

import (
	"context"
	"testing"

	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/exchanges"
	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/websocket"
	"github.com/psychosomat/limpio-exchange-orchestrator/tests/mocks"
)

// Mock EventBus for testing
type MockEventBus struct {
	events []websocket.TickerEvent
}

func (m *MockEventBus) Send(ctx context.Context, e websocket.TickerEvent) {
	m.events = append(m.events, e)
}

func (m *MockEventBus) GetEvents() []websocket.TickerEvent {
	return m.events
}

func (m *MockEventBus) Clear() {
	m.events = m.events[:0]
}

func TestBinanceWS_Name(t *testing.T) {
	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	bus := &MockEventBus{}

	binance := exchanges.NewBinanceWS(cache, logger, bus)

	if binance.Name() != "Binance" {
		t.Errorf("Expected name to be 'Binance', got '%s'", binance.Name())
	}
}

func TestBinanceWS_Subscribe(t *testing.T) {
	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	bus := &MockEventBus{}

	binance := exchanges.NewBinanceWS(cache, logger, bus)

	err := binance.Subscribe([]string{"BTCUSDT", "ETHUSDT"})
	// ConnectionError is expected when connection is not established
	if err == nil {
		t.Error("Expected ConnectionError when connection not established")
	}
	if _, ok := err.(*websocket.ConnectionError); !ok {
		t.Errorf("Expected ConnectionError, got %T", err)
	}

	// Check that symbols were still added to subscriptions
	binance.Mu.Lock()
	defer binance.Mu.Unlock()

	if !binance.Subs["BTCUSDT"] {
		t.Error("Expected BTCUSDT to be subscribed")
	}

	if !binance.Subs["ETHUSDT"] {
		t.Error("Expected ETHUSDT to be subscribed")
	}
}

func TestOKXWS_Name(t *testing.T) {
	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	bus := &MockEventBus{}

	okx := exchanges.NewOKXWS(cache, logger, bus)

	if okx.Name() != "OKX" {
		t.Errorf("Expected name to be 'OKX', got '%s'", okx.Name())
	}
}

func TestBybitWS_Name(t *testing.T) {
	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	bus := &MockEventBus{}

	bybit := exchanges.NewBybitWS(cache, logger, bus)

	if bybit.Name() != "Bybit" {
		t.Errorf("Expected name to be 'Bybit', got '%s'", bybit.Name())
	}
}

func TestKrakenWS_Name(t *testing.T) {
	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	bus := &MockEventBus{}

	kraken := exchanges.NewKrakenWS(cache, logger, bus)

	if kraken.Name() != "Kraken" {
		t.Errorf("Expected name to be 'Kraken', got '%s'", kraken.Name())
	}
}

func TestGateioWS_Name(t *testing.T) {
	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	bus := &MockEventBus{}

	gateio := exchanges.NewGateIOWS(cache, logger, bus)

	if gateio.Name() != "Gate.io" {
		t.Errorf("Expected name to be 'Gate.io', got '%s'", gateio.Name())
	}
}

func TestBitgetWS_Name(t *testing.T) {
	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	bus := &MockEventBus{}

	bitget := exchanges.NewBitgetWS(cache, logger, bus)

	if bitget.Name() != "Bitget" {
		t.Errorf("Expected name to be 'Bitget', got '%s'", bitget.Name())
	}
}

func TestKucoinWS_Name(t *testing.T) {
	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	bus := &MockEventBus{}

	kucoin := exchanges.NewKuCoinWS(cache, logger, bus)

	if kucoin.Name() != "KuCoin" {
		t.Errorf("Expected name to be 'KuCoin', got '%s'", kucoin.Name())
	}
}

func TestMEXCWS_Name(t *testing.T) {
	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	bus := &MockEventBus{}

	mexc := exchanges.NewMEXCWS(cache, logger, bus)

	if mexc.Name() != "MEXC" {
		t.Errorf("Expected name to be 'MEXC', got '%s'", mexc.Name())
	}
}

func TestCryptocomWS_Name(t *testing.T) {
	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	bus := &MockEventBus{}

	cryptocom := exchanges.NewCryptoComWS(cache, logger, bus)

	if cryptocom.Name() != "Crypto.com" {
		t.Errorf("Expected name to be 'Crypto.com', got '%s'", cryptocom.Name())
	}
}

func TestCoinbaseWS_Name(t *testing.T) {
	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	bus := &MockEventBus{}

	coinbase := exchanges.NewCoinbaseWS(cache, logger, bus)

	if coinbase.Name() != "Coinbase" {
		t.Errorf("Expected name to be 'Coinbase', got '%s'", coinbase.Name())
	}
}

func TestHyperliquidWS_Name(t *testing.T) {
	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	bus := &MockEventBus{}

	hyperliquid := exchanges.NewHyperliquidWS(cache, logger, bus)

	if hyperliquid.Name() != "Hyperliquid" {
		t.Errorf("Expected name to be 'Hyperliquid', got '%s'", hyperliquid.Name())
	}
}

// Test concurrent operations
func TestExchangeProvider_ConcurrentOperations(t *testing.T) {
	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	bus := &MockEventBus{}

	binance := exchanges.NewBinanceWS(cache, logger, bus)

	numGoroutines := 10
	done := make(chan bool, numGoroutines)

	// Concurrent subscriptions
	for i := 0; i < numGoroutines; i++ {
		go func(id int) {
			symbol := "SYMBOL" + string(rune('A'+id))
			binance.Subscribe([]string{symbol})
			done <- true
		}(i)
	}

	// Wait for all operations to complete
	for i := 0; i < numGoroutines; i++ {
		<-done
	}

	// Verify all symbols were subscribed
	binance.Mu.Lock()
	defer binance.Mu.Unlock()

	if len(binance.Subs) != numGoroutines {
		t.Errorf("Expected %d subscriptions, got %d", numGoroutines, len(binance.Subs))
	}
}

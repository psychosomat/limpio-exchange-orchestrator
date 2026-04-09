package websocket_test

import (
	"testing"
	"time"

	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/websocket"
	"github.com/psychosomat/limpio-exchange-orchestrator/tests/mocks"
)

func TestNewWSManager(t *testing.T) {
	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()

	manager := websocket.NewWSManager(cache, logger)

	if manager == nil {
		t.Fatal("Expected manager to be created")
	}

	if manager.Providers == nil {
		t.Fatal("Expected providers map to be initialized")
	}

	if manager.Cache != cache {
		t.Error("Expected cache to be set correctly")
	}

	if manager.Logger != logger {
		t.Error("Expected logger to be set correctly")
	}

	if manager.Config.SubDuration != 4*time.Hour {
		t.Error("Expected default subscription duration to be 4 hours")
	}

	if manager.Config.MaxTempSubs != 1000 {
		t.Error("Expected max temp subscriptions to be 1000")
	}
}

func TestWSManager_RegisterProvider(t *testing.T) {
	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	manager := websocket.NewWSManager(cache, logger)

	provider := mocks.NewMockWebSocketProvider("TestProvider")

	manager.RegisterProvider(provider)

	manager.Mu.RLock()
	defer manager.Mu.RUnlock()

	if len(manager.Providers) != 1 {
		t.Errorf("Expected 1 provider, got %d", len(manager.Providers))
	}

	if len(manager.Providers["TestProvider"]) != 1 {
		t.Errorf("Expected 1 TestProvider, got %d", len(manager.Providers["TestProvider"]))
	}

	if manager.Providers["TestProvider"][0] != provider {
		t.Error("Expected provider to be stored correctly")
	}
}

func TestWSManager_SubscribeToPair(t *testing.T) {
	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	manager := websocket.NewWSManager(cache, logger)

	provider := mocks.NewMockWebSocketProvider("TestProvider")
	manager.RegisterProvider(provider)

	manager.SubscribeToPair("BTCUSDT")

	// Wait a moment for the goroutine to complete
	time.Sleep(10 * time.Millisecond)

	subs := provider.GetSubscriptions()
	if len(subs) != 1 || subs[0] != "BTCUSDT" {
		t.Errorf("Expected BTCUSDT to be subscribed, got %v", subs)
	}
}

func TestWSManager_ConcurrentOperations(t *testing.T) {
	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	manager := websocket.NewWSManager(cache, logger)

	provider := mocks.NewMockWebSocketProvider("TestProvider")
	manager.RegisterProvider(provider)

	// Run multiple operations concurrently
	done := make(chan bool, 10)

	for i := 0; i < 10; i++ {
		go func(id int) {
			symbol := "SYMBOL" + string(rune('A'+id))
			manager.SubscribeToPair(symbol)
			done <- true
		}(i)
	}

	// Wait for all operations to complete
	for i := 0; i < 10; i++ {
		<-done
	}

	// Wait for goroutines to finish
	time.Sleep(50 * time.Millisecond)

	subs := provider.GetSubscriptions()
	if len(subs) != 10 {
		t.Errorf("Expected 10 subscriptions, got %d", len(subs))
	}
}

package websocket_test

import (
	"testing"

	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/websocket"
	"github.com/psychosomat/limpio-exchange-orchestrator/tests/mocks"
)

func BenchmarkWSManager_RegisterProvider(b *testing.B) {
	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	manager := websocket.NewWSManager(cache, logger)

	providers := make([]*mocks.MockWebSocketProvider, b.N)
	for i := 0; i < b.N; i++ {
		providers[i] = mocks.NewMockWebSocketProvider("Provider" + string(rune('A'+i%26)))
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		manager.RegisterProvider(providers[i])
	}
}

func BenchmarkWSManager_SubscribeToPair_Single(b *testing.B) {
	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	manager := websocket.NewWSManager(cache, logger)

	provider := mocks.NewMockWebSocketProvider("TestProvider")
	manager.RegisterProvider(provider)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		symbol := "SYMBOL" + string(rune('A'+i%26))
		manager.SubscribeToPair(symbol)
	}
}

func BenchmarkWSManager_SubscribeToPair_MultipleProviders(b *testing.B) {
	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	manager := websocket.NewWSManager(cache, logger)

	// Register multiple providers
	numProviders := 10
	for i := 0; i < numProviders; i++ {
		provider := mocks.NewMockWebSocketProvider("Provider" + string(rune('A'+i)))
		manager.RegisterProvider(provider)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		symbol := "SYMBOL" + string(rune('A'+i%26))
		manager.SubscribeToPair(symbol)
	}
}

func BenchmarkWSManager_SubscribeToPair_Concurrent(b *testing.B) {
	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	manager := websocket.NewWSManager(cache, logger)

	provider := mocks.NewMockWebSocketProvider("TestProvider")
	manager.RegisterProvider(provider)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			symbol := "SYMBOL" + string(rune('A'+i%26))
			manager.SubscribeToPair(symbol)
			i++
		}
	})
}

func BenchmarkWSManager_NewWSManager(b *testing.B) {
	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = websocket.NewWSManager(cache, logger)
	}
}

func BenchmarkWSManager_ConcurrentOperations(b *testing.B) {
	cache := mocks.NewMockCache()
	logger := mocks.NewMockLogger()
	manager := websocket.NewWSManager(cache, logger)

	// Register multiple providers
	for i := 0; i < 5; i++ {
		provider := mocks.NewMockWebSocketProvider("Provider" + string(rune('A'+i)))
		manager.RegisterProvider(provider)
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			symbol := "SYMBOL" + string(rune('A'+i%26))
			manager.SubscribeToPair(symbol)
			i++
		}
	})
}

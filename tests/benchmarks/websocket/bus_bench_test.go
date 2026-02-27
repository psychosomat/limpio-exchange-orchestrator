package websocket_test

import (
	"context"
	"testing"

	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/websocket"
	"github.com/psychosomat/limpio-exchange-orchestrator/tests/mocks"
)

func BenchmarkNewTickerEventChan(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_, _ = websocket.NewTickerEventChan(100)
	}
}

func BenchmarkChanBus_Send(b *testing.B) {
	_, bus := websocket.NewTickerEventChan(1000)
	ctx := context.Background()

	event := mocks.CreateTestTickerEvent("BTCUSDT", "Binance", 50000.0, 1000.0, 0.02)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		bus.Send(ctx, event)
	}
}

func BenchmarkChanBus_Send_FullChannel(b *testing.B) {
	_, bus := websocket.NewTickerEventChan(1) // Small buffer
	ctx := context.Background()

	event := mocks.CreateTestTickerEvent("BTCUSDT", "Binance", 50000.0, 1000.0, 0.02)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		bus.Send(ctx, event) // This should drop the message
	}
}

func BenchmarkChanBus_Send_Concurrent(b *testing.B) {
	_, bus := websocket.NewTickerEventChan(10000)
	ctx := context.Background()

	event := mocks.CreateTestTickerEvent("BTCUSDT", "Binance", 50000.0, 1000.0, 0.02)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			bus.Send(ctx, event)
		}
	})
}

func BenchmarkCreateTestTickerEvent(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = mocks.CreateTestTickerEvent("BTCUSDT", "Binance", 50000.0, 1000.0, 0.02)
	}
}

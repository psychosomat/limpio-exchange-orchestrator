package websocket_test

import (
	"context"
	"testing"
	"time"

	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/websocket"
	"github.com/psychosomat/limpio-exchange-orchestrator/tests/mocks"
)

func TestNewTickerEventChan(t *testing.T) {
	ch, bus := websocket.NewTickerEventChan(10)

	if ch == nil {
		t.Fatal("Expected channel to be created")
	}

	if bus == nil {
		t.Fatal("Expected bus to be created")
	}

	if cap(ch) != 10 {
		t.Errorf("Expected channel capacity to be 10, got %d", cap(ch))
	}
}

func TestChanBus_Send(t *testing.T) {
	ch, bus := websocket.NewTickerEventChan(1)

	event := mocks.CreateTestTickerEvent("BTCUSDT", "Binance", 50000.0, 1000.0, 0.02)
	ctx := context.Background()

	bus.Send(ctx, event)

	select {
	case received := <-ch:
		if received.Symbol != event.Symbol {
			t.Errorf("Expected symbol %s, got %s", event.Symbol, received.Symbol)
		}
		if received.Source != event.Source {
			t.Errorf("Expected source %s, got %s", event.Source, received.Source)
		}
		if received.Price != event.Price {
			t.Errorf("Expected price %f, got %f", event.Price, received.Price)
		}
		if received.QuoteVolume != event.QuoteVolume {
			t.Errorf("Expected quote volume %f, got %f", event.QuoteVolume, received.QuoteVolume)
		}
		if received.BaseVolume != event.BaseVolume {
			t.Errorf("Expected base volume %f, got %f", event.BaseVolume, received.BaseVolume)
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("Expected to receive event from channel")
	}
}

func TestChanBus_SendMultiple(t *testing.T) {
	ch, bus := websocket.NewTickerEventChan(5)
	ctx := context.Background()

	events := []websocket.TickerEvent{
		mocks.CreateTestTickerEvent("BTCUSDT", "Binance", 50000.0, 1000.0, 0.02),
		mocks.CreateTestTickerEvent("ETHUSDT", "OKX", 3000.0, 500.0, 0.1),
		mocks.CreateTestTickerEvent("ADAUSDT", "Bybit", 1.5, 10000.0, 6666.67),
	}

	for _, event := range events {
		bus.Send(ctx, event)
	}

	received := make([]websocket.TickerEvent, 0)
	for i := 0; i < len(events); i++ {
		select {
		case event := <-ch:
			received = append(received, event)
		case <-time.After(100 * time.Millisecond):
			t.Errorf("Expected to receive event %d from channel", i)
		}
	}

	if len(received) != len(events) {
		t.Errorf("Expected %d events, got %d", len(events), len(received))
	}

	for i, expected := range events {
		if received[i].Symbol != expected.Symbol {
			t.Errorf("Event %d: expected symbol %s, got %s", i, expected.Symbol, received[i].Symbol)
		}
	}
}

func TestChanBus_SendFullChannel(t *testing.T) {
	ch, bus := websocket.NewTickerEventChan(1)
	ctx := context.Background()

	// Fill the channel
	event1 := mocks.CreateTestTickerEvent("BTCUSDT", "Binance", 50000.0, 1000.0, 0.02)
	bus.Send(ctx, event1)

	// Try to send another event (should be dropped)
	event2 := mocks.CreateTestTickerEvent("ETHUSDT", "OKX", 3000.0, 500.0, 0.1)
	bus.Send(ctx, event2)

	// Should only receive the first event
	select {
	case received := <-ch:
		if received.Symbol != "BTCUSDT" {
			t.Errorf("Expected BTCUSDT, got %s", received.Symbol)
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("Expected to receive first event")
	}

	// Channel should be empty now
	select {
	case <-ch:
		t.Error("Expected channel to be empty")
	default:
		// Expected case
	}
}

func TestChanBus_ConcurrentSend(t *testing.T) {
	ch, bus := websocket.NewTickerEventChan(100)
	ctx := context.Background()

	numGoroutines := 10
	numEvents := 10

	done := make(chan bool, numGoroutines)

	for i := 0; i < numGoroutines; i++ {
		go func(goroutineID int) {
			for j := 0; j < numEvents; j++ {
				event := mocks.CreateTestTickerEvent(
					"SYMBOL"+string(rune('A'+goroutineID)),
					"SOURCE"+string(rune('A'+goroutineID)),
					float64(goroutineID*100+j),
					float64(j*100),
					float64(j),
				)
				bus.Send(ctx, event)
			}
			done <- true
		}(i)
	}

	// Wait for all goroutines to complete
	for i := 0; i < numGoroutines; i++ {
		<-done
	}

	// Count received events
	receivedCount := 0
	timeout := time.After(1 * time.Second)

	for {
		select {
		case <-ch:
			receivedCount++
		case <-timeout:
			if receivedCount != numGoroutines*numEvents {
				t.Errorf("Expected %d events, received %d", numGoroutines*numEvents, receivedCount)
			}
			return
		}
	}
}

func TestTickerEvent_Structure(t *testing.T) {
	event := mocks.CreateTestTickerEvent("BTCUSDT", "Binance", 50000.0, 1000.0, 0.02)

	if event.Symbol != "BTCUSDT" {
		t.Errorf("Expected symbol BTCUSDT, got %s", event.Symbol)
	}

	if event.Source != "Binance" {
		t.Errorf("Expected source Binance, got %s", event.Source)
	}

	if event.Price != 50000.0 {
		t.Errorf("Expected price 50000.0, got %f", event.Price)
	}

	if event.QuoteVolume != 1000.0 {
		t.Errorf("Expected quote volume 1000.0, got %f", event.QuoteVolume)
	}

	if event.BaseVolume != 0.02 {
		t.Errorf("Expected base volume 0.02, got %f", event.BaseVolume)
	}
}

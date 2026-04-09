package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/gin-gonic/gin"
	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/api"
	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/exchanges"
	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/websocket"
)

// Mock implementations for demonstration
type simpleLogger struct{}

func (l *simpleLogger) Info(f string, a ...interface{})  { log.Printf("[INFO] "+f, a...) }
func (l *simpleLogger) Error(f string, a ...interface{}) { log.Printf("[ERROR] "+f, a...) }
func (l *simpleLogger) Debug(f string, a ...interface{}) { log.Printf("[DEBUG] "+f, a...) }
func (l *simpleLogger) Warn(f string, a ...interface{})  { log.Printf("[WARN] "+f, a...) }

type simpleCache struct{}

func (c *simpleCache) Set(ctx context.Context, k string, v interface{}, e interface{}) error {
	return nil
}
func (c *simpleCache) Get(ctx context.Context, k string) (string, error) { return "", nil }

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := &simpleLogger{}
	cache := &simpleCache{}

	// 1. Setup internal event bus
	ch, bus := websocket.NewTickerEventChan(1000)

	// 2. Initialize Manager
	manager := websocket.NewWSManager(cache, logger)

	// 3. Register Exchanges
	manager.RegisterProvider(exchanges.NewBinanceWS(cache, logger, bus))
	manager.RegisterProvider(exchanges.NewOKXWS(cache, logger, bus))
	manager.RegisterProvider(exchanges.NewBybitWS(cache, logger, bus))

	// 4. Start Manager
	manager.Start(ctx)
	logger.Info("WebSocket Orchestrator started")

	// 5. Setup API Server
	r := gin.Default()
	wsHandler := api.NewWSHandler(manager, logger, 100)

	r.GET("/ws", func(c *gin.Context) {
		wsHandler.HandleWebSocket(c)
	})

	// 6. Monitor internal channel
	go func() {
		for event := range ch {
			// In a real app, you might aggregate this data or push to another system
			_ = event
		}
	}()

	// Graceful shutdown
	srv := &http.Server{
		Addr:    ":8080",
		Handler: r,
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen: %s\n", err)
		}
	}()

	logger.Info("Server running on :8080. Connect to ws://localhost:8080/ws?symbols=BTC,ETH")

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("Shutting down server...")
	cancel()
	srv.Shutdown(context.Background())
}

package exchanges

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	gorilla "github.com/gorilla/websocket"
	"github.com/psychosomat/limpio-exchange-orchestrator/pkg/websocket"
)

const (
	BinanceBaseURL = "wss://stream.binance.com:9443/stream?streams=!ticker@arr"
)

type BinanceWS struct {
	Conn            *gorilla.Conn
	Cache           websocket.Cache
	Bus             websocket.TickerEventBus
	Logger          websocket.Logger
	Mu              sync.Mutex
	Subs            map[string]bool
	Done            chan struct{}
	DoneOnce        sync.Once
	LastConnectTime time.Time
	ReadLoopRunning bool
}

func NewBinanceWS(c websocket.Cache, l websocket.Logger, Bus websocket.TickerEventBus) *BinanceWS {
	return &BinanceWS{
		Cache:          c,
		Bus:            Bus,
		Logger:         l,
		Done:           make(chan struct{}),
		Subs:           make(map[string]bool),
	}
}

func (b *BinanceWS) Name() string {
	return "Binance"
}

func (b *BinanceWS) Connect(ctx context.Context) error {
	b.Mu.Lock()
	defer b.Mu.Unlock()

	if b.Conn != nil {
		return nil
	}

	dialer := gorilla.DefaultDialer
	conn, _, err := dialer.DialContext(ctx, BinanceBaseURL, nil)
	if err != nil {
		return fmt.Errorf("binance dial error: %w", err)
	}

	b.Conn = conn
	b.LastConnectTime = time.Now()
	b.Done = make(chan struct{})
	b.DoneOnce = sync.Once{}

	if !b.ReadLoopRunning {
		go b.readLoop()
		b.ReadLoopRunning = true
	}

	return nil
}

func (b *BinanceWS) Subscribe(symbols []string) error {
	b.Mu.Lock()
	defer b.Mu.Unlock()

	// Binance streams all tickers via !ticker@arr, so we only toggle local filters.
	for _, s := range symbols {
		b.Subs[strings.ToUpper(s)] = true
	}
	return nil
}

func (b *BinanceWS) Unsubscribe(symbols []string) error {
	b.Mu.Lock()
	defer b.Mu.Unlock()
	for _, s := range symbols {
		delete(b.Subs, strings.ToUpper(s))
	}
	return nil
}

func (b *BinanceWS) Close() error {
	b.Mu.Lock()
	defer b.Mu.Unlock()
	b.DoneOnce.Do(func() {
		close(b.Done)
	})
	if b.Conn != nil {
		err := b.Conn.Close()
		b.Conn = nil
		return err
	}
	return nil
}

func (b *BinanceWS) readLoop() {
	defer func() {
		b.Mu.Lock()
		b.ReadLoopRunning = false
		b.Mu.Unlock()
	}()

	for {
		select {
		case <-b.Done:
			return
		default:
			if b.Conn == nil {
				time.Sleep(time.Second)
				continue
			}

			_, message, err := b.Conn.ReadMessage()
			if err != nil {
				b.Logger.Error("Binance read error: %v", err)
				b.handleDisconnect()
				continue
			}

			var payload struct {
				Stream string `json:"stream"`
				Data   []struct {
					Symbol      string `json:"s"`
					Price       string `json:"c"`
					QuoteVolume string `json:"q"`
					BaseVolume  string `json:"v"`
				} `json:"data"`
			}

			if err := json.Unmarshal(message, &payload); err != nil {
				continue
			}

			for _, ticker := range payload.Data {
				symbol := strings.ToUpper(ticker.Symbol)
				b.Mu.Lock()
				subscribed := b.Subs[symbol]
				b.Mu.Unlock()

				if subscribed {
					price, _ := strconv.ParseFloat(ticker.Price, 64)
					qVol, _ := strconv.ParseFloat(ticker.QuoteVolume, 64)
					bVol, _ := strconv.ParseFloat(ticker.BaseVolume, 64)

					b.Bus.Send(context.Background(), websocket.TickerEvent{
						Symbol:      symbol,
						Source:      "Binance",
						Price:       price,
						QuoteVolume: qVol,
						BaseVolume:  bVol,
					})
				}
			}
		}
	}
}

func (b *BinanceWS) handleDisconnect() {
	b.Mu.Lock()
	if b.Conn != nil {
		b.Conn.Close()
		b.Conn = nil
	}
	b.Mu.Unlock()

	// Simple backoff
	time.Sleep(2 * time.Second)
	b.Connect(context.Background())
}

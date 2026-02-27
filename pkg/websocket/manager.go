package websocket

import (
	"context"
	"sync"
	"time"
)

const (
	maxSymbolsPerProvider = 500
	StartStaggerMs       = 180
)

// WSManager manages websocket connections to multiple exchanges
type WSManager struct {
	Providers      map[string][]WebSocketProvider
	Cache          Cache
	Logger         Logger
	Mu             sync.RWMutex
	TempSubs       map[string]time.Time
	SubDuration    time.Duration
	MaxTempSubs    int
	ConnectedNames sync.Map
}

// NewWSManager creates a new WebSocket Manager
func NewWSManager(c Cache, l Logger) *WSManager {
	return &WSManager{
		Providers:   make(map[string][]WebSocketProvider),
		Cache:       c,
		Logger:      l,
		TempSubs:    make(map[string]time.Time),
		SubDuration: 4 * time.Hour,
		MaxTempSubs: 1000,
	}
}

// RegisterProvider adds a provider to the manager
func (m *WSManager) RegisterProvider(p WebSocketProvider) {
	m.Mu.Lock()
	defer m.Mu.Unlock()
	name := p.Name()
	m.Providers[name] = append(m.Providers[name], p)
}

var startOrder = []string{"Binance", "OKX", "Bybit", "Kraken", "Gate.io", "Bitget", "KuCoin", "MEXC", "Crypto.com", "Hyperliquid", "Coinbase"}

// Start starts all registered providers with staggered connect
func (m *WSManager) Start(ctx context.Context) {
	m.Mu.RLock()
	ordered := make([]WebSocketProvider, 0, len(m.Providers))
	seen := make(map[string]bool, len(m.Providers))
	for _, name := range startOrder {
		if list, ok := m.Providers[name]; ok {
			ordered = append(ordered, list...)
			seen[name] = true
		}
	}
	for name, list := range m.Providers {
		if !seen[name] {
			ordered = append(ordered, list...)
		}
	}
	m.Mu.RUnlock()

	for i, p := range ordered {
		provider := p
		delay := time.Duration(i) * StartStaggerMs * time.Millisecond
		go func() {
			if delay > 0 {
				select {
				case <-ctx.Done():
					return
				case <-time.After(delay):
				}
			}
			if ctx.Err() != nil {
				return
			}
			if err := provider.Connect(ctx); err != nil {
				m.Logger.Error("Failed to connect to %s WebSocket: %v", provider.Name(), err)
			} else {
				m.ConnectedNames.Store(provider.Name(), struct{}{})
				m.Logger.Info("WS connected name=%s", provider.Name())
			}
		}()
	}

	go m.cleanupLoop(ctx)
	go m.dailyReconnectLoop(ctx)
}

// SubscribeToPair ensures a pair is subscribed to
func (m *WSManager) SubscribeToPair(symbol string) {
	m.Mu.Lock()
	if _, ok := m.TempSubs[symbol]; ok {
		m.TempSubs[symbol] = time.Now().Add(m.SubDuration)
		m.Mu.Unlock()
		return
	}

	if len(m.TempSubs) >= m.MaxTempSubs {
		var oldestSymbol string
		var oldestTime time.Time
		first := true
		for sym, expiry := range m.TempSubs {
			if first || expiry.Before(oldestTime) {
				oldestSymbol = sym
				oldestTime = expiry
				first = false
			}
		}
		if oldestSymbol != "" {
			delete(m.TempSubs, oldestSymbol)
		}
	}

	m.TempSubs[symbol] = time.Now().Add(m.SubDuration)
	var allProviders []WebSocketProvider
	for _, list := range m.Providers {
		allProviders = append(allProviders, list...)
	}
	m.Mu.Unlock()

	semaphore := make(chan struct{}, 5)
	var wg sync.WaitGroup
	for _, p := range allProviders {
		wg.Add(1)
		go func(provider WebSocketProvider) {
			defer wg.Done()
			semaphore <- struct{}{}
			defer func() { <-semaphore }()
			provider.Subscribe([]string{symbol})
		}(p)
	}
	go func() { wg.Wait() }()
}

func (m *WSManager) cleanupLoop(ctx context.Context) {
	ticker := time.NewTicker(15 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.pruneSubscriptions()
		}
	}
}

func (m *WSManager) pruneSubscriptions() {
	m.Mu.Lock()
	defer m.Mu.Unlock()
	now := time.Now()
	var toUnsub []string
	for symbol, expiry := range m.TempSubs {
		if now.After(expiry) {
			toUnsub = append(toUnsub, symbol)
			delete(m.TempSubs, symbol)
		}
	}
	if len(toUnsub) > 0 {
		for _, list := range m.Providers {
			for _, p := range list {
				go p.Unsubscribe(toUnsub)
			}
		}
	}
}

func (m *WSManager) ReconnectAll(ctx context.Context) {
	m.Mu.RLock()
	var allProviders []WebSocketProvider
	for _, list := range m.Providers {
		allProviders = append(allProviders, list...)
	}
	m.Mu.RUnlock()

	for _, p := range allProviders {
		p.Close()
		m.ConnectedNames.Delete(p.Name())
	}

	for i, p := range allProviders {
		provider := p
		delay := time.Duration(i) * StartStaggerMs * time.Millisecond
		go func() {
			if delay > 0 {
				select {
				case <-ctx.Done():
					return
				case <-time.After(delay):
				}
			}
			if ctx.Err() != nil {
				return
			}
			if err := provider.Connect(ctx); err != nil {
				m.Logger.Error("Failed to reconnect %s: %v", provider.Name(), err)
			} else {
				m.ConnectedNames.Store(provider.Name(), struct{}{})
				m.Logger.Info("Reconnected %s", provider.Name())
			}
		}()
	}
}

func (m *WSManager) dailyReconnectLoop(ctx context.Context) {
	now := time.Now().UTC()
	nextMidnight := time.Date(now.Year(), now.Month(), now.Day()+1, 0, 0, 0, 0, time.UTC)
	select {
	case <-ctx.Done():
		return
	case <-time.After(nextMidnight.Sub(now)):
	}

	ticker := time.NewTicker(24 * time.Hour)
	defer ticker.Stop()
	for {
		m.Logger.Info("Daily forced reconnection of missing sources")
		m.ReconnectAll(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

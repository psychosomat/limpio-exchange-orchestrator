package websocket

import (
	"container/heap"
	"context"
	"sync"
	"time"
)

const (
	defaultMaxSymbolsPerProvider = 500
	defaultStartStaggerMs        = 180
	defaultBatchSize             = 50
)

// tempSubItem represents a temporary subscription with priority for heap operations
type tempSubItem struct {
	symbol string
	expiry time.Time
	index  int // for heap operations
}

// tempSubHeap implements heap.Interface for priority queue of temporary subscriptions
type tempSubHeap []*tempSubItem

func (h tempSubHeap) Len() int           { return len(h) }
func (h tempSubHeap) Less(i, j int) bool { return h[i].expiry.Before(h[j].expiry) }
func (h tempSubHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

func (h *tempSubHeap) Push(x interface{}) {
	n := len(*h)
	item := x.(*tempSubItem)
	item.index = n
	*h = append(*h, item)
}

func (h *tempSubHeap) Pop() interface{} {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil  // avoid memory leak
	item.index = -1 // for safety
	*h = old[0 : n-1]
	return item
}

// WSManager manages websocket connections to multiple exchanges
type WSManager struct {
	Providers      map[string][]WebSocketProvider
	Cache          Cache
	Logger         Logger
	Mu             sync.RWMutex
	TempSubs       map[string]time.Time // kept for quick existence checks
	TempSubHeap    *tempSubHeap         // priority queue for O(log n) pruning
	Config         ManagerConfig
	ConnectedNames sync.Map
}

// NewWSManager creates a new WebSocket Manager with default configuration
func NewWSManager(c Cache, l Logger) *WSManager {
	return NewWSManagerWithConfig(c, l, DefaultManagerConfig())
}

// NewWSManagerWithConfig creates a new WebSocket Manager with custom configuration
func NewWSManagerWithConfig(c Cache, l Logger, config ManagerConfig) *WSManager {
	h := &tempSubHeap{}
	heap.Init(h)
	return &WSManager{
		Providers:   make(map[string][]WebSocketProvider),
		Cache:       c,
		Logger:      l,
		TempSubs:    make(map[string]time.Time),
		TempSubHeap: h,
		Config:      config,
	}
}

// RegisterProvider adds a provider to the manager
func (m *WSManager) RegisterProvider(p WebSocketProvider) {
	m.Mu.Lock()
	defer m.Mu.Unlock()
	name := p.Name()
	m.Providers[name] = append(m.Providers[name], p)
}

var startOrder = []string{
	"Binance", "OKX", "Bybit", "Kraken", "Gate.io", "Bitget", "KuCoin", "MEXC", "Crypto.com", "Hyperliquid", "Coinbase",
	"Huobi", "Bitfinex", "Bitstamp", "Bithumb", "bitFlyer", "Upbit", "Gemini", "Poloniex", "Blockchain.com", "HitBTC",
	"BitMart", "CoinEx", "XT.com", "LBank", "BingX", "Phemex", "Bitrue", "Coinone", "BTSE", "DigiFinex",
	"Pionex", "AscendEX", "WhiteBIT", "ZB.com", "FMFW.io", "Bequant", "OKCoin", "ProBit", "Independent Reserve", "Bit.com",
	"CoinDCX", "WazirX", "Coincheck", "Zaif", "Liquid", "Korbit", "EXX", "ViteX", "Biswap",
}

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
		delay := time.Duration(i) * time.Duration(m.Config.StartStaggerMs) * time.Millisecond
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
	m.SubscribeToPairs([]string{symbol})
}

// SubscribeToPairs ensures multiple pairs are subscribed to with batching
func (m *WSManager) SubscribeToPairs(symbols []string) {
	if len(symbols) == 0 {
		return
	}

	m.Mu.Lock()
	defer m.Mu.Unlock()

	// Process each symbol
	var newSymbols []string
	for _, symbol := range symbols {
		// If already subscribed, update expiry and fix heap
		if _, ok := m.TempSubs[symbol]; ok {
			m.TempSubs[symbol] = time.Now().Add(m.Config.SubDuration)
			// Find and update the item in the heap
			for i, item := range *m.TempSubHeap {
				if item.symbol == symbol {
					item.expiry = time.Now().Add(m.Config.SubDuration)
					heap.Fix(m.TempSubHeap, i)
					break
				}
			}
			continue
		}

		// If at capacity, remove oldest using heap (O(log n))
		if len(m.TempSubs) >= m.Config.MaxTempSubs && m.TempSubHeap.Len() > 0 {
			oldest := heap.Pop(m.TempSubHeap).(*tempSubItem)
			delete(m.TempSubs, oldest.symbol)
		}

		// Add new subscription
		expiry := time.Now().Add(m.Config.SubDuration)
		m.TempSubs[symbol] = expiry
		heap.Push(m.TempSubHeap, &tempSubItem{symbol: symbol, expiry: expiry})
		newSymbols = append(newSymbols, symbol)
	}

	// If no new symbols to subscribe, return
	if len(newSymbols) == 0 {
		return
	}

	// Get all providers for subscription
	var allProviders []WebSocketProvider
	for _, list := range m.Providers {
		allProviders = append(allProviders, list...)
	}

	// Batch subscriptions to each provider
	semaphore := make(chan struct{}, 5)
	var wg sync.WaitGroup
	for _, p := range allProviders {
		wg.Add(1)
		go func(provider WebSocketProvider) {
			defer wg.Done()
			semaphore <- struct{}{}
			defer func() { <-semaphore }()

			// Subscribe in batches
			for i := 0; i < len(newSymbols); i += m.Config.BatchSize {
				end := i + m.Config.BatchSize
				if end > len(newSymbols) {
					end = len(newSymbols)
				}
				batch := newSymbols[i:end]
				provider.Subscribe(batch)
			}
		}(p)
	}
	go func() { wg.Wait() }()
}

func (m *WSManager) cleanupLoop(ctx context.Context) {
	ticker := time.NewTicker(m.Config.CleanupInterval)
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

	// Use heap to efficiently find and remove expired subscriptions (O(log n) per removal)
	for m.TempSubHeap.Len() > 0 {
		oldest := (*m.TempSubHeap)[0]
		if now.After(oldest.expiry) {
			heap.Pop(m.TempSubHeap)
			delete(m.TempSubs, oldest.symbol)
			toUnsub = append(toUnsub, oldest.symbol)
		} else {
			// Since heap is ordered by expiry, if oldest is not expired, none are
			break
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
		delay := time.Duration(i) * time.Duration(m.Config.StartStaggerMs) * time.Millisecond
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

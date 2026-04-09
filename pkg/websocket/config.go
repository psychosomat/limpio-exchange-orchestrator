package websocket

import "time"

// ManagerConfig holds configuration for the WebSocket Manager
type ManagerConfig struct {
	// MaxSymbolsPerProvider is the maximum number of symbols per provider
	MaxSymbolsPerProvider int

	// StartStaggerMs is the stagger delay in milliseconds between starting providers
	StartStaggerMs int

	// BatchSize is the number of symbols to batch together for subscriptions
	BatchSize int

	// SubDuration is the duration for temporary subscriptions
	SubDuration time.Duration

	// MaxTempSubs is the maximum number of temporary subscriptions
	MaxTempSubs int

	// CleanupInterval is the interval for cleaning up expired subscriptions
	CleanupInterval time.Duration
}

// DefaultManagerConfig returns a sensible default configuration
func DefaultManagerConfig() ManagerConfig {
	return ManagerConfig{
		MaxSymbolsPerProvider: 500,
		StartStaggerMs:        180,
		BatchSize:             50,
		SubDuration:           4 * time.Hour,
		MaxTempSubs:           1000,
		CleanupInterval:       15 * time.Minute,
	}
}

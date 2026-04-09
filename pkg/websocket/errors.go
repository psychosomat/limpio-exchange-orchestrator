package websocket

import "fmt"

// Error types for different failure modes

// ConnectionError represents a WebSocket connection failure
type ConnectionError struct {
	Exchange string
	Err      error
}

func (e *ConnectionError) Error() string {
	return fmt.Sprintf("%s connection error: %v", e.Exchange, e.Err)
}

func (e *ConnectionError) Unwrap() error {
	return e.Err
}

// SubscriptionError represents a subscription failure
type SubscriptionError struct {
	Exchange string
	Symbols  []string
	Err      error
}

func (e *SubscriptionError) Error() string {
	return fmt.Sprintf("%s subscription error for symbols %v: %v", e.Exchange, e.Symbols, e.Err)
}

func (e *SubscriptionError) Unwrap() error {
	return e.Err
}

// ParseError represents a message parsing failure
type ParseError struct {
	Exchange string
	Err      error
}

func (e *ParseError) Error() string {
	return fmt.Sprintf("%s parse error: %v", e.Exchange, e.Err)
}

func (e *ParseError) Unwrap() error {
	return e.Err
}

// ReconnectError represents a reconnection failure
type ReconnectError struct {
	Exchange string
	Attempt  int
	Err      error
}

func (e *ReconnectError) Error() string {
	return fmt.Sprintf("%s reconnect error (attempt %d): %v", e.Exchange, e.Attempt, e.Err)
}

func (e *ReconnectError) Unwrap() error {
	return e.Err
}

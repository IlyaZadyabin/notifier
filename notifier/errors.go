package notifier

import "errors"

var (
	// ErrClosed is returned by Notify when the client is shut down or shutting down.
	ErrClosed = errors.New("notifier: client closed")
	// ErrQueueFull is returned by Notify when the internal queue is full.
	ErrQueueFull = errors.New("notifier: queue full")
)

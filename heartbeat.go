package sse

import (
	"net/http"
	"time"
)

// HandlerOption configures the behaviour of Broker.Handler / HandlerWithOptions.
type HandlerOption func(*handlerConfig)

type handlerConfig struct {
	heartbeat     time.Duration
	heartbeatText string
	newTicker     func(time.Duration) (<-chan time.Time, func()) // injectable for tests
}

// WithHeartbeat makes the handler send a periodic SSE comment line every
// interval to keep idle connections (and intermediary proxies) alive. The
// ticker is created when the client connects and stopped when it disconnects.
// A non-positive interval disables the heartbeat.
func WithHeartbeat(interval time.Duration) HandlerOption {
	return func(c *handlerConfig) { c.heartbeat = interval }
}

// WithHeartbeatText sets the comment text sent on each heartbeat (default
// "ping"). The text is written after the ":" comment marker.
func WithHeartbeatText(text string) HandlerOption {
	return func(c *handlerConfig) { c.heartbeatText = text }
}

// withTicker overrides the ticker factory; used by tests to inject a fake clock.
func withTicker(f func(time.Duration) (<-chan time.Time, func())) HandlerOption {
	return func(c *handlerConfig) { c.newTicker = f }
}

func defaultTicker(d time.Duration) (<-chan time.Time, func()) {
	t := time.NewTicker(d)
	return t.C, t.Stop
}

// Handler returns an http.HandlerFunc that subscribes the client and streams
// every published event until the client disconnects, replaying buffered events
// after a Last-Event-ID when the broker is buffered. Options such as
// WithHeartbeat customize the stream. Drop it straight onto a route:
//
//	mux.Handle("/events", broker.Handler(sse.WithHeartbeat(15*time.Second)))
//
// It is a thin wrapper over NewHandler with the broker as the Source; subscribe
// happens before replay so no event is lost in the gap, and live events already
// delivered during replay are de-duplicated by sequence.
func (b *Broker) Handler(opts ...HandlerOption) http.HandlerFunc {
	return NewHandler(b, opts...)
}

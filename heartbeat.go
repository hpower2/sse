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
func (b *Broker) Handler(opts ...HandlerOption) http.HandlerFunc {
	cfg := handlerConfig{heartbeatText: "ping", newTicker: defaultTicker}
	for _, o := range opts {
		o(&cfg)
	}

	return func(w http.ResponseWriter, r *http.Request) {
		sw, err := NewWriter(w)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		// Subscribe to the live stream BEFORE reading the replay buffer so no
		// event published in between is lost. Events that the live channel
		// duplicates with the replay are filtered out by sequence below.
		events, cancel := b.Subscribe()
		defer cancel()

		// Determine the resume point. Prefer the Last-Event-ID HTTP header
		// (sent automatically by browsers on reconnect); fall back to the
		// lastEventId query parameter for clients that can't set headers.
		lastID := r.Header.Get("Last-Event-ID")
		if lastID == "" {
			lastID = r.URL.Query().Get("lastEventId")
		}

		var replayedThrough uint64
		var haveReplayHigh bool
		if replay, ok := b.Replay(lastID); ok {
			for _, e := range replay {
				if err := sw.Send(e); err != nil {
					return
				}
				if seq, ok := parseLastEventID(e.ID); ok {
					replayedThrough, haveReplayHigh = seq, true
				}
			}
		}

		// Optional heartbeat ticker.
		var beat <-chan time.Time
		if cfg.heartbeat > 0 {
			var stop func()
			beat, stop = cfg.newTicker(cfg.heartbeat)
			defer stop()
		}

		ctx := r.Context()
		for {
			select {
			case <-ctx.Done():
				return
			case <-beat:
				if err := sw.Comment(cfg.heartbeatText); err != nil {
					return
				}
			case e, ok := <-events:
				if !ok {
					return
				}
				// Skip live events already delivered during replay.
				if haveReplayHigh {
					if seq, ok := parseLastEventID(e.ID); ok && seq <= replayedThrough {
						continue
					}
				}
				if err := sw.Send(e); err != nil {
					return
				}
			}
		}
	}
}

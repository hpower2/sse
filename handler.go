package sse

import (
	"net/http"
	"time"
)

// Source is the minimal surface an SSE handler needs from a broker backend: a
// way to subscribe to live events and (optionally) replay buffered events after
// a Last-Event-ID. Both the in-process *Broker and external adapters (e.g. a
// Redis-backed broker) implement it, so NewHandler works with any backend.
type Source interface {
	// Subscribe returns a channel of live events and an unsubscribe func.
	Subscribe() (<-chan Event, func())
	// Replay returns buffered events after lastEventID for a reconnecting
	// client; ok is false when no replay is available or there is a gap.
	Replay(lastEventID string) (events []Event, ok bool)
}

// NewHandler builds an SSE http.HandlerFunc over any Source, applying the same
// Last-Event-ID replay and heartbeat behaviour as Broker.Handler. Use it to
// serve from a non-core backend:
//
//	mux.Handle("/events", sse.NewHandler(redisBroker, sse.WithHeartbeat(15*time.Second)))
func NewHandler(src Source, opts ...HandlerOption) http.HandlerFunc {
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

		events, cancel := src.Subscribe()
		defer cancel()

		lastID := r.Header.Get("Last-Event-ID")
		if lastID == "" {
			lastID = r.URL.Query().Get("lastEventId")
		}

		var replayedThrough uint64
		var haveReplayHigh bool
		if replay, ok := src.Replay(lastID); ok {
			for _, e := range replay {
				if err := sw.Send(e); err != nil {
					return
				}
				if seq, ok := parseLastEventID(e.ID); ok {
					replayedThrough, haveReplayHigh = seq, true
				}
			}
		}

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

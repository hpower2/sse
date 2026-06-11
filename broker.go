package sse

import (
	"net/http"
	"sync"
)

// Broker fans a stream of events out to all subscribed clients. It is safe for
// concurrent use: publish from anywhere, and each subscriber gets its own
// buffered channel. Slow subscribers that fill their buffer drop events rather
// than blocking the publisher (at-most-once per subscriber, newest-wins is the
// caller's choice via buffer size).
type Broker struct {
	mu      sync.RWMutex
	subs    map[chan Event]struct{}
	bufSize int
}

// NewBroker creates a Broker. perSubBuffer is the channel buffer each subscriber
// gets; larger buffers tolerate slower clients at the cost of memory.
func NewBroker(perSubBuffer int) *Broker {
	if perSubBuffer < 0 {
		perSubBuffer = 0
	}
	return &Broker{subs: map[chan Event]struct{}{}, bufSize: perSubBuffer}
}

// Subscribe registers a new subscriber and returns its event channel plus an
// unsubscribe function. Always call unsubscribe (e.g. via defer) to free the
// subscription.
func (b *Broker) Subscribe() (<-chan Event, func()) {
	ch := make(chan Event, b.bufSize)
	b.mu.Lock()
	b.subs[ch] = struct{}{}
	b.mu.Unlock()

	var once sync.Once
	cancel := func() {
		once.Do(func() {
			b.mu.Lock()
			delete(b.subs, ch)
			b.mu.Unlock()
			close(ch)
		})
	}
	return ch, cancel
}

// Publish delivers e to every current subscriber. Delivery to a subscriber whose
// buffer is full is skipped (non-blocking) so one slow client can't stall the rest.
func (b *Broker) Publish(e Event) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	for ch := range b.subs {
		select {
		case ch <- e:
		default: // subscriber buffer full; drop for this one
		}
	}
}

// Subscribers reports the current subscriber count.
func (b *Broker) Subscribers() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return len(b.subs)
}

// Handler returns an http.HandlerFunc that subscribes the client and streams
// every published event until the client disconnects. Drop it straight onto a
// route:
//
//	mux.Handle("/events", broker.Handler())
func (b *Broker) Handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		sw, err := NewWriter(w)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		events, cancel := b.Subscribe()
		defer cancel()

		ctx := r.Context()
		for {
			select {
			case <-ctx.Done():
				return
			case e, ok := <-events:
				if !ok {
					return
				}
				if err := sw.Send(e); err != nil {
					return
				}
			}
		}
	}
}

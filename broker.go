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
	ring    *ringBuffer // recent events for Last-Event-ID replay (never nil)
}

// NewBroker creates a Broker. perSubBuffer is the channel buffer each subscriber
// gets; larger buffers tolerate slower clients at the cost of memory. The
// returned broker keeps no replay history; use NewBufferedBroker to enable
// Last-Event-ID resumption.
func NewBroker(perSubBuffer int) *Broker {
	return NewBufferedBroker(perSubBuffer, 0)
}

// NewBufferedBroker creates a Broker that retains the last `replay` events per
// topic in a ring buffer. When a client (re)connects with a Last-Event-ID
// header, the Handler replays buffered events after that ID before switching to
// the live stream, so a brief disconnect loses no events. replay <= 0 disables
// resumption (equivalent to NewBroker).
func NewBufferedBroker(perSubBuffer, replay int) *Broker {
	if perSubBuffer < 0 {
		perSubBuffer = 0
	}
	return &Broker{
		subs:    map[chan Event]struct{}{},
		bufSize: perSubBuffer,
		ring:    newRingBuffer(replay),
	}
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
//
// If the broker was created with NewBufferedBroker, e is recorded in the replay
// ring buffer first; events without an ID are assigned a monotonic decimal ID so
// clients can resume from it via Last-Event-ID.
func (b *Broker) Publish(e Event) {
	e, _ = b.ring.add(e)
	b.mu.RLock()
	defer b.mu.RUnlock()
	for ch := range b.subs {
		select {
		case ch <- e:
		default: // subscriber buffer full; drop for this one
		}
	}
}

// Replay returns buffered events with a sequence after the given Last-Event-ID,
// in order, for replay to a reconnecting client. ok is false when the broker has
// no buffer or the requested ID is older than the oldest retained event (a gap
// the broker cannot fill). An empty or unparseable lastEventID yields ok=false.
func (b *Broker) Replay(lastEventID string) (events []Event, ok bool) {
	seq, parsed := parseLastEventID(lastEventID)
	if !parsed {
		return nil, false
	}
	return b.ring.after(seq)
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

		ctx := r.Context()
		for {
			select {
			case <-ctx.Done():
				return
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

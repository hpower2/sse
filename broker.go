package sse

import (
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

// Handler is defined in heartbeat.go (it accepts HandlerOptions such as
// WithHeartbeat).

package sse

import (
	"strconv"
	"sync"
)

// ringBuffer is a fixed-capacity ring of recent events used for Last-Event-ID
// replay. Each event stored gets a monotonically increasing sequence number;
// the buffer keeps only the most recent `cap` events. It is safe for concurrent
// use.
type ringBuffer struct {
	mu   sync.RWMutex
	buf  []bufferedEvent
	cap  int
	next uint64 // next sequence number to assign (1-based)
}

type bufferedEvent struct {
	seq uint64
	ev  Event
}

// newRingBuffer creates a ring buffer holding the last `capacity` events. A
// capacity <= 0 disables buffering (Add stores nothing, After returns nothing).
func newRingBuffer(capacity int) *ringBuffer {
	if capacity < 0 {
		capacity = 0
	}
	return &ringBuffer{cap: capacity, next: 1}
}

// add records e and returns the sequence number assigned to it. If the event
// has no ID, one is assigned (the decimal sequence number) so clients can use
// it as a Last-Event-ID. The (possibly updated) event is returned for delivery.
func (r *ringBuffer) add(e Event) (Event, uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()

	seq := r.next
	r.next++
	if e.ID == "" {
		e.ID = strconv.FormatUint(seq, 10)
	}
	if r.cap == 0 {
		return e, seq
	}
	r.buf = append(r.buf, bufferedEvent{seq: seq, ev: e})
	if len(r.buf) > r.cap {
		// Drop the oldest entries to stay within capacity.
		r.buf = append(r.buf[:0], r.buf[len(r.buf)-r.cap:]...)
	}
	return e, seq
}

// after returns a copy of all buffered events whose sequence number is strictly
// greater than lastSeq, in order. ok is false when lastSeq is older than the
// oldest retained event (a gap — the caller cannot guarantee no missed events).
func (r *ringBuffer) after(lastSeq uint64) (events []Event, ok bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if len(r.buf) == 0 {
		// Nothing buffered. Resumable only if the client is fully caught up,
		// i.e. lastSeq is the last sequence we assigned (next-1) or newer.
		return nil, lastSeq+1 >= r.next
	}
	oldest := r.buf[0].seq
	// If the requested position predates our oldest retained event, there is a
	// gap we cannot fill — unless the client is exactly at oldest-1.
	if lastSeq+1 < oldest {
		return nil, false
	}
	for _, be := range r.buf {
		if be.seq > lastSeq {
			events = append(events, be.ev)
		}
	}
	return events, true
}

// parseLastEventID parses a decimal Last-Event-ID into a sequence number. It
// returns ok=false when the value is empty or not a number this buffer issued.
func parseLastEventID(id string) (uint64, bool) {
	if id == "" {
		return 0, false
	}
	n, err := strconv.ParseUint(id, 10, 64)
	if err != nil {
		return 0, false
	}
	return n, true
}

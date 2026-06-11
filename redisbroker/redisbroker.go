// Package redisbroker provides a Redis pub/sub-backed broker for the sse
// toolkit. Multiple app instances that share one Redis can publish to and
// subscribe from the same logical stream, so a client can connect to any node
// and see every event. It implements the sse.Source surface, so sse.NewHandler
// serves it directly.
package redisbroker

import (
	"context"
	"encoding/json"
	"strconv"
	"sync"
	"time"

	"github.com/hpower2/sse"
	"github.com/redis/go-redis/v9"
)

// Broker is an sse.Source backed by Redis pub/sub. Events published via Publish
// are JSON-encoded and PUBLISHed to a Redis channel; every Subscribe opens a
// Redis subscription and decodes events back. A per-instance ring buffer
// retains recent events delivered through this instance for Last-Event-ID
// replay on reconnect to the same node.
type Broker struct {
	rdb     *redis.Client
	channel string

	// id assignment + replay
	mu    sync.Mutex
	seq   uint64
	ring  []ringItem
	cap   int
	idGen func() (string, uint64) // assigns the next id+seq

	bufSize int

	// background context controlling subscriptions started by this broker
	bgCtx    context.Context
	bgCancel context.CancelFunc
}

type ringItem struct {
	seq uint64
	ev  sse.Event
}

// Options configure a Broker.
type Options struct {
	// Channel is the Redis pub/sub channel name (default "sse:events").
	Channel string
	// PerSubBuffer is the buffer size of each subscriber's channel (default 16).
	PerSubBuffer int
	// Replay is how many recent events to retain per instance for
	// Last-Event-ID replay (default 0, disabled).
	Replay int
}

// New creates a Broker over the given Redis client.
func New(rdb *redis.Client, opts Options) *Broker {
	if opts.Channel == "" {
		opts.Channel = "sse:events"
	}
	if opts.PerSubBuffer <= 0 {
		opts.PerSubBuffer = 16
	}
	if opts.Replay < 0 {
		opts.Replay = 0
	}
	ctx, cancel := context.WithCancel(context.Background())
	b := &Broker{
		rdb:      rdb,
		channel:  opts.Channel,
		cap:      opts.Replay,
		bufSize:  opts.PerSubBuffer,
		bgCtx:    ctx,
		bgCancel: cancel,
	}
	return b
}

// Close cancels all subscriptions started by this broker.
func (b *Broker) Close() error {
	b.bgCancel()
	return nil
}

// wireEvent is the JSON envelope published to Redis.
type wireEvent struct {
	ID      string `json:"id,omitempty"`
	Type    string `json:"type,omitempty"`
	Data    string `json:"data,omitempty"`
	RetryMS int64  `json:"retry_ms,omitempty"`
}

func toWire(e sse.Event) wireEvent {
	return wireEvent{ID: e.ID, Type: e.Type, Data: e.Data, RetryMS: e.Retry.Milliseconds()}
}

func (w wireEvent) toEvent() sse.Event {
	return sse.Event{ID: w.ID, Type: w.Type, Data: w.Data, Retry: time.Duration(w.RetryMS) * time.Millisecond}
}

// Publish assigns a monotonic id (when absent), records the event in the local
// replay ring, and PUBLISHes it to Redis so every instance's subscribers — on
// this node and others — receive it.
func (b *Broker) Publish(ctx context.Context, e sse.Event) error {
	b.mu.Lock()
	b.seq++
	seq := b.seq
	if e.ID == "" {
		e.ID = strconv.FormatUint(seq, 10)
	}
	if b.cap > 0 {
		b.ring = append(b.ring, ringItem{seq: seq, ev: e})
		if len(b.ring) > b.cap {
			b.ring = append(b.ring[:0], b.ring[len(b.ring)-b.cap:]...)
		}
	}
	b.mu.Unlock()

	payload, err := json.Marshal(toWire(e))
	if err != nil {
		return err
	}
	return b.rdb.Publish(ctx, b.channel, payload).Err()
}

// Subscribe opens a Redis subscription and returns a channel of decoded events
// plus an unsubscribe func. It implements sse.Source.
func (b *Broker) Subscribe() (<-chan sse.Event, func()) {
	ctx, cancel := context.WithCancel(b.bgCtx)
	pubsub := b.rdb.Subscribe(ctx, b.channel)
	out := make(chan sse.Event, b.bufSize)

	var once sync.Once
	unsub := func() {
		once.Do(func() {
			cancel()
			_ = pubsub.Close()
		})
	}

	go func() {
		defer close(out)
		// Wait for the subscription to be established so no early publish is
		// missed by callers that publish right after Subscribe returns.
		if _, err := pubsub.Receive(ctx); err != nil {
			return
		}
		ch := pubsub.Channel()
		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-ch:
				if !ok {
					return
				}
				var w wireEvent
				if err := json.Unmarshal([]byte(msg.Payload), &w); err != nil {
					continue
				}
				select {
				case out <- w.toEvent():
				case <-ctx.Done():
					return
				default: // slow subscriber: drop rather than block fan-out
				}
			}
		}
	}()

	return out, unsub
}

// Replay returns locally-buffered events after lastEventID for a reconnecting
// client; ok is false when there is no buffer or the requested id predates the
// oldest retained event. It implements sse.Source.
func (b *Broker) Replay(lastEventID string) ([]sse.Event, bool) {
	if lastEventID == "" {
		return nil, false
	}
	last, err := strconv.ParseUint(lastEventID, 10, 64)
	if err != nil {
		return nil, false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.ring) == 0 {
		return nil, last >= b.seq
	}
	oldest := b.ring[0].seq
	if last+1 < oldest {
		return nil, false
	}
	var out []sse.Event
	for _, it := range b.ring {
		if it.seq > last {
			out = append(out, it.ev)
		}
	}
	return out, true
}

var _ sse.Source = (*Broker)(nil)

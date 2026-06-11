package redisbroker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/hpower2/sse"
	"github.com/redis/go-redis/v9"
)

func newTestRedis(t *testing.T) *redis.Client {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis: %v", err)
	}
	t.Cleanup(mr.Close)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

func recv(t *testing.T, ch <-chan sse.Event) sse.Event {
	t.Helper()
	select {
	case e := <-ch:
		return e
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for event")
		return sse.Event{}
	}
}

// TestPubSubFanOutAcrossInstances proves two independent Broker instances over
// the same Redis share one logical stream: a publish on one is seen by a
// subscriber on the other.
func TestPubSubFanOutAcrossInstances(t *testing.T) {
	rdb := newTestRedis(t)

	pub := New(rdb, Options{Channel: "ch"})
	defer pub.Close()
	sub := New(rdb, Options{Channel: "ch"})
	defer sub.Close()

	ch1, c1 := sub.Subscribe()
	defer c1()
	ch2, c2 := sub.Subscribe()
	defer c2()
	// Give subscriptions a moment to register with Redis.
	time.Sleep(50 * time.Millisecond)

	if err := pub.Publish(context.Background(), sse.Event{Data: "hello"}); err != nil {
		t.Fatalf("publish: %v", err)
	}

	for i, ch := range []<-chan sse.Event{ch1, ch2} {
		e := recv(t, ch)
		if e.Data != "hello" {
			t.Fatalf("sub %d got %q", i, e.Data)
		}
		if e.ID == "" {
			t.Fatalf("sub %d got empty id", i)
		}
	}
}

// TestReplayBuffer checks Last-Event-ID replay from the per-instance ring.
func TestReplayBuffer(t *testing.T) {
	rdb := newTestRedis(t)
	b := New(rdb, Options{Channel: "ch", Replay: 8})
	defer b.Close()

	for i := 0; i < 4; i++ {
		if err := b.Publish(context.Background(), sse.Event{Data: "x"}); err != nil {
			t.Fatal(err)
		}
	}
	// Ids are 1..4; replay after 2 -> events with seq 3,4.
	got, ok := b.Replay("2")
	if !ok {
		t.Fatalf("replay ok=false")
	}
	if len(got) != 2 || got[0].ID != "3" || got[1].ID != "4" {
		t.Fatalf("replay = %+v", got)
	}
	// Older than oldest retained when buffer is full would be a gap; here all
	// retained, so replay("0") returns all four.
	if got, ok := b.Replay("0"); !ok || len(got) != 4 {
		t.Fatalf("replay(0) = %+v ok=%v", got, ok)
	}
}

// TestHandlerOverRedis wires the Redis broker into sse.NewHandler and reads the
// SSE stream over HTTP.
func TestHandlerOverRedis(t *testing.T) {
	rdb := newTestRedis(t)
	b := New(rdb, Options{Channel: "ch", Replay: 8})
	defer b.Close()

	srv := httptest.NewServer(sse.NewHandler(b))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	// Wait for the subscription to register, then publish.
	time.Sleep(80 * time.Millisecond)
	if err := b.Publish(context.Background(), sse.Event{Type: "tick", Data: "1"}); err != nil {
		t.Fatal(err)
	}

	buf := make([]byte, 512)
	done := make(chan string, 1)
	go func() {
		n, _ := resp.Body.Read(buf)
		done <- string(buf[:n])
	}()
	select {
	case chunk := <-done:
		if !strings.Contains(chunk, "event: tick") || !strings.Contains(chunk, "data: 1") {
			t.Fatalf("unexpected chunk: %q", chunk)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out reading SSE stream")
	}
}

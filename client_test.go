package sse

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestClientParsesFrames(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sw, err := NewWriter(w)
		if err != nil {
			t.Errorf("writer: %v", err)
			return
		}
		_ = sw.Comment("hello") // should be ignored by client
		_ = sw.Send(Event{ID: "1", Type: "greet", Data: "hi\nthere"})
		_ = sw.Send(Event{ID: "2", Data: "bye"})
	}))
	defer srv.Close()

	c := &Client{URL: srv.URL}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	ch := c.Subscribe(ctx)

	e1 := <-ch
	if e1.ID != "1" || e1.Type != "greet" || e1.Data != "hi\nthere" {
		t.Fatalf("event1 = %+v", e1)
	}
	e2 := <-ch
	if e2.ID != "2" || e2.Data != "bye" {
		t.Fatalf("event2 = %+v", e2)
	}
}

// TestClientReconnectResumesFromLastEventID forces the server to drop the
// connection after the first event; the client must reconnect, send the right
// Last-Event-ID header, and continue receiving without missing or duplicating.
func TestClientReconnectResumesFromLastEventID(t *testing.T) {
	var mu sync.Mutex
	conns := 0
	gotLastEventIDs := []string{}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		conns++
		n := conns
		gotLastEventIDs = append(gotLastEventIDs, r.Header.Get("Last-Event-ID"))
		mu.Unlock()

		sw, err := NewWriter(w)
		if err != nil {
			t.Errorf("writer: %v", err)
			return
		}
		if n == 1 {
			// First connection: send one event then close to force reconnect.
			_ = sw.Send(Event{ID: "10", Data: "first"})
			return
		}
		// Second connection onward: send the next event and keep open.
		_ = sw.Send(Event{ID: "11", Data: "second"})
		<-r.Context().Done()
	}))
	defer srv.Close()

	c := &Client{URL: srv.URL, MinBackoff: 5 * time.Millisecond, MaxBackoff: 20 * time.Millisecond}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	ch := c.Subscribe(ctx)

	e1 := <-ch
	if e1.Data != "first" || e1.ID != "10" {
		t.Fatalf("event1 = %+v", e1)
	}
	e2 := <-ch
	if e2.Data != "second" || e2.ID != "11" {
		t.Fatalf("event2 = %+v", e2)
	}

	cancel()
	// Drain until closed so the goroutine exits cleanly.
	for range ch {
	}

	mu.Lock()
	defer mu.Unlock()
	if conns < 2 {
		t.Fatalf("expected at least 2 connections (forced reconnect), got %d", conns)
	}
	// First connection has no Last-Event-ID; the reconnection must carry "10".
	if gotLastEventIDs[0] != "" {
		t.Fatalf("first connection sent Last-Event-ID=%q want empty", gotLastEventIDs[0])
	}
	if gotLastEventIDs[1] != "10" {
		t.Fatalf("reconnect sent Last-Event-ID=%q want 10", gotLastEventIDs[1])
	}
}

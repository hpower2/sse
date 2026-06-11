package sse

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestEncodeBasic(t *testing.T) {
	got := string(Event{Type: "ping", Data: "hello"}.Encode())
	want := "event: ping\ndata: hello\n\n"
	if got != want {
		t.Fatalf("got %q want %q", got, want)
	}
}

func TestEncodeMultilineAndFields(t *testing.T) {
	got := string(Event{ID: "7", Data: "line1\nline2", Retry: 3 * time.Second}.Encode())
	want := "id: 7\nretry: 3000\ndata: line1\ndata: line2\n\n"
	if got != want {
		t.Fatalf("got %q want %q", got, want)
	}
}

func TestEncodeSanitizesInjection(t *testing.T) {
	// A newline in a single-line field (ID) must not create a new SSE field line.
	got := string(Event{ID: "a\nevent: hijack", Data: "x"}.Encode())
	for _, ln := range strings.Split(got, "\n") {
		if strings.HasPrefix(ln, "event:") {
			t.Fatalf("injection created a field line: %q in %q", ln, got)
		}
	}
}

func TestBrokerFanOut(t *testing.T) {
	b := NewBroker(4)
	c1, cancel1 := b.Subscribe()
	c2, cancel2 := b.Subscribe()
	defer cancel1()
	defer cancel2()

	if b.Subscribers() != 2 {
		t.Fatalf("subscribers=%d want 2", b.Subscribers())
	}
	b.Publish(Event{Data: "hi"})

	for i, ch := range []<-chan Event{c1, c2} {
		select {
		case e := <-ch:
			if e.Data != "hi" {
				t.Fatalf("sub %d got %q", i, e.Data)
			}
		case <-time.After(time.Second):
			t.Fatalf("sub %d timed out", i)
		}
	}
}

func TestBrokerUnsubscribe(t *testing.T) {
	b := NewBroker(1)
	_, cancel := b.Subscribe()
	cancel()
	if b.Subscribers() != 0 {
		t.Fatalf("subscribers=%d want 0 after cancel", b.Subscribers())
	}
}

func TestHandlerStreamsThenDisconnect(t *testing.T) {
	b := NewBroker(8)
	srv := httptest.NewServer(b.Handler())
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content-type %q", ct)
	}

	deadline := time.Now().Add(time.Second)
	for b.Subscribers() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	b.Publish(Event{Type: "tick", Data: "1"})

	buf := make([]byte, 256)
	n, err := resp.Body.Read(buf)
	if err != nil {
		t.Fatal(err)
	}
	chunk := string(buf[:n])
	if !strings.Contains(chunk, "event: tick") || !strings.Contains(chunk, "data: 1") {
		t.Fatalf("unexpected stream chunk: %q", chunk)
	}
	cancel()
}

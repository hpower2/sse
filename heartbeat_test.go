package sse

import (
	"bufio"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// TestHeartbeatFakeClock drives the heartbeat with an injected ticker channel so
// the test controls exactly when beats fire, with no real time dependence.
func TestHeartbeatFakeClock(t *testing.T) {
	b := NewBroker(8)

	beats := make(chan time.Time)
	stopped := make(chan struct{})
	fake := func(time.Duration) (<-chan time.Time, func()) {
		return beats, func() { close(stopped) }
	}

	h := b.Handler(WithHeartbeat(time.Hour), WithHeartbeatText("hb"), withTicker(fake))
	srv := httptest.NewServer(h)
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	for b.Subscribers() == 0 {
		time.Sleep(2 * time.Millisecond)
	}

	br := bufio.NewReader(resp.Body)
	// Fire two beats; each should produce a ": hb" comment frame.
	for i := 0; i < 2; i++ {
		beats <- time.Now()
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("read heartbeat %d: %v", i, err)
		}
		if !strings.HasPrefix(line, ": hb") {
			t.Fatalf("heartbeat %d frame = %q want ': hb'", i, line)
		}
		// consume the trailing blank line of the comment frame
		if _, err := br.ReadString('\n'); err != nil {
			t.Fatalf("read blank line: %v", err)
		}
	}

	// Disconnect must stop the ticker.
	cancel()
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("ticker not stopped on client disconnect")
	}
}

// TestHeartbeatShortInterval exercises the real time.Ticker path with a short
// interval and asserts a comment frame arrives.
func TestHeartbeatShortInterval(t *testing.T) {
	b := NewBroker(8)
	srv := httptest.NewServer(b.Handler(WithHeartbeat(10 * time.Millisecond)))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	br := bufio.NewReader(resp.Body)
	line, err := br.ReadString('\n')
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if !strings.HasPrefix(line, ": ping") {
		t.Fatalf("frame = %q want ': ping'", line)
	}
}

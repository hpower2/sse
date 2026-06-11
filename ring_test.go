package sse

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestRingBufferAssignsMonotonicIDs(t *testing.T) {
	r := newRingBuffer(3)
	e1, s1 := r.add(Event{Data: "a"})
	e2, s2 := r.add(Event{Data: "b"})
	if s1 != 1 || s2 != 2 {
		t.Fatalf("seqs = %d,%d want 1,2", s1, s2)
	}
	if e1.ID != "1" || e2.ID != "2" {
		t.Fatalf("ids = %q,%q want 1,2", e1.ID, e2.ID)
	}
}

func TestRingBufferAfterAndEviction(t *testing.T) {
	r := newRingBuffer(3)
	for i := 0; i < 5; i++ {
		r.add(Event{Data: strconv.Itoa(i)})
	}
	// Only seq 3,4,5 retained (cap 3). After(3) -> 4,5.
	got, ok := r.after(3)
	if !ok {
		t.Fatalf("after(3) ok=false, want true")
	}
	if len(got) != 2 || got[0].Data != "3" || got[1].Data != "4" {
		t.Fatalf("after(3) = %+v", got)
	}
	// after(1) predates oldest retained (3) -> gap.
	if _, ok := r.after(1); ok {
		t.Fatalf("after(1) ok=true, want false (gap)")
	}
	// after(5) caught up -> empty, ok.
	got, ok = r.after(5)
	if !ok || len(got) != 0 {
		t.Fatalf("after(5) = %+v ok=%v", got, ok)
	}
}

func TestRingBufferDisabled(t *testing.T) {
	r := newRingBuffer(0)
	e, seq := r.add(Event{Data: "x"})
	if seq != 1 || e.ID != "1" {
		t.Fatalf("add = %q seq=%d", e.ID, seq)
	}
	// Caught up at seq 1 -> ok with no events.
	if got, ok := r.after(1); !ok || len(got) != 0 {
		t.Fatalf("after(1)=%v ok=%v", got, ok)
	}
	// Anything older is a gap (nothing buffered).
	if _, ok := r.after(0); ok {
		t.Fatalf("after(0) ok=true want false")
	}
}

// readEvents reads SSE frames from r until n events are collected or ctx
// expires, returning the list of (id, data) pairs.
func readEvents(t *testing.T, ctx context.Context, body *bufio.Reader, n int) [][2]string {
	t.Helper()
	out := make([][2]string, 0, n)
	var curID, curData string
	lines := make(chan string)
	go func() {
		for {
			line, err := body.ReadString('\n')
			if err != nil {
				close(lines)
				return
			}
			lines <- line
		}
	}()
	for len(out) < n {
		select {
		case <-ctx.Done():
			return out
		case line, ok := <-lines:
			if !ok {
				return out
			}
			line = strings.TrimRight(line, "\n")
			switch {
			case strings.HasPrefix(line, "id: "):
				curID = strings.TrimPrefix(line, "id: ")
			case strings.HasPrefix(line, "data: "):
				curData = strings.TrimPrefix(line, "data: ")
			case line == "": // dispatch
				if curData != "" || curID != "" {
					out = append(out, [2]string{curID, curData})
					curID, curData = "", ""
				}
			}
		}
	}
	return out
}

// TestReplayReconnectNoGapNoDup simulates a client that connects, receives some
// events, disconnects, then reconnects with Last-Event-ID and must receive every
// event published during the gap exactly once, with no duplicates.
func TestReplayReconnectNoGapNoDup(t *testing.T) {
	b := NewBufferedBroker(16, 32)
	srv := httptest.NewServer(b.Handler())
	defer srv.Close()

	waitSubs := func(want int) {
		deadline := time.Now().Add(2 * time.Second)
		for b.Subscribers() != want && time.Now().Before(deadline) {
			time.Sleep(2 * time.Millisecond)
		}
	}

	// --- First connection ---
	ctx1, cancel1 := context.WithCancel(context.Background())
	req1, _ := http.NewRequestWithContext(ctx1, http.MethodGet, srv.URL, nil)
	resp1, err := http.DefaultClient.Do(req1)
	if err != nil {
		t.Fatal(err)
	}
	waitSubs(1)

	for i := 0; i < 3; i++ {
		b.Publish(Event{Data: fmt.Sprintf("e%d", i)})
	}
	got1 := readEvents(t, ctx1, bufio.NewReader(resp1.Body), 3)
	if len(got1) != 3 {
		t.Fatalf("first connection got %d events: %+v", len(got1), got1)
	}
	lastID := got1[len(got1)-1][0]
	if lastID == "" {
		t.Fatalf("no id on last event: %+v", got1)
	}

	// --- Disconnect ---
	cancel1()
	resp1.Body.Close()
	waitSubs(0)

	// Events published WHILE the client is gone.
	for i := 3; i < 7; i++ {
		b.Publish(Event{Data: fmt.Sprintf("e%d", i)})
	}

	// --- Reconnect with Last-Event-ID ---
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	req2, _ := http.NewRequestWithContext(ctx2, http.MethodGet, srv.URL, nil)
	req2.Header.Set("Last-Event-ID", lastID)
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	defer resp2.Body.Close()
	waitSubs(1)

	// A live event after reconnect, to prove the stream is live too.
	b.Publish(Event{Data: "e7"})

	// Expect e3..e7 (replayed missed + live), exactly once, no dups.
	got2 := readEvents(t, ctx2, bufio.NewReader(resp2.Body), 5)
	if len(got2) != 5 {
		t.Fatalf("reconnect got %d events: %+v", len(got2), got2)
	}
	wantData := []string{"e3", "e4", "e5", "e6", "e7"}
	seen := map[string]int{}
	for i, ev := range got2 {
		if ev[1] != wantData[i] {
			t.Fatalf("event %d = %q want %q (all: %+v)", i, ev[1], wantData[i], got2)
		}
		seen[ev[1]]++
	}
	for d, c := range seen {
		if c != 1 {
			t.Fatalf("event %q delivered %d times (want 1)", d, c)
		}
	}
}

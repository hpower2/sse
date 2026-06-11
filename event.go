// Package sse provides a small, correct Server-Sent Events toolkit for Go:
// a spec-compliant event encoder, a flushing response Writer, and a Broker for
// fan-out to many connected clients. SSE is the transport behind live dashboards,
// notifications, and LLM token streaming — a plain HTTP response that stays open
// and pushes text events, with automatic browser reconnection built in.
package sse

import (
	"strings"
	"time"
)

// Event is a single Server-Sent Event.
type Event struct {
	ID    string        // optional; echoed to the client as the Last-Event-ID
	Type  string        // optional event name (the JS "event:" field); default message
	Data  string        // payload; multi-line data is encoded as multiple data: lines
	Retry time.Duration // optional client reconnection hint
}

// Encode renders the event in SSE wire format, terminated by the blank line
// that dispatches it. A zero Event encodes as an empty data line.
func (e Event) Encode() []byte {
	var b strings.Builder
	if e.ID != "" {
		b.WriteString("id: ")
		b.WriteString(sanitize(e.ID))
		b.WriteByte('\n')
	}
	if e.Type != "" {
		b.WriteString("event: ")
		b.WriteString(sanitize(e.Type))
		b.WriteByte('\n')
	}
	if e.Retry > 0 {
		b.WriteString("retry: ")
		b.WriteString(itoa(e.Retry.Milliseconds()))
		b.WriteByte('\n')
	}
	// Per spec, each line of data is its own "data:" field.
	for _, line := range strings.Split(e.Data, "\n") {
		b.WriteString("data: ")
		b.WriteString(line)
		b.WriteByte('\n')
	}
	b.WriteByte('\n') // blank line dispatches the event
	return []byte(b.String())
}

// sanitize strips CR/LF from single-line fields so they can't inject extra
// SSE fields or terminate the event early.
func sanitize(s string) string {
	return strings.NewReplacer("\r", "", "\n", "").Replace(s)
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

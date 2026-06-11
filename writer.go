package sse

import (
	"errors"
	"net/http"
)

// ErrUnsupported is returned by NewWriter when the ResponseWriter cannot stream
// (it does not implement http.Flusher).
var ErrUnsupported = errors.New("sse: ResponseWriter does not support flushing")

// Writer streams events to a single HTTP client. It sets the SSE response
// headers on creation and flushes after every event so data reaches the client
// immediately rather than sitting in a buffer.
type Writer struct {
	w       http.ResponseWriter
	flusher http.Flusher
}

// NewWriter prepares w for streaming and writes the SSE headers. It returns
// ErrUnsupported if the writer can't flush.
func NewWriter(w http.ResponseWriter) (*Writer, error) {
	f, ok := w.(http.Flusher)
	if !ok {
		return nil, ErrUnsupported
	}
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no") // disable proxy buffering (nginx)
	w.WriteHeader(http.StatusOK)
	f.Flush()
	return &Writer{w: w, flusher: f}, nil
}

// Send encodes and flushes a single event.
func (sw *Writer) Send(e Event) error {
	if _, err := sw.w.Write(e.Encode()); err != nil {
		return err
	}
	sw.flusher.Flush()
	return nil
}

// Comment writes an SSE comment line (":text"). Useful as a keep-alive ping to
// stop idle proxies from closing the connection.
func (sw *Writer) Comment(text string) error {
	if _, err := sw.w.Write([]byte(": " + sanitize(text) + "\n\n")); err != nil {
		return err
	}
	sw.flusher.Flush()
	return nil
}

package sse

import (
	"bufio"
	"context"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Client is a minimal Server-Sent Events client. It connects to an SSE
// endpoint, parses the wire format into Events, tracks the Last-Event-ID, and
// auto-reconnects with backoff. It uses only net/http and is safe to use from a
// single goroutine (the one ranging over Subscribe's channel).
type Client struct {
	URL string

	// HTTPClient is used for requests; defaults to http.DefaultClient. Note its
	// Timeout must be zero for long-lived streams.
	HTTPClient *http.Client

	// Header is added to every (re)connection request.
	Header http.Header

	// MinBackoff/MaxBackoff bound the reconnection delay. The delay doubles on
	// each consecutive failure and resets after a successful connection. The
	// server may override the initial value via a retry: field.
	MinBackoff time.Duration
	MaxBackoff time.Duration

	// LastEventID seeds the Last-Event-ID header sent on the first connection;
	// it is updated as events with IDs arrive.
	LastEventID string

	// OnReconnect, if set, is called before each reconnection attempt with the
	// attempt number (1-based) and the delay about to be slept.
	OnReconnect func(attempt int, delay time.Duration)
}

func (c *Client) minBackoff() time.Duration {
	if c.MinBackoff > 0 {
		return c.MinBackoff
	}
	return 200 * time.Millisecond
}

func (c *Client) maxBackoff() time.Duration {
	if c.MaxBackoff > 0 {
		return c.MaxBackoff
	}
	return 5 * time.Second
}

func (c *Client) httpClient() *http.Client {
	if c.HTTPClient != nil {
		return c.HTTPClient
	}
	return http.DefaultClient
}

// Subscribe connects and streams events on the returned channel until ctx is
// cancelled, reconnecting automatically with backoff on any error or clean EOF.
// The channel is closed when ctx is done. Each delivered Event reflects parsed
// id/event/data fields; the client's LastEventID is updated as ids arrive so a
// reconnect resumes from the right place.
func (c *Client) Subscribe(ctx context.Context) <-chan Event {
	out := make(chan Event)
	go func() {
		defer close(out)
		attempt := 0
		backoff := c.minBackoff()
		retryOverride := time.Duration(0)
		for {
			if ctx.Err() != nil {
				return
			}
			if attempt > 0 {
				delay := backoff
				if retryOverride > 0 {
					delay = retryOverride
				}
				if c.OnReconnect != nil {
					c.OnReconnect(attempt, delay)
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(delay):
				}
			}
			attempt++

			retry, err := c.stream(ctx, out)
			if retry > 0 {
				retryOverride = retry
			}
			if err == nil {
				// Clean EOF: reset backoff and reconnect promptly.
				backoff = c.minBackoff()
				continue
			}
			if ctx.Err() != nil {
				return
			}
			// Failure: exponential backoff up to the cap.
			backoff *= 2
			if backoff > c.maxBackoff() {
				backoff = c.maxBackoff()
			}
		}
	}()
	return out
}

// stream performs one connection and parses events onto out until the stream
// ends. It returns the most recent server-suggested retry interval (0 if none)
// and any connection/transport error (nil on a clean EOF).
func (c *Client) stream(ctx context.Context, out chan<- Event) (time.Duration, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.URL, nil)
	if err != nil {
		return 0, err
	}
	for k, vs := range c.Header {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Cache-Control", "no-cache")
	if c.LastEventID != "" {
		req.Header.Set("Last-Event-ID", c.LastEventID)
	}

	resp, err := c.httpClient().Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, &httpStatusError{Code: resp.StatusCode}
	}

	var retrySuggestion time.Duration
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)

	var ev Event
	var data []string
	dispatch := func() {
		if len(data) == 0 && ev.ID == "" && ev.Type == "" {
			return
		}
		ev.Data = strings.Join(data, "\n")
		if ev.ID != "" {
			c.LastEventID = ev.ID
		}
		select {
		case out <- ev:
		case <-ctx.Done():
		}
		ev = Event{}
		data = nil
	}

	for sc.Scan() {
		line := sc.Text()
		switch {
		case line == "":
			dispatch()
		case strings.HasPrefix(line, ":"):
			// comment / heartbeat — ignore
		default:
			field, value := splitField(line)
			switch field {
			case "id":
				// Per spec, an id field with no NUL resets the last event id.
				ev.ID = value
			case "event":
				ev.Type = value
			case "data":
				data = append(data, value)
			case "retry":
				if ms, err := strconv.Atoi(value); err == nil && ms >= 0 {
					retrySuggestion = time.Duration(ms) * time.Millisecond
				}
			}
		}
	}
	if err := sc.Err(); err != nil {
		return retrySuggestion, err
	}
	return retrySuggestion, nil
}

// splitField splits an SSE line into field name and value, trimming a single
// leading space from the value per the spec.
func splitField(line string) (field, value string) {
	if i := strings.IndexByte(line, ':'); i >= 0 {
		field = line[:i]
		value = line[i+1:]
		value = strings.TrimPrefix(value, " ")
		return field, value
	}
	// A line with no colon is a field name with an empty value.
	return line, ""
}

type httpStatusError struct{ Code int }

func (e *httpStatusError) Error() string {
	return "sse: unexpected status " + strconv.Itoa(e.Code)
}

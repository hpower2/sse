package sse_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"

	"github.com/hpower2/sse"
)

// llmTokenHandler returns an http.Handler that streams a (simulated) LLM
// completion to the client token-by-token as SSE events, then a final "done"
// event. A real implementation would range over a model SDK's token channel;
// here we split a fixed string to keep the example hermetic.
//
// Each token is sent as an event named "token"; the terminal event is named
// "done". The SSE writer flushes after every token so the client sees output
// stream in, exactly as a chat UI would.
func llmTokenHandler(prompt string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		sw, err := sse.NewWriter(w)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		// Simulated model output for the prompt.
		completion := "Hello, I am a streaming language model."
		tokens := strings.Fields(completion)

		ctx := r.Context()
		for i, tok := range tokens {
			select {
			case <-ctx.Done(): // client hung up mid-generation
				return
			default:
			}
			if err := sw.Send(sse.Event{
				ID:   fmt.Sprintf("%d", i+1),
				Type: "token",
				Data: tok,
			}); err != nil {
				return
			}
		}
		_ = sw.Send(sse.Event{Type: "done", Data: "stop"})
	}
}

// Example_llmTokenStreaming wires the simulated token endpoint to an httptest
// server and consumes it with the built-in sse.Client, reassembling the tokens
// into the final completion — the shape of a browser or service streaming a
// model's output over SSE.
func Example_llmTokenStreaming() {
	srv := httptest.NewServer(llmTokenHandler("hi"))
	defer srv.Close()

	c := &sse.Client{URL: srv.URL}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	var words []string
	for ev := range c.Subscribe(ctx) {
		if ev.Type == "done" {
			break
		}
		words = append(words, ev.Data)
	}
	fmt.Println(strings.Join(words, " "))

	// Output:
	// Hello, I am a streaming language model.
}

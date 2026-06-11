# sse

A small, correct Server-Sent Events toolkit for Go: a spec-compliant event encoder, a flushing response `Writer`, and a `Broker` for fan-out to many clients.

SSE is a plain HTTP response that stays open and streams text events, with automatic browser reconnection built in. It's the transport behind live dashboards, notification feeds, and — increasingly — **LLM token streaming**. Go's standard library gives you the raw pieces but no ergonomics; this fills that gap without dragging in a framework.

## One client

```go
func handler(w http.ResponseWriter, r *http.Request) {
    sw, err := sse.NewWriter(w) // sets headers, checks flushing
    if err != nil {
        http.Error(w, err.Error(), http.StatusInternalServerError)
        return
    }
    for token := range llm.Stream(r.Context(), prompt) {
        if err := sw.Send(sse.Event{Type: "token", Data: token}); err != nil {
            return // client went away
        }
    }
    sw.Send(sse.Event{Type: "done", Data: "[DONE]"})
}
```

## Many clients (pub/sub fan-out)

```go
broker := sse.NewBroker(16) // per-subscriber buffer
mux.Handle("/events", broker.Handler())

// from anywhere:
broker.Publish(sse.Event{Type: "price", Data: `{"BTC":64210}`})
```

`Handler()` subscribes the client, streams every published event, and cleans up on disconnect. Publishing is non-blocking: a slow client that fills its buffer drops events instead of stalling everyone else.

## Correctness details that are easy to get wrong

- **Flushing**: `NewWriter` verifies `http.Flusher` and flushes after every event, so data isn't stuck in a buffer.
- **Multi-line data**: a `Data` containing `\n` is encoded as multiple `data:` lines per the spec, not one broken field.
- **Injection-safe**: CR/LF in `ID`/`Type` is stripped so a value can't forge extra SSE fields.
- **Proxy buffering**: sets `X-Accel-Buffering: no` and `Cache-Control: no-cache`; use `Writer.Comment("ping")` as a keep-alive through idle proxies.

## API

- `Event{ID, Type, Data, Retry}` with `Encode() []byte`
- `NewWriter(http.ResponseWriter) (*Writer, error)`, `(*Writer).Send`, `.Comment`
- `NewBroker(perSubBuffer int)`, `.Subscribe`, `.Publish`, `.Subscribers`, `.Handler`

## Install

```sh
go get github.com/hpower2/sse
```

## License

MIT

# sse — Roadmap

> **North Star:** become the real-time delivery layer for Go — one API for streaming events to browsers, mobile apps, and services, that scales from a single process to a global fan-out fabric. Start with Server-Sent Events done right; end as the Go-native real-time stack that AI apps and dashboards reach for instead of bolting on a heavyweight websocket framework or a third-party SaaS.

Real-time is everywhere now — live dashboards, collaborative apps, notifications, and especially **LLM token streaming** — yet Go teams either hand-roll fragile SSE or pay for Pusher/Ably/Centrifugo. SSE is the simplest correct transport for server→client streaming and the perfect base to grow from.

---

## The arc

### Phase 1 — SSE done right (now → 3 months)
- **v0.1 (shipped):** spec-correct encoder, flushing writer, fan-out broker, handler.
- **v0.2 — resumption:** per-topic ring buffer, `Last-Event-ID` replay on reconnect, monotonic IDs. (SSE's headline feature, currently missing.)
- **v0.3 — liveness:** auto heartbeat, configurable retry hint, fast client-gone detection.
- **v0.4 — backpressure:** drop-oldest/newest/block strategies, per-subscriber lag metrics, `OnDrop` hooks.

### Phase 2 — Transport independence (3 → 9 months)
The app shouldn't care which wire it's on.

- **One API, many transports:** SSE, WebSocket, and long-poll behind the same `Broker`/`Subscribe` surface, negotiated automatically.
- **Topics, channels, and routing:** `Publish(topic, event)`, wildcard subscriptions, per-subscription filters.
- **Auth & presence:** pluggable connection auth, presence sets ("who's online"), join/leave events.
- **Go client SDK:** auto-reconnect, `Last-Event-ID` tracking, backoff — for service-to-service streaming and tests.

### Phase 3 — Horizontal scale (9 → 18 months)
- **Pluggable broker backends:** Redis pub/sub, NATS, Kafka — so many app instances share one logical stream and a client can reconnect to any node and resume.
- **Edge fan-out gateway (`ssed`):** a standalone server that holds millions of idle connections and fans out from your backend — offloading long-lived sockets from app servers. The wedge to non-Go backends.
- **Sharded ring buffers / durable replay** for longer reconnect windows.

### Phase 4 — The AI-streaming framework (12 → 24 months, parallel track)
Lean into the moment.

- **LLM streaming kit:** token streaming, tool-call/function events, partial-JSON framing, cancellation, and backpressure tuned for model output.
- Multiplexed streams (one connection, many concurrent generations), usage/heartbeat events, graceful mid-stream errors.
- Adapters for the common model SDKs so "stream this completion to the browser" is three lines.

### Phase 5 — Platform & sustainability (24 months+)
- Client SDKs in JS/TS, Swift, Kotlin so the whole client/server loop is owned.
- Optional hosted real-time gateway (managed `ssed`) as the sustainability model; core stays Apache-2.0.
- Conformance suite vs. the WHATWG SSE spec; published scale benchmarks (connections/node, fan-out latency).

---

## Sister projects this spawns
- **`ssed`** — edge fan-out gateway for millions of connections.
- **`realtime`** — multi-transport (SSE/WS/long-poll) umbrella API.
- **`llmstream`** — LLM token/tool-call streaming framework.
- **client SDKs** — Go, then JS/TS, Swift, Kotlin.

## Moonshots
- The "Pusher/Ably you can self-host in one binary," Go-native and free.
- The default way Go AI apps stream model output to any client.

## Near-term good first issues
- Ring-buffer replay keyed by `Last-Event-ID` + reconnect test.
- Heartbeat ticker option.
- Redis pub/sub broker adapter.
- Minimal Go SSE client with reconnect.
- Example: live LLM token-streaming endpoint.

## Non-goals
- Not bidirectional at the core (Phase 2 adds WS where you truly need it).
- The replay buffer is a short window, not durable storage — pair with [`outbox`](../outbox) for durability.

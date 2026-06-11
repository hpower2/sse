# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- **Last-Event-ID replay (v0.2):** `NewBufferedBroker(perSub, replay)` keeps a
  per-broker ring buffer of recent events with monotonic decimal IDs. On
  reconnect, the handler replays buffered events after the client's
  `Last-Event-ID` (header or `lastEventId` query param) before resuming the live
  stream — no missed events, no duplicates. Exposed via `Broker.Replay`.
- **Heartbeat option:** `Broker.Handler(sse.WithHeartbeat(interval))` (and
  `WithHeartbeatText`) sends periodic SSE comment keep-alives; the ticker stops
  on client disconnect.
- **Generic handler / Source surface:** `sse.Source` (Subscribe + Replay) and
  `sse.NewHandler(source, opts...)` serve any backend; `Broker.Handler`
  delegates to it.
- **Redis pub/sub broker** (`redisbroker`, nested module): an `sse.Source`
  backed by Redis pub/sub so multiple instances share one logical stream.
- **Go SSE client:** `sse.Client` parses SSE frames, tracks `Last-Event-ID`, and
  auto-reconnects with exponential backoff (honoring server `retry:` hints).
- **Example:** live LLM token-streaming endpoint in `example_test.go`.

### Changed
- `Broker.Handler` is now variadic over `HandlerOption`.

- Initial v0.1 implementation: Server-Sent Events toolkit with a spec-correct
  encoder, flushing writer, fan-out broker, and HTTP handler. See
  [ROADMAP.md](ROADMAP.md) for what comes next.

# LLM Gateway (Go)

A single, OpenAI-compatible endpoint in front of several LLM providers, with
the reliability and cost controls a team needs before putting LLMs in
production. Written in Go with **zero third-party dependencies**.

```
           Authorization: Bearer <team key>
 clients ─► POST /v1/chat/completions
              │ auth (hashed keys) → rate limits (requests + tokens/min) → cache
              ▼
            router: "smart" = [claude-opus-5-5 → claude-sonnet-5-5 → local llama]
              │ retries w/ jittered backoff · circuit breaker per provider
              ▼
   Anthropic Messages API │ any OpenAI-compatible server (vLLM, Ollama) │ mock
              │
              ▼ usage + cost per key → /v1/usage, Prometheus /metrics
```

## Features

- **One API, many providers.** Clients use the common `/v1/chat/completions`
  format; adapters translate to the Claude Messages API (including streaming
  events) or pass through to any OpenAI-compatible server.
- **Model aliases with fallback chains.** `smart` can mean "Opus, else Sonnet,
  else a local model". Swap models in config without touching clients.
- **Retries** on 429/5xx/timeouts with exponential backoff and full jitter;
  client errors (400/401) are never retried.
- **Circuit breakers** per provider (closed → open → half-open), so a dead
  provider is skipped instantly instead of costing a timeout per request.
- **Streaming (SSE)** with correct fallback semantics: switch providers only
  before the first byte reaches the client.
- **Rate limits per key:** token buckets for requests/min and tokens/min, with
  `Retry-After` headers.
- **Response cache:** LRU + TTL for deterministic (`temperature: 0`) requests.
- **Cost tracking:** per-key token and USD spend at `/v1/usage`.
- **Observability:** Prometheus metrics (request counts, latency and
  time-to-first-token histograms, tokens, spend, cache hits, breaker state),
  structured JSON logs.
- **Security:** client keys stored only as SHA-256 hashes and compared in
  constant time; provider keys read from environment variables, never config.

## Results

Gateway overhead, measured with `go run ./cmd/loadtest` against a
zero-latency mock upstream (64 concurrent clients, laptop):
**~25,000 requests/s, p50 1.2 ms, p99 9.7 ms**, so the gateway adds about a
millisecond to calls that themselves take seconds. CI re-runs it on every push.

## Run it

```bash
cp gateway.example.json gateway.json
export ANTHROPIC_API_KEY=...        # only needed for the "smart"/"fast" routes
go run ./cmd/gateway -config gateway.json

# "echo" uses the built-in mock provider, so this works with no keys at all:
curl localhost:8080/v1/chat/completions -H "Authorization: Bearer demo-key-123" \
  -d '{"model":"echo","messages":[{"role":"user","content":"hello"}]}'

curl -N localhost:8080/v1/chat/completions -H "Authorization: Bearer demo-key-123" \
  -d '{"model":"smart","stream":true,"messages":[{"role":"user","content":"Write a haiku"}]}'

curl localhost:8080/v1/usage -H "Authorization: Bearer demo-key-123"
curl localhost:8080/metrics
```

Add a client key: `go run ./cmd/gateway hash-key <new-key>` and put the hash in
`keys`. Docker: `docker build -t llm-gateway . && docker run -p 8080:8080 -e ANTHROPIC_API_KEY llm-gateway`.

Existing OpenAI-style SDKs work by pointing their base URL at the gateway.

## Tests

`go test -race ./...` runs unit tests for the token bucket, breaker and LRU,
plus end-to-end tests against a fake Anthropic server: request/response
translation (system prompt moved, sampling params dropped, thinking blocks
ignored), retry then success, fallback, breaker skipping a dead provider,
caching, 429s, 404s, SSE translation and usage accounting, and `/metrics`.

## Layout

```
cmd/gateway         server entry point, config wiring, graceful shutdown
cmd/loadtest        overhead benchmark
internal/api        client-facing request/response/chunk types
internal/provider   Anthropic, OpenAI-compatible and mock adapters, SSE parser
internal/gateway    HTTP handlers, auth, routing/retry/fallback, streaming, accounting
internal/ratelimit  token buckets          internal/breaker  circuit breaker
internal/cache      generic LRU with TTL   internal/metrics  Prometheus exposition
```

---

## Study guide

### Why a gateway?

Companies using LLMs end up with every team holding its own provider keys,
no spend visibility, and outages whenever one provider has a bad hour. A
gateway centralises keys, enforces budgets, adds failover, and lets you swap
models without redeploying every client. (Real examples: Cloudflare AI
Gateway, LiteLLM, Portkey, Kong AI Gateway.)

### Translating between API formats

The OpenAI-style format puts the system prompt in `messages`; the Claude
Messages API wants it as a top-level `system` field and requires `max_tokens`.
Responses are a list of typed content blocks, so the adapter concatenates the
`text` blocks and ignores others (such as `thinking`). Stop reasons map to
finish reasons (`end_turn → stop`, `max_tokens → length`,
`refusal → content_filter`). The adapter sends `anthropic-version: 2026-10-21`,
under which `temperature`/`top_p`/`top_k` are rejected, so it drops them.

**Streaming** uses Server-Sent Events: lines of `event:` and `data:`, separated
by blank lines. Anthropic sends `message_start` (input tokens), many
`content_block_delta` (text pieces), `message_delta` (stop reason, output
tokens), `message_stop`. The adapter re-emits each text delta as an
OpenAI-style chunk and ends with `data: [DONE]`. `http.Flusher` pushes each
chunk to the client immediately instead of buffering.

### Reliability patterns

- **Retry only what can succeed.** 429 and 5xx are transient; 400/401/404 will
  fail identically every time and would only add load and cost.
- **Exponential backoff with full jitter:** wait a random time in
  `[0, base·2^attempt]`. Without jitter, thousands of clients that failed
  together retry together ("thundering herd").
- **Circuit breaker:** after N consecutive failures stop calling the provider
  for a cooldown, then allow one trial request (half-open). This turns a
  30-second timeout per request into an instant skip, and gives the
  struggling provider room to recover.
- **Fallback chains** are ordered by preference (quality, then cost).
- **The streaming caveat:** once the client has received part of an answer you
  cannot silently switch models, or the reply would be stitched together from
  two different answers. Fallback stops at the first byte; later errors are
  reported in-band.

### Rate limiting with token buckets

A bucket holds up to `burst` tokens and refills continuously at `rate`. Each
request takes one; when empty, reject with `Retry-After = time to refill`.
Tokens-per-minute is harder because the cost is unknown until the response
finishes, so the bucket is charged afterwards and may go negative; the key is
blocked until refill repays the debt. In a multi-instance deployment the
buckets would live in Redis (an atomic Lua script per check) so every
gateway replica shares one count.

### Caching

Key = SHA-256 of (model, messages, max_tokens). Only `temperature: 0`
requests are cached, since replaying one random sample to everyone changes
behaviour. LRU (hash map + doubly linked list) bounds memory; TTL bounds
staleness. Extension: semantic caching with embeddings.

### Security details

- Store `sha256(key)`, not the key: a leaked config does not leak credentials.
- `subtle.ConstantTimeCompare` prevents timing attacks that guess a key byte
  by byte.
- Provider keys come from environment variables (`api_key_env`), so they never
  land in git. `.gitignore` excludes `gateway.json` and `.env`.

### Go concepts used

`net/http` `ServeMux` method patterns (`POST /v1/...`), `context` deadlines and
cancellation flowing from the client connection to the upstream call,
generics (`cache.LRU[V]`), `sync.Mutex`, `log/slog`, `httptest` for fake
upstreams, the race detector (`go test -race`), graceful shutdown with
`signal.NotifyContext` + `Server.Shutdown`.

### Ideas for extension

Redis-backed shared limits and cache · semantic cache · per-key monthly
budgets with alerts · OpenTelemetry tracing · tool-call translation ·
weighted load balancing across several keys of one provider.

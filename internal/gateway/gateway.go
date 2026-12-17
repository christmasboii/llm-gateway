// Package gateway is the HTTP front door: auth -> rate limit -> cache ->
// route with retries, circuit breakers and fallback -> usage accounting.
package gateway

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/christmasboii/llm-gateway/internal/api"
	"github.com/christmasboii/llm-gateway/internal/breaker"
	"github.com/christmasboii/llm-gateway/internal/cache"
	"github.com/christmasboii/llm-gateway/internal/config"
	"github.com/christmasboii/llm-gateway/internal/metrics"
	"github.com/christmasboii/llm-gateway/internal/provider"
	"github.com/christmasboii/llm-gateway/internal/ratelimit"
)

type Gateway struct {
	cfg       *config.Config
	providers map[string]provider.Provider
	breakers  map[string]*breaker.Breaker
	keys      []config.Key
	limiters  map[string]*ratelimit.Limiter // by key name
	cache     *cache.LRU[*api.ChatResponse]
	metrics   *metrics.Registry
	log       *slog.Logger
	sleep     func(context.Context, time.Duration) error

	usageMu sync.Mutex
	usage   map[string]*KeyUsage
}

type KeyUsage struct {
	Requests         int     `json:"requests"`
	PromptTokens     int     `json:"prompt_tokens"`
	CompletionTokens int     `json:"completion_tokens"`
	CostUSD          float64 `json:"cost_usd"`
	CacheHits        int     `json:"cache_hits"`
}

var latencyBuckets = []float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60}

func New(cfg *config.Config, providers map[string]provider.Provider, log *slog.Logger) *Gateway {
	g := &Gateway{
		cfg:       cfg,
		providers: providers,
		breakers:  map[string]*breaker.Breaker{},
		keys:      cfg.Keys,
		limiters:  map[string]*ratelimit.Limiter{},
		cache:     cache.New[*api.ChatResponse](cfg.CacheEntries, time.Duration(cfg.CacheTTLSecs)*time.Second, nil),
		metrics:   metrics.New(),
		log:       log,
		sleep:     sleepCtx,
		usage:     map[string]*KeyUsage{},
	}
	for name := range providers {
		g.breakers[name] = breaker.New(cfg.BreakerFails, time.Duration(cfg.BreakerCoolSec)*time.Second, nil)
	}
	for _, k := range cfg.Keys {
		g.limiters[k.Name] = ratelimit.NewLimiter(float64(k.RPM), float64(k.TPM), nil)
	}
	return g
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (g *Gateway) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", g.handleChat)
	mux.HandleFunc("GET /v1/models", g.handleModels)
	mux.HandleFunc("GET /v1/usage", g.handleUsage)
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		for name, b := range g.breakers {
			fmt.Fprintf(w, "gateway_breaker_open{provider=%q} %d\n", name, boolInt(b.State() == breaker.Open))
		}
		g.metrics.Write(w)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	return mux
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// ---------------------------------------------------------------- auth

// HashKey is how keys are stored in config: hex(sha256(key)). If the config
// file leaks, the raw keys do not.
func HashKey(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func (g *Gateway) authenticate(r *http.Request) (*config.Key, bool) {
	raw, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || raw == "" {
		return nil, false
	}
	h := HashKey(raw)
	for i := range g.keys {
		// Constant-time compare so response timing does not leak how many
		// leading characters of a guessed key were right.
		if subtle.ConstantTimeCompare([]byte(h), []byte(g.keys[i].SHA256)) == 1 {
			return &g.keys[i], true
		}
	}
	return nil, false
}

func writeErr(w http.ResponseWriter, status int, typ, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(api.ErrorBody{Error: api.ErrorDetail{Message: msg, Type: typ}})
}

// ---------------------------------------------------------------- handlers

func (g *Gateway) handleModels(w http.ResponseWriter, r *http.Request) {
	key, ok := g.authenticate(r)
	if !ok {
		writeErr(w, 401, "authentication_error", "missing or invalid API key")
		return
	}
	type model struct {
		ID     string `json:"id"`
		Object string `json:"object"`
	}
	out := struct {
		Object string  `json:"object"`
		Data   []model `json:"data"`
	}{Object: "list"}
	for alias := range g.cfg.Routes {
		if allowed(key, alias) {
			out.Data = append(out.Data, model{ID: alias, Object: "model"})
		}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(out)
}

func (g *Gateway) handleUsage(w http.ResponseWriter, r *http.Request) {
	key, ok := g.authenticate(r)
	if !ok {
		writeErr(w, 401, "authentication_error", "missing or invalid API key")
		return
	}
	g.usageMu.Lock()
	u := KeyUsage{}
	if p := g.usage[key.Name]; p != nil {
		u = *p
	}
	g.usageMu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(u)
}

func allowed(k *config.Key, model string) bool {
	if len(k.AllowList) == 0 {
		return true
	}
	for _, m := range k.AllowList {
		if m == model {
			return true
		}
	}
	return false
}

func (g *Gateway) handleChat(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	key, ok := g.authenticate(r)
	if !ok {
		writeErr(w, 401, "authentication_error", "missing or invalid API key")
		return
	}
	var req api.ChatRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<20)).Decode(&req); err != nil {
		writeErr(w, 400, "invalid_request_error", "invalid JSON body: "+err.Error())
		return
	}
	if len(req.Messages) == 0 {
		writeErr(w, 400, "invalid_request_error", "messages must not be empty")
		return
	}
	route, ok := g.cfg.Routes[req.Model]
	if !ok || !allowed(key, req.Model) {
		writeErr(w, 404, "not_found_error", fmt.Sprintf("model %q is not available to this key", req.Model))
		return
	}
	if ok, wait := g.limiters[key.Name].Allow(""); !ok {
		secs := int(math.Ceil(wait.Seconds()))
		w.Header().Set("Retry-After", strconv.Itoa(max(secs, 1)))
		g.metrics.Add("gateway_rate_limited_total", "Requests rejected by rate limits", metrics.Labels("key", key.Name), 1)
		writeErr(w, 429, "rate_limit_error", "rate limit exceeded")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), time.Duration(g.cfg.TimeoutSecs)*time.Second)
	defer cancel()

	if req.Stream {
		g.serveStream(ctx, w, key, &req, route, start)
		return
	}

	cacheable := req.Temperature != nil && *req.Temperature == 0
	ck := cacheKey(&req)
	if cacheable {
		if resp, hit := g.cache.Get(ck); hit {
			g.account(key.Name, req.Model, "cache", api.Usage{}, 0, true)
			g.observe(req.Model, "cache", 200, start)
			w.Header().Set("X-Gateway-Cache", "hit")
			writeJSON(w, resp)
			return
		}
	}

	resp, target, err := g.chatWithFallback(ctx, &req, route)
	if err != nil {
		g.fail(w, req.Model, err, start)
		return
	}
	resp.Model = req.Model
	resp.Provider = target.Provider
	cost := costOf(target, resp.Usage)
	g.limiters[key.Name].Record("", resp.Usage.TotalTokens)
	g.account(key.Name, req.Model, target.Provider, resp.Usage, cost, false)
	g.observe(req.Model, target.Provider, 200, start)
	if cacheable {
		g.cache.Put(ck, resp)
		w.Header().Set("X-Gateway-Cache", "miss")
	}
	writeJSON(w, resp)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

// cacheKey hashes everything that affects the answer.
func cacheKey(req *api.ChatRequest) string {
	b, _ := json.Marshal(struct {
		M    string
		Msgs []api.Message
		Max  int
	}{req.Model, req.Messages, req.MaxTokens})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func costOf(t config.Target, u api.Usage) float64 {
	return float64(u.PromptTokens)/1e6*t.InputPerMTok + float64(u.CompletionTokens)/1e6*t.OutputPerMTok
}

// ---------------------------------------------------------------- routing

var errAllFailed = errors.New("all upstream providers failed")

// backoff returns exponential backoff with full jitter: random in
// [0, base*2^attempt]. Jitter spreads retries out so that many clients
// failing at the same moment do not all retry at the same moment too.
func backoff(attempt int) time.Duration {
	ceil := float64(200*time.Millisecond) * math.Pow(2, float64(attempt))
	return time.Duration(rand.Float64() * math.Min(ceil, float64(5*time.Second)))
}

// attempt runs fn against each target in order, with retries and breakers.
func (g *Gateway) attempt(ctx context.Context, route config.Route, fn func(provider.Provider, config.Target) error) (config.Target, error) {
	var lastErr error = errAllFailed
	for _, t := range route.Targets {
		p := g.providers[t.Provider]
		b := g.breakers[t.Provider]
		for try := 0; try <= g.cfg.MaxRetries; try++ {
			if !b.Allow() {
				lastErr = fmt.Errorf("%s: circuit open", t.Provider)
				g.metrics.Add("gateway_breaker_skips_total", "Requests that skipped an open circuit", metrics.Labels("provider", t.Provider), 1)
				break // skip straight to the next target
			}
			err := fn(p, t)
			if err == nil {
				b.Success()
				return t, nil
			}
			lastErr = err
			if ctx.Err() != nil {
				return t, ctx.Err()
			}
			if !provider.IsRetryable(err) {
				// The request itself is bad (e.g. 400). Another provider would
				// reject it too, and it says nothing about provider health.
				b.Success()
				return t, err
			}
			b.Failure()
			g.metrics.Add("gateway_upstream_errors_total", "Retryable upstream failures", metrics.Labels("provider", t.Provider), 1)
			g.log.Warn("upstream failure", "provider", t.Provider, "try", try, "err", err)
			if try < g.cfg.MaxRetries {
				if err := g.sleep(ctx, backoff(try)); err != nil {
					return t, err
				}
			}
		}
		g.metrics.Add("gateway_fallbacks_total", "Times a request moved to the next target", metrics.Labels("from", t.Provider), 1)
	}
	return config.Target{}, lastErr
}

func (g *Gateway) chatWithFallback(ctx context.Context, req *api.ChatRequest, route config.Route) (*api.ChatResponse, config.Target, error) {
	var resp *api.ChatResponse
	t, err := g.attempt(ctx, route, func(p provider.Provider, t config.Target) error {
		var err error
		resp, err = p.Chat(ctx, t.Model, req)
		return err
	})
	return resp, t, err
}

// serveStream relays chunks as Server-Sent Events. Fallback is only possible
// until the first byte reaches the client: after that the client has seen
// part of one model's answer, so switching providers mid-stream would splice
// two different answers together. An error after that point ends the stream.
func (g *Gateway) serveStream(ctx context.Context, w http.ResponseWriter, key *config.Key, req *api.ChatRequest, route config.Route, start time.Time) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, 500, "server_error", "streaming unsupported")
		return
	}
	started := false
	var firstToken time.Duration
	var usage api.Usage
	emit := func(c api.Chunk) error {
		if !started {
			started = true
			firstToken = time.Since(start)
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("Cache-Control", "no-cache")
			w.WriteHeader(200)
		}
		c.Model = req.Model
		b, _ := json.Marshal(c)
		if _, err := fmt.Fprintf(w, "data: %s\n\n", b); err != nil {
			return err // client went away
		}
		flusher.Flush()
		return nil
	}
	t, err := g.attempt(ctx, route, func(p provider.Provider, t config.Target) error {
		u, err := p.Stream(ctx, t.Model, req, emit)
		usage = u
		if err != nil && started {
			// Can't retry: mark non-retryable so attempt() stops here.
			return &provider.Error{Provider: t.Provider, Status: 502, Message: err.Error(), Retryable: false}
		}
		return err
	})
	if err != nil && !started {
		g.fail(w, req.Model, err, start)
		return
	}
	if err != nil {
		// Tell the client in-band, then close.
		b, _ := json.Marshal(api.ErrorBody{Error: api.ErrorDetail{Message: err.Error(), Type: "upstream_error"}})
		fmt.Fprintf(w, "data: %s\n\n", b)
	}
	fmt.Fprint(w, "data: [DONE]\n\n")
	flusher.Flush()
	cost := costOf(t, usage)
	g.limiters[key.Name].Record("", usage.TotalTokens)
	g.account(key.Name, req.Model, t.Provider, usage, cost, false)
	g.observe(req.Model, t.Provider, 200, start)
	g.metrics.Observe("gateway_time_to_first_token_seconds", "Time until the first streamed chunk",
		metrics.Labels("model", req.Model), latencyBuckets, firstToken.Seconds())
}

func (g *Gateway) fail(w http.ResponseWriter, model string, err error, start time.Time) {
	status, typ := 502, "upstream_error"
	var pe *provider.Error
	if errors.As(err, &pe) && !pe.Retryable && pe.Status >= 400 && pe.Status < 500 {
		status, typ = pe.Status, "invalid_request_error" // pass client errors through
	} else if errors.Is(err, context.DeadlineExceeded) {
		status, typ = 504, "timeout"
	}
	g.observe(model, "none", status, start)
	writeErr(w, status, typ, err.Error())
}

func (g *Gateway) observe(model, prov string, status int, start time.Time) {
	g.metrics.Add("gateway_requests_total", "Chat requests by outcome",
		metrics.Labels("model", model, "provider", prov, "status", strconv.Itoa(status)), 1)
	g.metrics.Observe("gateway_request_duration_seconds", "End-to-end request latency",
		metrics.Labels("model", model), latencyBuckets, time.Since(start).Seconds())
}

func (g *Gateway) account(keyName, model, prov string, u api.Usage, cost float64, cacheHit bool) {
	g.usageMu.Lock()
	ku := g.usage[keyName]
	if ku == nil {
		ku = &KeyUsage{}
		g.usage[keyName] = ku
	}
	ku.Requests++
	ku.PromptTokens += u.PromptTokens
	ku.CompletionTokens += u.CompletionTokens
	ku.CostUSD += cost
	if cacheHit {
		ku.CacheHits++
	}
	g.usageMu.Unlock()
	l := metrics.Labels("key", keyName, "model", model, "provider", prov)
	g.metrics.Add("gateway_tokens_total", "Tokens processed", l+`,kind="prompt"`, float64(u.PromptTokens))
	g.metrics.Add("gateway_tokens_total", "Tokens processed", l+`,kind="completion"`, float64(u.CompletionTokens))
	g.metrics.Add("gateway_cost_usd_total", "Estimated spend in USD", l, cost)
	if cacheHit {
		g.metrics.Add("gateway_cache_hits_total", "Responses served from cache", metrics.Labels("model", model), 1)
	}
}

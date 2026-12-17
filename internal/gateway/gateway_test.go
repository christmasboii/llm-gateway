package gateway

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/christmasboii/llm-gateway/internal/api"
	"github.com/christmasboii/llm-gateway/internal/config"
	"github.com/christmasboii/llm-gateway/internal/provider"
)

const clientKey = "test-key"

// fakeAnthropic imitates POST /v1/messages. fail controls how many requests
// get a 529 "overloaded" before it starts succeeding.
func fakeAnthropic(t *testing.T, fail *int32, calls *int32) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(calls, 1)
		if r.Header.Get("anthropic-version") == "" || r.Header.Get("x-api-key") != "upstream-secret" {
			http.Error(w, "missing headers", 400)
			return
		}
		var body map[string]any
		json.NewDecoder(r.Body).Decode(&body)
		if _, has := body["temperature"]; has {
			http.Error(w, "temperature not allowed", 400)
			return
		}
		if body["system"] != "be brief" {
			http.Error(w, "system prompt not moved to top level", 400)
			return
		}
		if atomic.AddInt32(fail, -1) >= 0 {
			w.WriteHeader(529)
			io.WriteString(w, `{"type":"error","error":{"type":"overloaded_error"}}`)
			return
		}
		if body["stream"] == true {
			w.Header().Set("Content-Type", "text/event-stream")
			for _, ev := range []string{
				`event: message_start` + "\n" + `data: {"type":"message_start","message":{"id":"msg_1","usage":{"input_tokens":11}}}`,
				`event: content_block_start` + "\n" + `data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`,
				`event: content_block_delta` + "\n" + `data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Hel"}}`,
				`event: content_block_delta` + "\n" + `data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"lo"}}`,
				`event: content_block_stop` + "\n" + `data: {"type":"content_block_stop","index":0}`,
				`event: message_delta` + "\n" + `data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":2}}`,
				`event: message_stop` + "\n" + `data: {"type":"message_stop"}`,
			} {
				fmt.Fprintf(w, "%s\n\n", ev)
			}
			return
		}
		io.WriteString(w, `{"id":"msg_1","model":"claude-opus-5-5","stop_reason":"end_turn",
			"content":[{"type":"thinking","thinking":""},{"type":"text","text":"Hello"}],
			"usage":{"input_tokens":11,"output_tokens":2}}`)
	}))
}

type env struct {
	gw    *Gateway
	srv   *httptest.Server
	calls int32
}

func setup(t *testing.T, failFirst int32, keyRPM int) *env {
	t.Helper()
	e := &env{}
	fail := failFirst
	up := fakeAnthropic(t, &fail, &e.calls)
	t.Cleanup(up.Close)
	cfg := &config.Config{
		Providers: []config.Provider{{Name: "anthropic", Type: "anthropic"}, {Name: "backup", Type: "mock"}},
		Routes: map[string]config.Route{
			"smart": {Targets: []config.Target{
				{Provider: "anthropic", Model: "claude-opus-5-5", InputPerMTok: 4, OutputPerMTok: 20},
				{Provider: "backup", Model: "local-echo"},
			}},
		},
		Keys:         []config.Key{{Name: "team-a", SHA256: HashKey(clientKey), RPM: keyRPM}},
		CacheEntries: 100, CacheTTLSecs: 60, MaxRetries: 1, BreakerFails: 3, BreakerCoolSec: 60, TimeoutSecs: 5,
	}
	providers := map[string]provider.Provider{
		"anthropic": &provider.Anthropic{BaseURL: up.URL, APIKey: "upstream-secret"},
		"backup":    &provider.Mock{ProviderName: "backup"},
	}
	e.gw = New(cfg, providers, slog.New(slog.NewTextHandler(io.Discard, nil)))
	e.gw.sleep = func(context.Context, time.Duration) error { return nil } // no real backoff in tests
	e.srv = httptest.NewServer(e.gw.Handler())
	t.Cleanup(e.srv.Close)
	return e
}

func (e *env) post(t *testing.T, body string, key string) *http.Response {
	t.Helper()
	req, _ := http.NewRequest("POST", e.srv.URL+"/v1/chat/completions", strings.NewReader(body))
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

const chatBody = `{"model":"smart","temperature":0,"messages":[{"role":"system","content":"be brief"},{"role":"user","content":"hi"}]}`

func decode(t *testing.T, r *http.Response) api.ChatResponse {
	t.Helper()
	var out api.ChatResponse
	if err := json.NewDecoder(r.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestRejectsMissingOrWrongKey(t *testing.T) {
	e := setup(t, 0, 0)
	if r := e.post(t, chatBody, ""); r.StatusCode != 401 {
		t.Fatalf("want 401, got %d", r.StatusCode)
	}
	if r := e.post(t, chatBody, "wrong"); r.StatusCode != 401 {
		t.Fatalf("want 401, got %d", r.StatusCode)
	}
}

func TestTranslatesToAnthropicAndBack(t *testing.T) {
	e := setup(t, 0, 0)
	r := e.post(t, chatBody, clientKey)
	if r.StatusCode != 200 {
		b, _ := io.ReadAll(r.Body)
		t.Fatalf("status %d: %s", r.StatusCode, b)
	}
	out := decode(t, r)
	if out.Choices[0].Message.Content != "Hello" || out.Choices[0].FinishReason != "stop" {
		t.Fatalf("bad translation: %+v", out)
	}
	if out.Usage.TotalTokens != 13 || out.Provider != "anthropic" || out.Model != "smart" {
		t.Fatalf("bad usage/provider: %+v", out)
	}
}

func TestRetriesThenSucceeds(t *testing.T) {
	e := setup(t, 1, 0) // first upstream call fails with 529
	out := decode(t, e.post(t, chatBody, clientKey))
	if out.Provider != "anthropic" || e.calls != 2 {
		t.Fatalf("want retry on same provider, got provider=%s calls=%d", out.Provider, e.calls)
	}
}

func TestFallsBackWhenPrimaryKeepsFailing(t *testing.T) {
	e := setup(t, 100, 0)
	out := decode(t, e.post(t, chatBody, clientKey))
	if out.Provider != "backup" || out.Choices[0].Message.Content != "echo: hi" {
		t.Fatalf("want fallback to backup, got %+v", out)
	}
}

func TestCircuitBreakerSkipsDeadProvider(t *testing.T) {
	e := setup(t, 100, 0)
	body := `{"model":"smart","messages":[{"role":"system","content":"be brief"},{"role":"user","content":"hi"}]}`
	e.post(t, body, clientKey) // 2 failures (try + retry)
	e.post(t, body, clientKey) // 3rd failure opens the breaker
	before := atomic.LoadInt32(&e.calls)
	out := decode(t, e.post(t, body, clientKey))
	if atomic.LoadInt32(&e.calls) != before {
		t.Fatalf("open breaker should not call upstream")
	}
	if out.Provider != "backup" {
		t.Fatalf("want backup, got %s", out.Provider)
	}
}

func TestCachesDeterministicRequests(t *testing.T) {
	e := setup(t, 0, 0)
	r1 := e.post(t, chatBody, clientKey)
	r2 := e.post(t, chatBody, clientKey)
	if r1.Header.Get("X-Gateway-Cache") != "miss" || r2.Header.Get("X-Gateway-Cache") != "hit" {
		t.Fatalf("cache headers: %q %q", r1.Header.Get("X-Gateway-Cache"), r2.Header.Get("X-Gateway-Cache"))
	}
	if e.calls != 1 {
		t.Fatalf("want 1 upstream call, got %d", e.calls)
	}
}

func TestRateLimitReturns429WithRetryAfter(t *testing.T) {
	e := setup(t, 0, 2)
	body := `{"model":"smart","messages":[{"role":"system","content":"be brief"},{"role":"user","content":"hi"}]}`
	e.post(t, body, clientKey)
	e.post(t, body, clientKey)
	r := e.post(t, body, clientKey)
	if r.StatusCode != 429 || r.Header.Get("Retry-After") == "" {
		t.Fatalf("want 429 with Retry-After, got %d", r.StatusCode)
	}
}

func TestUnknownModelIs404(t *testing.T) {
	e := setup(t, 0, 0)
	if r := e.post(t, `{"model":"nope","messages":[{"role":"user","content":"x"}]}`, clientKey); r.StatusCode != 404 {
		t.Fatalf("want 404, got %d", r.StatusCode)
	}
}

func TestStreamingTranslatesAnthropicEvents(t *testing.T) {
	e := setup(t, 0, 0)
	body := `{"model":"smart","stream":true,"messages":[{"role":"system","content":"be brief"},{"role":"user","content":"hi"}]}`
	r := e.post(t, body, clientKey)
	if ct := r.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content type %q", ct)
	}
	var text strings.Builder
	var finish string
	done := false
	sc := bufio.NewScanner(r.Body)
	for sc.Scan() {
		line, ok := strings.CutPrefix(sc.Text(), "data: ")
		if !ok {
			continue
		}
		if line == "[DONE]" {
			done = true
			break
		}
		var c api.Chunk
		json.Unmarshal([]byte(line), &c)
		text.WriteString(c.Choices[0].Delta.Content)
		if c.Choices[0].FinishReason != nil {
			finish = *c.Choices[0].FinishReason
		}
	}
	if text.String() != "Hello" || finish != "stop" || !done {
		t.Fatalf("got text=%q finish=%q done=%v", text.String(), finish, done)
	}
	// Usage from message_start + message_delta is accounted.
	e.gw.usageMu.Lock()
	u := *e.gw.usage["team-a"]
	e.gw.usageMu.Unlock()
	if u.PromptTokens != 11 || u.CompletionTokens != 2 || u.CostUSD <= 0 {
		t.Fatalf("usage not recorded: %+v", u)
	}
}

func TestMetricsEndpoint(t *testing.T) {
	e := setup(t, 0, 0)
	e.post(t, chatBody, clientKey)
	r, _ := http.Get(e.srv.URL + "/metrics")
	b, _ := io.ReadAll(r.Body)
	for _, want := range []string{"gateway_requests_total", "gateway_request_duration_seconds_bucket", "gateway_cost_usd_total"} {
		if !strings.Contains(string(b), want) {
			t.Fatalf("metrics missing %s:\n%s", want, b)
		}
	}
}

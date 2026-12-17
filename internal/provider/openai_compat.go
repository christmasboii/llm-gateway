package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/christmasboii/llm-gateway/internal/api"
)

// OpenAICompatible forwards to any server that already speaks the
// /v1/chat/completions format (OpenAI, vLLM, Ollama, LM Studio, ...). The
// request and response formats match the gateway's own, so it is mostly a
// pass-through that swaps in the upstream model name and credentials.
type OpenAICompatible struct {
	ProviderName string
	BaseURL      string // e.g. http://localhost:11434 for Ollama
	APIKey       string // optional for local servers
	Client       *http.Client
}

func (o *OpenAICompatible) Name() string { return o.ProviderName }

func (o *OpenAICompatible) post(ctx context.Context, model string, req *api.ChatRequest, stream bool) (*http.Response, error) {
	body := *req
	body.Model = model
	body.Stream = stream
	payload := map[string]any{"model": body.Model, "messages": body.Messages, "stream": stream}
	if body.MaxTokens > 0 {
		payload["max_tokens"] = body.MaxTokens
	}
	if body.Temperature != nil {
		payload["temperature"] = *body.Temperature
	}
	if stream {
		payload["stream_options"] = map[string]any{"include_usage": true}
	}
	buf, _ := json.Marshal(payload)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost,
		strings.TrimRight(o.BaseURL, "/")+"/v1/chat/completions", bytes.NewReader(buf))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if o.APIKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+o.APIKey)
	}
	client := o.Client
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(httpReq)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 300 {
		defer resp.Body.Close()
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, classify(o.Name(), resp.StatusCode, string(msg))
	}
	return resp, nil
}

func (o *OpenAICompatible) Chat(ctx context.Context, model string, req *api.ChatRequest) (*api.ChatResponse, error) {
	resp, err := o.post(ctx, model, req, false)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var out api.ChatResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("%s: decode: %w", o.Name(), err)
	}
	return &out, nil
}

func (o *OpenAICompatible) Stream(ctx context.Context, model string, req *api.ChatRequest, emit func(api.Chunk) error) (api.Usage, error) {
	resp, err := o.post(ctx, model, req, true)
	if err != nil {
		return api.Usage{}, err
	}
	defer resp.Body.Close()
	var usage api.Usage
	err = readSSE(resp.Body, func(ev sseEvent) error {
		if ev.Data == "" || ev.Data == "[DONE]" {
			return nil
		}
		var c api.Chunk
		if err := json.Unmarshal([]byte(ev.Data), &c); err != nil {
			return fmt.Errorf("%s: bad chunk: %w", o.Name(), err)
		}
		if c.Usage != nil {
			usage = *c.Usage
			c.Usage = nil
		}
		if len(c.Choices) == 0 {
			return nil
		}
		return emit(c)
	})
	return usage, err
}

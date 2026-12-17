package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/christmasboii/llm-gateway/internal/api"
)

// Anthropic adapts the OpenAI-style request to the Claude Messages API
// (POST /v1/messages). A gateway is a proxy, so it speaks raw HTTP to each
// upstream rather than embedding every vendor's SDK.
//
// Translation rules:
//   - "system" messages move to the top-level `system` field
//   - max_tokens is required by Messages; default 16000 when the client omits it
//   - temperature/top_p/top_k are not sent: API version 2026-10-21 rejects them
//   - stop_reason maps to finish_reason (end_turn->stop, max_tokens->length,
//     refusal->content_filter)
type Anthropic struct {
	BaseURL string // https://api.anthropic.com
	APIKey  string
	// ServerFallback enables the API's server-side fallback, so a request that
	// a model's safety classifier declines is retried on a suitable model.
	ServerFallback bool
	Client         *http.Client
}

const (
	anthropicVersion      = "2026-10-21"
	anthropicFallbackBeta = "server-side-fallback-2026-07-01"
	defaultMaxTokens      = 16000
)

func (a *Anthropic) Name() string { return "anthropic" }

type anthropicMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type anthropicRequest struct {
	Model     string             `json:"model"`
	MaxTokens int                `json:"max_tokens"`
	System    string             `json:"system,omitempty"`
	Messages  []anthropicMessage `json:"messages"`
	Stream    bool               `json:"stream,omitempty"`
	Fallbacks string             `json:"fallbacks,omitempty"`
}

type anthropicUsage struct {
	InputTokens  int `json:"input_tokens"`
	OutputTokens int `json:"output_tokens"`
}

type anthropicResponse struct {
	ID         string `json:"id"`
	Model      string `json:"model"`
	StopReason string `json:"stop_reason"`
	Content    []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
	Usage anthropicUsage `json:"usage"`
}

func (a *Anthropic) buildRequest(model string, req *api.ChatRequest, stream bool) anthropicRequest {
	out := anthropicRequest{Model: model, MaxTokens: req.MaxTokens, Stream: stream}
	if out.MaxTokens <= 0 {
		out.MaxTokens = defaultMaxTokens
	}
	if a.ServerFallback {
		out.Fallbacks = "default"
	}
	var system []string
	for _, m := range req.Messages {
		if m.Role == "system" {
			system = append(system, m.Content)
			continue
		}
		out.Messages = append(out.Messages, anthropicMessage{Role: m.Role, Content: m.Content})
	}
	out.System = strings.Join(system, "\n\n")
	return out
}

func (a *Anthropic) do(ctx context.Context, body anthropicRequest) (*http.Response, error) {
	buf, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(a.BaseURL, "/")+"/v1/messages", bytes.NewReader(buf))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("x-api-key", a.APIKey)
	httpReq.Header.Set("anthropic-version", anthropicVersion)
	if a.ServerFallback {
		httpReq.Header.Set("anthropic-beta", anthropicFallbackBeta)
	}
	resp, err := a.client().Do(httpReq)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 300 {
		defer resp.Body.Close()
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, classify(a.Name(), resp.StatusCode, string(msg))
	}
	return resp, nil
}

func (a *Anthropic) client() *http.Client {
	if a.Client != nil {
		return a.Client
	}
	return http.DefaultClient
}

func finishReason(stop string) string {
	switch stop {
	case "end_turn", "stop_sequence":
		return "stop"
	case "max_tokens":
		return "length"
	case "refusal":
		return "content_filter"
	case "tool_use":
		return "tool_calls"
	}
	return "stop"
}

func (a *Anthropic) Chat(ctx context.Context, model string, req *api.ChatRequest) (*api.ChatResponse, error) {
	resp, err := a.do(ctx, a.buildRequest(model, req, false))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var ar anthropicResponse
	if err := json.NewDecoder(resp.Body).Decode(&ar); err != nil {
		return nil, fmt.Errorf("anthropic: decode: %w", err)
	}
	var text strings.Builder
	for _, block := range ar.Content {
		if block.Type == "text" { // read blocks by type; ignore thinking etc.
			text.WriteString(block.Text)
		}
	}
	return &api.ChatResponse{
		ID:      ar.ID,
		Object:  "chat.completion",
		Created: time.Now().Unix(),
		Model:   ar.Model,
		Choices: []api.Choice{{Message: api.Message{Role: "assistant", Content: text.String()},
			FinishReason: finishReason(ar.StopReason)}},
		Usage: api.Usage{PromptTokens: ar.Usage.InputTokens, CompletionTokens: ar.Usage.OutputTokens,
			TotalTokens: ar.Usage.InputTokens + ar.Usage.OutputTokens},
	}, nil
}

// Stream translates Anthropic SSE events into OpenAI-style chunks:
//
//	message_start        -> remember id, input token count; emit role chunk
//	content_block_delta  -> text_delta becomes a content chunk
//	message_delta        -> stop_reason and output token count
//	message_stop         -> done
//	error                -> abort
func (a *Anthropic) Stream(ctx context.Context, model string, req *api.ChatRequest, emit func(api.Chunk) error) (api.Usage, error) {
	resp, err := a.do(ctx, a.buildRequest(model, req, true))
	if err != nil {
		return api.Usage{}, err
	}
	defer resp.Body.Close()

	var usage api.Usage
	var id string
	created := time.Now().Unix()
	chunk := func(d api.Delta, finish *string) api.Chunk {
		return api.Chunk{ID: id, Object: "chat.completion.chunk", Created: created, Model: model,
			Choices: []api.ChunkChoice{{Delta: d, FinishReason: finish}}}
	}
	err = readSSE(resp.Body, func(ev sseEvent) error {
		var head struct {
			Type    string `json:"type"`
			Message struct {
				ID    string         `json:"id"`
				Usage anthropicUsage `json:"usage"`
			} `json:"message"`
			Delta struct {
				Type       string `json:"type"`
				Text       string `json:"text"`
				StopReason string `json:"stop_reason"`
			} `json:"delta"`
			Usage *anthropicUsage `json:"usage"`
			Error *struct {
				Type    string `json:"type"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if ev.Data == "" {
			return nil
		}
		if err := json.Unmarshal([]byte(ev.Data), &head); err != nil {
			return fmt.Errorf("anthropic: bad event: %w", err)
		}
		switch head.Type {
		case "message_start":
			id = head.Message.ID
			usage.PromptTokens = head.Message.Usage.InputTokens
			return emit(chunk(api.Delta{Role: "assistant"}, nil))
		case "content_block_delta":
			if head.Delta.Type == "text_delta" && head.Delta.Text != "" {
				return emit(chunk(api.Delta{Content: head.Delta.Text}, nil))
			}
		case "message_delta":
			if head.Usage != nil {
				usage.CompletionTokens = head.Usage.OutputTokens
			}
			if head.Delta.StopReason != "" {
				fr := finishReason(head.Delta.StopReason)
				return emit(chunk(api.Delta{}, &fr))
			}
		case "error":
			msg := "stream error"
			if head.Error != nil {
				msg = head.Error.Type + ": " + head.Error.Message
			}
			return &Error{Provider: a.Name(), Status: 502, Message: msg, Retryable: true}
		}
		return nil
	})
	usage.TotalTokens = usage.PromptTokens + usage.CompletionTokens
	return usage, err
}

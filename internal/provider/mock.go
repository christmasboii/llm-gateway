package provider

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/christmasboii/llm-gateway/internal/api"
)

// Mock is a local, key-free provider for demos, load tests and CI. It echoes
// the last user message back word by word, with a configurable delay.
type Mock struct {
	ProviderName string
	Delay        time.Duration // per streamed word
}

func (m *Mock) Name() string {
	if m.ProviderName == "" {
		return "mock"
	}
	return m.ProviderName
}

func (m *Mock) reply(req *api.ChatRequest) string {
	last := ""
	for _, msg := range req.Messages {
		if msg.Role == "user" {
			last = msg.Content
		}
	}
	return "echo: " + last
}

func countTokens(s string) int { return len(strings.Fields(s)) }

func (m *Mock) Chat(ctx context.Context, model string, req *api.ChatRequest) (*api.ChatResponse, error) {
	text := m.reply(req)
	prompt := 0
	for _, msg := range req.Messages {
		prompt += countTokens(msg.Content)
	}
	select {
	case <-time.After(m.Delay):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return &api.ChatResponse{
		ID: fmt.Sprintf("mock-%d", time.Now().UnixNano()), Object: "chat.completion", Created: time.Now().Unix(),
		Model:   model,
		Choices: []api.Choice{{Message: api.Message{Role: "assistant", Content: text}, FinishReason: "stop"}},
		Usage:   api.Usage{PromptTokens: prompt, CompletionTokens: countTokens(text), TotalTokens: prompt + countTokens(text)},
	}, nil
}

func (m *Mock) Stream(ctx context.Context, model string, req *api.ChatRequest, emit func(api.Chunk) error) (api.Usage, error) {
	resp, err := m.Chat(ctx, model, req)
	if err != nil {
		return api.Usage{}, err
	}
	mk := func(d api.Delta, fr *string) api.Chunk {
		return api.Chunk{ID: resp.ID, Object: "chat.completion.chunk", Created: resp.Created, Model: model,
			Choices: []api.ChunkChoice{{Delta: d, FinishReason: fr}}}
	}
	if err := emit(mk(api.Delta{Role: "assistant"}, nil)); err != nil {
		return api.Usage{}, err
	}
	for i, w := range strings.Fields(resp.Choices[0].Message.Content) {
		if i > 0 {
			w = " " + w
		}
		select {
		case <-time.After(m.Delay):
		case <-ctx.Done():
			return api.Usage{}, ctx.Err()
		}
		if err := emit(mk(api.Delta{Content: w}, nil)); err != nil {
			return api.Usage{}, err
		}
	}
	stop := "stop"
	return resp.Usage, emit(mk(api.Delta{}, &stop))
}

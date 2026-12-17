// Package provider contains one adapter per upstream model API.
package provider

import (
	"context"
	"errors"
	"fmt"

	"github.com/christmasboii/llm-gateway/internal/api"
)

// Provider is what the router calls. Stream sends chunks through emit as they
// arrive and returns the final token usage.
type Provider interface {
	Name() string
	Chat(ctx context.Context, model string, req *api.ChatRequest) (*api.ChatResponse, error)
	Stream(ctx context.Context, model string, req *api.ChatRequest, emit func(api.Chunk) error) (api.Usage, error)
}

// Error carries enough information for the router to decide whether trying
// again (or trying another provider) could help.
type Error struct {
	Provider  string
	Status    int
	Message   string
	Retryable bool // 429, 5xx, timeouts: yes. 400/401/404: no, the request itself is bad.
}

func (e *Error) Error() string {
	return fmt.Sprintf("%s: status %d: %s", e.Provider, e.Status, e.Message)
}

func IsRetryable(err error) bool {
	var pe *Error
	if errors.As(err, &pe) {
		return pe.Retryable
	}
	// Network errors, context deadline on the upstream call, etc.
	return !errors.Is(err, context.Canceled)
}

func classify(provider string, status int, msg string) *Error {
	return &Error{
		Provider:  provider,
		Status:    status,
		Message:   msg,
		Retryable: status == 408 || status == 409 || status == 429 || status >= 500,
	}
}

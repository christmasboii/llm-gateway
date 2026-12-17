// Package config loads gateway.json. Secrets are never stored in the file:
// provider credentials are referenced by environment variable name, and
// client keys are stored as SHA-256 hashes.
package config

import (
	"encoding/json"
	"fmt"
	"os"
)

type Provider struct {
	Name      string `json:"name"`
	Type      string `json:"type"` // anthropic | openai_compatible | mock
	BaseURL   string `json:"base_url"`
	APIKeyEnv string `json:"api_key_env"` // e.g. ANTHROPIC_API_KEY; the key itself lives in the environment
	// Anthropic only: let the API retry a declined request on another model.
	ServerFallback bool `json:"server_fallback"`
	MockDelayMs    int  `json:"mock_delay_ms"`
}

// Target is one place a model alias can be served from.
type Target struct {
	Provider string `json:"provider"`
	Model    string `json:"model"`
	// USD per million tokens, used for cost accounting.
	InputPerMTok  float64 `json:"input_per_mtok"`
	OutputPerMTok float64 `json:"output_per_mtok"`
}

// Route maps a model name that clients send to an ordered fallback list.
type Route struct {
	Targets []Target `json:"targets"`
}

type Key struct {
	Name      string   `json:"name"`   // shows up in metrics / usage reports
	SHA256    string   `json:"sha256"` // hex SHA-256 of the client's gateway key
	RPM       int      `json:"rpm"`    // requests per minute
	TPM       int      `json:"tpm"`    // tokens per minute
	AllowList []string `json:"models"` // empty = all routes
}

type Config struct {
	Listen         string           `json:"listen"`
	Providers      []Provider       `json:"providers"`
	Routes         map[string]Route `json:"routes"`
	Keys           []Key            `json:"keys"`
	CacheEntries   int              `json:"cache_entries"`
	CacheTTLSecs   int              `json:"cache_ttl_seconds"`
	MaxRetries     int              `json:"max_retries"` // per target, on retryable errors
	BreakerFails   int              `json:"breaker_failures"`
	BreakerCoolSec int              `json:"breaker_cooldown_seconds"`
	TimeoutSecs    int              `json:"upstream_timeout_seconds"`
}

func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c Config
	if err := json.Unmarshal(raw, &c); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	c.defaults()
	return &c, c.validate()
}

func (c *Config) defaults() {
	if c.Listen == "" {
		c.Listen = ":8080"
	}
	if c.CacheEntries == 0 {
		c.CacheEntries = 10000
	}
	if c.CacheTTLSecs == 0 {
		c.CacheTTLSecs = 600
	}
	if c.MaxRetries == 0 {
		c.MaxRetries = 2
	}
	if c.BreakerFails == 0 {
		c.BreakerFails = 5
	}
	if c.BreakerCoolSec == 0 {
		c.BreakerCoolSec = 30
	}
	if c.TimeoutSecs == 0 {
		c.TimeoutSecs = 600
	}
}

func (c *Config) validate() error {
	names := map[string]bool{}
	for _, p := range c.Providers {
		names[p.Name] = true
	}
	for alias, r := range c.Routes {
		if len(r.Targets) == 0 {
			return fmt.Errorf("route %q has no targets", alias)
		}
		for _, t := range r.Targets {
			if !names[t.Provider] {
				return fmt.Errorf("route %q uses unknown provider %q", alias, t.Provider)
			}
		}
	}
	if len(c.Keys) == 0 {
		return fmt.Errorf("no client keys configured")
	}
	return nil
}

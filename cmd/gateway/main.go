// Command gateway runs the LLM gateway.
//
//	gateway -config gateway.json         start the server
//	gateway hash-key <key>               print the SHA-256 to put in config
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/christmasboii/llm-gateway/internal/config"
	"github.com/christmasboii/llm-gateway/internal/gateway"
	"github.com/christmasboii/llm-gateway/internal/provider"
)

func main() {
	if len(os.Args) == 3 && os.Args[1] == "hash-key" {
		fmt.Println(gateway.HashKey(os.Args[2]))
		return
	}
	path := flag.String("config", "gateway.json", "path to config file")
	flag.Parse()
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))

	cfg, err := config.Load(*path)
	if err != nil {
		log.Error("config", "err", err)
		os.Exit(1)
	}
	upstream := &http.Client{Timeout: time.Duration(cfg.TimeoutSecs) * time.Second}
	providers := map[string]provider.Provider{}
	for _, p := range cfg.Providers {
		key := ""
		if p.APIKeyEnv != "" {
			key = os.Getenv(p.APIKeyEnv)
			if key == "" {
				log.Warn("provider key not set; provider will fail until it is", "provider", p.Name, "env", p.APIKeyEnv)
			}
		}
		switch p.Type {
		case "anthropic":
			base := p.BaseURL
			if base == "" {
				base = "https://api.anthropic.com"
			}
			providers[p.Name] = &provider.Anthropic{BaseURL: base, APIKey: key, ServerFallback: p.ServerFallback, Client: upstream}
		case "openai_compatible":
			providers[p.Name] = &provider.OpenAICompatible{ProviderName: p.Name, BaseURL: p.BaseURL, APIKey: key, Client: upstream}
		case "mock":
			providers[p.Name] = &provider.Mock{ProviderName: p.Name, Delay: time.Duration(p.MockDelayMs) * time.Millisecond}
		default:
			log.Error("unknown provider type", "type", p.Type)
			os.Exit(1)
		}
	}

	gw := gateway.New(cfg, providers, log)
	srv := &http.Server{Addr: cfg.Listen, Handler: gw.Handler(), ReadHeaderTimeout: 10 * time.Second}

	// Graceful shutdown: stop accepting, let in-flight streams finish.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		srv.Shutdown(shutdownCtx)
	}()
	log.Info("listening", "addr", cfg.Listen, "routes", len(cfg.Routes))
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("server", "err", err)
		os.Exit(1)
	}
}

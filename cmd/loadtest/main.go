// Command loadtest measures the gateway's own overhead: it runs the gateway
// in-process against the zero-latency mock provider and fires concurrent
// requests, reporting throughput and latency percentiles.
//
//	go run ./cmd/loadtest -n 20000 -c 64
package main

import (
	"bytes"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sort"
	"sync"
	"time"

	"github.com/christmasboii/llm-gateway/internal/config"
	"github.com/christmasboii/llm-gateway/internal/gateway"
	"github.com/christmasboii/llm-gateway/internal/provider"
)

func main() {
	n := flag.Int("n", 20000, "total requests")
	c := flag.Int("c", 64, "concurrent clients")
	flag.Parse()

	cfg := &config.Config{
		Providers:    []config.Provider{{Name: "mock", Type: "mock"}},
		Routes:       map[string]config.Route{"echo": {Targets: []config.Target{{Provider: "mock", Model: "echo"}}}},
		Keys:         []config.Key{{Name: "bench", SHA256: gateway.HashKey("bench")}},
		CacheEntries: 1000, CacheTTLSecs: 60, MaxRetries: 1, BreakerFails: 5, BreakerCoolSec: 30, TimeoutSecs: 30,
	}
	gw := gateway.New(cfg, map[string]provider.Provider{"mock": &provider.Mock{}}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	srv := httptest.NewServer(gw.Handler())
	defer srv.Close()

	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: *c}}
	body := []byte(`{"model":"echo","messages":[{"role":"user","content":"hello gateway"}]}`)
	lat := make([]time.Duration, *n)
	var wg sync.WaitGroup
	jobs := make(chan int)
	start := time.Now()
	for w := 0; w < *c; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				t0 := time.Now()
				req, _ := http.NewRequest("POST", srv.URL+"/v1/chat/completions", bytes.NewReader(body))
				req.Header.Set("Authorization", "Bearer bench")
				resp, err := client.Do(req)
				if err != nil {
					panic(err)
				}
				io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				lat[i] = time.Since(t0)
			}
		}()
	}
	for i := 0; i < *n; i++ {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	elapsed := time.Since(start)
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	p := func(q float64) time.Duration { return lat[int(q*float64(len(lat)-1))] }
	fmt.Printf("%d requests, %d concurrent: %.0f req/s\n", *n, *c, float64(*n)/elapsed.Seconds())
	fmt.Printf("latency p50 %v | p90 %v | p99 %v\n", p(0.5), p(0.9), p(0.99))
}

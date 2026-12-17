// Package metrics is a tiny Prometheus-format registry (counters and
// histograms with labels), written without dependencies. GET /metrics
// returns the standard text exposition format, so Prometheus and Grafana can
// scrape it directly.
package metrics

import (
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
)

type Registry struct {
	mu       sync.Mutex
	counters map[string]map[string]float64 // name -> labels -> value
	help     map[string]string
	hists    map[string]map[string]*hist
	buckets  map[string][]float64
}

type hist struct {
	counts []uint64
	sum    float64
	count  uint64
}

func New() *Registry {
	return &Registry{counters: map[string]map[string]float64{}, help: map[string]string{},
		hists: map[string]map[string]*hist{}, buckets: map[string][]float64{}}
}

// Labels renders label pairs in a stable order: Labels("a","1","b","2") -> a="1",b="2"
func Labels(kv ...string) string {
	parts := make([]string, 0, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		parts = append(parts, fmt.Sprintf("%s=%q", kv[i], kv[i+1]))
	}
	return strings.Join(parts, ",")
}

func (r *Registry) Add(name, help, labels string, v float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.counters[name] == nil {
		r.counters[name] = map[string]float64{}
		r.help[name] = help
	}
	r.counters[name][labels] += v
}

func (r *Registry) Counter(name, labels string) float64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.counters[name][labels]
}

func (r *Registry) Observe(name, help, labels string, buckets []float64, v float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.hists[name] == nil {
		r.hists[name] = map[string]*hist{}
		r.help[name] = help
		r.buckets[name] = buckets
	}
	h := r.hists[name][labels]
	if h == nil {
		h = &hist{counts: make([]uint64, len(buckets))}
		r.hists[name][labels] = h
	}
	for i, ub := range r.buckets[name] {
		if v <= ub {
			h.counts[i]++
		}
	}
	h.sum += v
	h.count++
}

func join(labels, extra string) string {
	switch {
	case labels == "":
		return "{" + extra + "}"
	case extra == "":
		return "{" + labels + "}"
	}
	return "{" + labels + "," + extra + "}"
}

func (r *Registry) Write(w io.Writer) {
	r.mu.Lock()
	defer r.mu.Unlock()
	names := make([]string, 0, len(r.counters))
	for n := range r.counters {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s counter\n", n, r.help[n], n)
		for _, l := range sortedKeys(r.counters[n]) {
			fmt.Fprintf(w, "%s%s %g\n", n, join(l, ""), r.counters[n][l])
		}
	}
	names = names[:0]
	for n := range r.hists {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s histogram\n", n, r.help[n], n)
		for _, l := range sortedKeys(r.hists[n]) {
			h := r.hists[n][l]
			for i, ub := range r.buckets[n] {
				fmt.Fprintf(w, "%s_bucket%s %d\n", n, join(l, fmt.Sprintf("le=\"%g\"", ub)), h.counts[i])
			}
			fmt.Fprintf(w, "%s_bucket%s %d\n", n, join(l, `le="+Inf"`), h.count)
			fmt.Fprintf(w, "%s_sum%s %g\n%s_count%s %d\n", n, join(l, ""), h.sum, n, join(l, ""), h.count)
		}
	}
}

func sortedKeys[V any](m map[string]V) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}

package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/ing-18/NexusLLM-Gateway/internal/cache"
	"github.com/ing-18/NexusLLM-Gateway/internal/proxy"
	"github.com/ing-18/NexusLLM-Gateway/internal/ratelimit"
	"github.com/ing-18/NexusLLM-Gateway/internal/router"
)

func startMockUpstream(addr, providerName string) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(
			w,
			`{"id":"chatcmpl-mock","provider":%q,"choices":[{"index":0,"message":{"role":"assistant","content":"Hello from %s via NexusLLM-Gateway!"}}]}`,
			providerName,
			providerName,
		)
	})
	go func() {
		_ = http.ListenAndServe(addr, mux)
	}()
}

func main() {
	addr := flag.String("addr", ":8080", "Gateway listen address")
	upstreams := flag.String("upstreams", "", "Comma-separated name=url upstream pairs (empty launches local mock upstream on :19091)")
	rpm := flag.Int("rpm", 600, "Per-tenant Requests Per Minute limit")
	tpm := flag.Int("tpm", 200000, "Per-tenant Tokens Per Minute limit")
	simThreshold := flag.Float64("sim-threshold", 0.86, "L2 vector semantic cache cosine similarity threshold")
	flag.Parse()

	var nodes []router.UpstreamNode
	if *upstreams == "" {
		startMockUpstream("127.0.0.1:19091", "mock-primary")
		nodes = append(nodes, router.UpstreamNode{Name: "mock-primary", BaseURL: "http://127.0.0.1:19091"})
	} else {
		for _, pair := range strings.Split(*upstreams, ",") {
			parts := strings.SplitN(strings.TrimSpace(pair), "=", 2)
			if len(parts) == 2 {
				nodes = append(nodes, router.UpstreamNode{Name: parts[0], BaseURL: parts[1]})
			}
		}
	}

	balancer := router.NewAdaptiveBalancer(nodes, 3, 10*time.Second)
	semCache := cache.NewTwoTierSemanticCache(4096, *simThreshold, 15*time.Minute)
	limiter := ratelimit.NewDualBucketLimiter(*rpm, *tpm)
	gw := proxy.NewGateway(balancer, semCache, limiter)

	srv := &http.Server{
		Addr:              *addr,
		Handler:           gw.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	log.Printf("NexusLLM-Gateway listening on %s (upstreams=%d, RPM=%d, TPM=%d, sim=%.2f)", *addr, len(nodes), *rpm, *tpm, *simThreshold)
	log.Fatal(srv.ListenAndServe())
}

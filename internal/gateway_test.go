package internal_test

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ing-18/NexusLLM-Gateway/internal/cache"
	"github.com/ing-18/NexusLLM-Gateway/internal/proxy"
	"github.com/ing-18/NexusLLM-Gateway/internal/ratelimit"
	"github.com/ing-18/NexusLLM-Gateway/internal/router"
)

func TestTwoTierExactAndSemanticCache(t *testing.T) {
	sc := cache.NewTwoTierSemanticCache(128, 0.82, 5*time.Minute)
	sc.Store("deepseek-chat", "how to configure redis lua dual token bucket rate limiter", `{"answer":"use EVALSHA"}`, 42)

	// 1. L1 Exact Hit (with whitespace normalization)
	resp, tier, ok := sc.Lookup("deepseek-chat", "  How to configure Redis Lua dual token bucket rate limiter  ")
	if !ok || tier != "L1_EXACT" || !strings.Contains(resp, "EVALSHA") {
		t.Fatalf("expected L1_EXACT hit, got ok=%v tier=%s", ok, tier)
	}

	// 2. L2 Semantic Paraphrase Hit
	_, tier2, ok2 := sc.Lookup("deepseek-chat", "how to configure a redis lua dual token bucket rate limiting script")
	if !ok2 || tier2 != "L2_SEMANTIC" {
		t.Fatalf("expected L2_SEMANTIC hit, got ok=%v tier=%s", ok2, tier2)
	}

	// 3. Unrelated Query Miss
	_, tier3, ok3 := sc.Lookup("deepseek-chat", "kubernetes cgroup v2 oomkilled memory page cache")
	if ok3 || tier3 != "MISS" {
		t.Fatalf("expected MISS on unrelated query, got ok=%v tier=%s", ok3, tier3)
	}
}

func TestSingleflightPreventsCacheStampede(t *testing.T) {
	var upstreamHits atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		upstreamHits.Add(1)
		time.Sleep(40 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"coalesced response"}}]}`))
	}))
	defer upstream.Close()

	balancer := router.NewAdaptiveBalancer([]router.UpstreamNode{{Name: "u1", BaseURL: upstream.URL}}, 3, 5*time.Second)
	semCache := cache.NewTwoTierSemanticCache(256, 0.88, 5*time.Minute)
	limiter := ratelimit.NewDualBucketLimiter(1000, 500000)
	gw := proxy.NewGateway(balancer, semCache, limiter)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	const concurrency = 24
	var wg sync.WaitGroup
	wg.Add(concurrency)
	payload := []byte(`{"model":"gpt-4o-mini","messages":[{"role":"user","content":"explain singleflight stampede defense"}]}`)

	for i := 0; i < concurrency; i++ {
		go func() {
			defer wg.Done()
			resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json", bytes.NewReader(payload))
			if err != nil {
				t.Errorf("unexpected post err: %v", err)
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Errorf("expected 200, got %d", resp.StatusCode)
			}
		}()
	}
	wg.Wait()

	if got := upstreamHits.Load(); got != 1 {
		t.Fatalf("expected Singleflight to coalesce %d concurrent requests into 1 upstream call, got %d", concurrency, got)
	}
}

func TestDualBucketRateLimitAndReconcile(t *testing.T) {
	lim := ratelimit.NewDualBucketLimiter(5, 100)

	if !lim.Acquire("tenant-a", 60) {
		t.Fatal("first acquire (60/100 TPM) should succeed")
	}
	if lim.Acquire("tenant-a", 50) {
		t.Fatal("second acquire (50 > remaining 40 TPM) should be rate-limited")
	}

	// Reconcile: actual usage was only 20 tokens instead of estimated 60 -> refunds 40 tokens
	lim.Reconcile("tenant-a", 60, 20)
	if !lim.Acquire("tenant-a", 50) {
		t.Fatal("acquire after token refund reconciliation should succeed")
	}
}

func TestSSEStreamingFailoverAndMetrics(t *testing.T) {
	brokenPrimary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer brokenPrimary.Close()

	healthyBackup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fl, _ := w.(http.Flusher)
		for i := 1; i <= 3; i++ {
			fmt.Fprintf(w, "data: {\"chunk\":%d}\n\n", i)
			fl.Flush()
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
		fl.Flush()
	}))
	defer healthyBackup.Close()

	balancer := router.NewAdaptiveBalancer(
		[]router.UpstreamNode{
			{Name: "primary", BaseURL: brokenPrimary.URL},
			{Name: "backup", BaseURL: healthyBackup.URL},
		},
		2,
		5*time.Second,
	)
	gw := proxy.NewGateway(
		balancer,
		cache.NewTwoTierSemanticCache(128, 0.86, time.Minute),
		ratelimit.NewDualBucketLimiter(100, 100000),
	)
	gwSrv := httptest.NewServer(gw.Handler())
	defer gwSrv.Close()

	reqBody := []byte(`{"model":"gpt-4o-mini","stream":true,"messages":[{"role":"user","content":"stream hello"}]}`)
	resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json", bytes.NewReader(reqBody))
	if err != nil {
		t.Fatalf("streaming request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 after automatic failover, got %d", resp.StatusCode)
	}
	if got := resp.Header.Get("X-Nexus-Upstream"); got != "backup" {
		t.Fatalf("expected failover to backup node, got %q", got)
	}
	rawSSE, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(rawSSE), "[DONE]") {
		t.Fatalf("expected full SSE stream ending in [DONE], got: %s", string(rawSSE))
	}

	mResp, err := http.Get(gwSrv.URL + "/metrics")
	if err != nil {
		t.Fatalf("metrics request failed: %v", err)
	}
	defer mResp.Body.Close()
	mBytes, _ := io.ReadAll(mResp.Body)
	if !strings.Contains(string(mBytes), "nexus_upstream_failovers_total 1") {
		t.Fatalf("expected failover metric increment, got:\n%s", string(mBytes))
	}
}

func BenchmarkSemanticCacheLookup(b *testing.B) {
	sc := cache.NewTwoTierSemanticCache(1024, 0.86, 10*time.Minute)
	for i := 0; i < 256; i++ {
		sc.Store("gpt-4o-mini", fmt.Sprintf("sample technical question number %d about distributed consensus", i), `{"ok":true}`, 32)
	}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _, _ = sc.Lookup("gpt-4o-mini", "sample technical question number 128 about distributed consensus")
		}
	})
}

func BenchmarkDualBucketAcquire(b *testing.B) {
	lim := ratelimit.NewDualBucketLimiter(10000000, 900000000)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = lim.Acquire("bench-tenant", 32)
		}
	})
}

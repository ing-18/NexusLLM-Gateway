package proxy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ing-18/NexusLLM-Gateway/internal/cache"
	"github.com/ing-18/NexusLLM-Gateway/internal/ratelimit"
	"github.com/ing-18/NexusLLM-Gateway/internal/router"
)

type ChatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type ChatCompletionRequest struct {
	Model    string        `json:"model"`
	Messages []ChatMessage `json:"messages"`
	Stream   bool          `json:"stream"`
}

type upstreamResult struct {
	Body       []byte
	TokensUsed int
}

// Gateway coordinates dual token-bucket rate limiting, L1/L2 semantic caching,
// Singleflight stampede protection, and zero-copy SSE streaming failover.
type Gateway struct {
	balancer      *router.AdaptiveBalancer
	semCache      *cache.TwoTierSemanticCache
	limiter       *ratelimit.DualBucketLimiter
	client        *http.Client
	sfGroup       cache.Group[upstreamResult]
	TotalRequests atomic.Uint64
	RateLimited   atomic.Uint64
}

func NewGateway(
	balancer *router.AdaptiveBalancer,
	semCache *cache.TwoTierSemanticCache,
	limiter *ratelimit.DualBucketLimiter,
) *Gateway {
	return &Gateway{
		balancer: balancer,
		semCache: semCache,
		limiter:  limiter,
		client: &http.Client{
			Timeout: 30 * time.Second,
		},
	}
}

func (g *Gateway) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", g.handleHealth)
	mux.HandleFunc("GET /metrics", g.handleMetrics)
	mux.HandleFunc("POST /v1/chat/completions", g.handleChatCompletions)
	return mux
}

func estimatePromptTokens(messages []ChatMessage) int {
	chars := 0
	for _, m := range messages {
		chars += len(m.Content) + 12
	}
	est := chars / 4
	if est < 8 {
		est = 8
	}
	return est
}

func concatMessages(messages []ChatMessage) string {
	var sb strings.Builder
	for _, m := range messages {
		sb.WriteString(m.Role)
		sb.WriteByte(':')
		sb.WriteString(m.Content)
		sb.WriteByte('\n')
	}
	return sb.String()
}

func (g *Gateway) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

func (g *Gateway) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	var sb strings.Builder
	fmt.Fprintf(&sb, "nexus_requests_total %d\n", g.TotalRequests.Load())
	fmt.Fprintf(&sb, "nexus_ratelimited_total %d\n", g.RateLimited.Load())
	fmt.Fprintf(&sb, "nexus_cache_exact_hits_total %d\n", g.semCache.ExactHits.Load())
	fmt.Fprintf(&sb, "nexus_cache_semantic_hits_total %d\n", g.semCache.SemanticHit.Load())
	fmt.Fprintf(&sb, "nexus_cache_misses_total %d\n", g.semCache.Misses.Load())
	fmt.Fprintf(&sb, "nexus_upstream_failovers_total %d\n", g.balancer.Failovers.Load())
	for node, ttft := range g.balancer.NodeTTFTSnapshot() {
		fmt.Fprintf(&sb, "nexus_upstream_ewma_ttft_ms{node=%q} %.3f\n", node, ttft)
	}
	_, _ = io.WriteString(w, sb.String())
}

func (g *Gateway) handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	g.TotalRequests.Add(1)

	rawBody, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	if err != nil {
		http.Error(w, `{"error":"invalid request body"}`, http.StatusBadRequest)
		return
	}

	var req ChatCompletionRequest
	if err := json.Unmarshal(rawBody, &req); err != nil || len(req.Messages) == 0 {
		http.Error(w, `{"error":"malformed chat completion payload"}`, http.StatusBadRequest)
		return
	}
	if req.Model == "" {
		req.Model = "gpt-4o-mini"
	}

	tenantID := r.Header.Get("X-Tenant-ID")
	if tenantID == "" {
		tenantID = "default"
	}

	estTokens := estimatePromptTokens(req.Messages)
	if !g.limiter.Acquire(tenantID, estTokens) {
		g.RateLimited.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":"rate limit exceeded (RPM/TPM dual token bucket)"}`))
		return
	}

	promptKey := concatMessages(req.Messages)

	// Non-streaming path: L1/L2 Semantic Cache + Singleflight coalescing
	if !req.Stream {
		if cachedResp, hitTier, ok := g.semCache.Lookup(req.Model, promptKey); ok {
			g.limiter.Reconcile(tenantID, estTokens, 0)
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Nexus-Cache", hitTier)
			_, _ = io.WriteString(w, cachedResp)
			return
		}

		sfKey := cache.HashKey(cache.NormalizePrompt(req.Model, promptKey))
		res, callErr, shared := g.sfGroup.Do(sfKey, func() (upstreamResult, error) {
			detachedCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 20*time.Second)
			defer cancel()
			return g.forwardJSONWithFailover(detachedCtx, rawBody)
		})
		if callErr != nil {
			g.limiter.Reconcile(tenantID, estTokens, 0)
			http.Error(w, `{"error":"all upstream providers unavailable"}`, http.StatusBadGateway)
			return
		}

		g.semCache.Store(req.Model, promptKey, string(res.Body), res.TokensUsed)
		g.limiter.Reconcile(tenantID, estTokens, res.TokensUsed)

		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Nexus-Cache", "MISS")
		if shared {
			w.Header().Set("X-Nexus-Singleflight", "SHARED")
		}
		_, _ = w.Write(res.Body)
		return
	}

	// Streaming SSE path: zero-copy chunk forwarding, exact TTFT measurement & transparent pre-first-byte failover
	streamTokens, streamErr := g.forwardSSEWithFailover(r.Context(), w, rawBody)
	if streamErr != nil {
		g.limiter.Reconcile(tenantID, estTokens, 0)
		http.Error(w, `{"error":"all streaming upstreams failed"}`, http.StatusBadGateway)
		return
	}
	g.limiter.Reconcile(tenantID, estTokens, estTokens+streamTokens)
}

func (g *Gateway) forwardJSONWithFailover(ctx context.Context, payload []byte) (upstreamResult, error) {
	candidates := g.balancer.CandidateOrder()
	for idx, node := range candidates {
		if idx > 0 {
			g.balancer.Failovers.Add(1)
		}
		start := time.Now()
		upReq, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(node.BaseURL, "/")+"/v1/chat/completions", bytes.NewReader(payload))
		if err != nil {
			continue
		}
		upReq.Header.Set("Content-Type", "application/json")
		if node.APIKey != "" {
			upReq.Header.Set("Authorization", "Bearer "+node.APIKey)
		}

		resp, err := g.client.Do(upReq)
		if err != nil {
			g.balancer.RecordFailure(node.Name)
			continue
		}
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil || resp.StatusCode >= 500 {
			g.balancer.RecordFailure(node.Name)
			continue
		}

		g.balancer.RecordSuccess(node.Name, time.Since(start))
		tokens := len(body) / 4
		return upstreamResult{Body: body, TokensUsed: tokens}, nil
	}
	return upstreamResult{}, errors.New("exhausted upstream candidates")
}

func (g *Gateway) forwardSSEWithFailover(ctx context.Context, w http.ResponseWriter, payload []byte) (int, error) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		return 0, errors.New("streaming unsupported by ResponseWriter")
	}

	candidates := g.balancer.CandidateOrder()
	for idx, node := range candidates {
		if idx > 0 {
			g.balancer.Failovers.Add(1)
		}
		start := time.Now()
		upReq, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(node.BaseURL, "/")+"/v1/chat/completions", bytes.NewReader(payload))
		if err != nil {
			continue
		}
		upReq.Header.Set("Content-Type", "application/json")
		upReq.Header.Set("Accept", "text/event-stream")
		if node.APIKey != "" {
			upReq.Header.Set("Authorization", "Bearer "+node.APIKey)
		}

		resp, err := g.client.Do(upReq)
		if err != nil {
			g.balancer.RecordFailure(node.Name)
			continue
		}
		if resp.StatusCode >= 500 {
			_ = resp.Body.Close()
			g.balancer.RecordFailure(node.Name)
			continue
		}

		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Nexus-Upstream", node.Name)
		w.WriteHeader(http.StatusOK)

		scanner := bufio.NewScanner(resp.Body)
		recordedTTFT := false
		outputChunks := 0

		for scanner.Scan() {
			line := scanner.Text()
			if !recordedTTFT && strings.HasPrefix(line, "data:") {
				g.balancer.RecordSuccess(node.Name, time.Since(start))
				recordedTTFT = true
			}
			if strings.HasPrefix(line, "data:") && !strings.Contains(line, "[DONE]") {
				outputChunks++
			}
			_, _ = io.WriteString(w, line+"\n")
			flusher.Flush()
		}
		_ = resp.Body.Close()
		if !recordedTTFT {
			g.balancer.RecordSuccess(node.Name, time.Since(start))
		}
		return outputChunks * 4, nil
	}
	return 0, errors.New("all streaming upstreams failed")
}

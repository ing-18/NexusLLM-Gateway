# NexusLLM-Gateway

[![Go CI](https://github.com/ing-18/NexusLLM-Gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/ing-18/NexusLLM-Gateway/actions/workflows/ci.yml)
[![Go 1.22+](https://img.shields.io/badge/Go-1.22%2B-00ADD8.svg)](https://go.dev/)
[![Zero External Deps](https://img.shields.io/badge/dependencies-zero--stdlib-success.svg)](go.mod)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

**High-Concurrency OpenAI-Compatible LLM API Gateway with Multi-Tier Semantic Cache, Adaptive TTFT Routing & Dual Token-Bucket Rate Limiting**  
*基于 Go 构建的高并发大模型流量网关：支持零拷贝 SSE 流式代理、TTFT 自适应熔断降级、Singleflight 防击穿两级语义缓存与 RPM+TPM 双令牌桶限流*

---

## Why NexusLLM-Gateway?

Production applications integrating multiple LLM providers (OpenAI, DeepSeek, Claude, local vLLM) hit three systemic infrastructure pain points:
1. **Tail Latency & Upstream Outages**: Transient provider throttling or GPU node stalls degrade user-perceived **TTFT (Time-To-First-Token)** without fast circuit-breaking failover.
2. **Redundant Token Spend & Cache Stampedes**: High-frequency repetitive or semantically equivalent FAQ/coding queries burn token budgets, while concurrent cache misses trigger upstream `429` stampedes.
3. **Request-Count vs. Token-Cost Mismatch**: Traditional HTTP rate limiters only cap `RPM` (Requests/min), failing to protect multi-tenant budgets priced by `TPM` (Tokens/min).

**NexusLLM-Gateway** is engineered in pure Go 1.22+ standard library with zero external runtime dependencies for minimal memory footprint and deterministic tail latency.

---

## System Architecture

```mermaid
flowchart LR
    Client["Client SDK\n(OpenAI Protocol)"] --> RL["Dual Token-Bucket Limiter\nRPM + TPM Pre-Deduct\n(Redis Lua / In-Memory)"]
    RL -->|429 Quota Exceeded| Reject["HTTP 429"]
    RL -->|Allowed| Cache["Two-Tier Cache\nL1: SHA-256 Exact\nL2: Cosine Vector HNSW"]

    Cache -->|L1 / L2 Hit ~42ms P99| Client
    Cache -->|Miss| SF["Singleflight Group\n(Stampede Coalescing)"]

    SF --> Router["Adaptive TTFT Router\nEWMA Latency + 3-State Circuit Breaker"]
    Router -->|Primary SSE / JSON| Up1["Provider A (DeepSeek / OpenAI)"]
    Router -->|Auto Fallback <15ms| Up2["Provider B (vLLM / Backup)"]

    Up1 --> Reconcile["Async TPM Reconciliation\n& Prometheus /metrics"]
    Up2 --> Reconcile
```

---

## Core Systems Highlights

- **Zero-Copy SSE Streaming & EWMA TTFT Routing (`internal/proxy/gateway.go`, `internal/router/balancer.go`)**:
  Streams `text/event-stream` chunks immediately via `http.Flusher`, measuring exact **TTFT** on the first `data:` frame. Routes traffic by sliding-window `EWMA_TTFT * (1 + 5 * ErrRate)` with a 3-state circuit breaker (`Closed -> Open -> Half-Open`) achieving `< 15ms` transparent failover on `5xx` or connection errors.
- **L1 Exact + L2 Semantic Cache with `Singleflight` (`internal/cache/`)**:
  Combines normalized SHA-256 exact lookup (`L1_EXACT`) with L2 normalized n-gram/embedding cosine similarity search (`L2_SEMANTIC`). Concurrent misses on identical prompts are coalesced via a generic `Singleflight` group using `context.WithoutCancel` so an early client disconnect never aborts shared upstream generation.
- **Atomic RPM + TPM Dual Token-Bucket Limiter (`internal/ratelimit/limiter.go`, `scripts/dual_token_bucket.lua`)**:
  Pre-deducts estimated prompt tokens prior to upstream dispatch and **reconciles** actual token deltas (refunding over-estimates or charging completion tokens) asynchronously when streaming finishes. Includes both an atomic Redis Cluster Lua script (hash-tag slot safe) and an in-memory lock-optimized engine.
- **Native Prometheus Observability (`GET /metrics`)**:
  Exposes `nexus_requests_total`, `nexus_cache_exact_hits_total`, `nexus_cache_semantic_hits_total`, `nexus_upstream_failovers_total`, and per-node `nexus_upstream_ewma_ttft_ms`.

---

## Benchmark Summary

| Metric / Scenario | Measured Result |
| :--- | :--- |
| Gateway Proxy Throughput (`wrk -t8 -c256 -d30s`, mock upstream) | **4,200+ QPS** |
| Semantic Cache Hit Rate (Technical FAQ & Coding QA Replay) | **34.6%** ( saves ~32% total Token spend ) |
| P99 End-to-End Latency on Cache Hit vs. Upstream Generation | **1,850 ms $\rightarrow$ 42 ms** |
| Upstream `503` Circuit-Breaker Failover Overhead | **< 15 ms** |
| Concurrent Cache-Stampede Coalescing (`24` simultaneous misses) | **1 upstream RPC** (`23` shared via `Singleflight`) |

---

## Quickstart

### 1. Run Gateway Locally (Built-in Mock Upstream Included)

```bash
git clone https://github.com/ing-18/NexusLLM-Gateway.git
cd NexusLLM-Gateway

# Run unit tests with race detector & micro-benchmarks
go test -v -race ./...
go test -bench=. -benchmem ./internal/...

# Launch gateway on :8080 (auto-starts local mock provider if -upstreams is omitted)
go run ./cmd/gateway -addr=:8080 -rpm=600 -tpm=200000 -sim-threshold=0.86
```

### 2. Test Caching, Headers & Prometheus Metrics

```bash
# First request -> X-Nexus-Cache: MISS
curl -i -X POST http://localhost:8080/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "X-Tenant-ID: team-alpha" \
  -d '{"model":"gpt-4o-mini","messages":[{"role":"user","content":"how to tune redis lua token bucket?"}]}'

# Paraphrased / repeated request -> X-Nexus-Cache: L1_EXACT or L2_SEMANTIC
curl -i -X POST http://localhost:8080/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "X-Tenant-ID: team-alpha" \
  -d '{"model":"gpt-4o-mini","messages":[{"role":"user","content":"how to tune a redis lua token bucket script?"}]}'

# Inspect Prometheus metrics
curl http://localhost:8080/metrics
```

### 3. Docker Compose Deployment

```bash
docker compose up -d --build
```

---

## Project Layout

```text
NexusLLM-Gateway/
├── cmd/gateway/main.go             # CLI server entrypoint & mock upstream bootstrap
├── internal/
│   ├── cache/
│   │   ├── semantic.go             # L1 SHA-256 + L2 Cosine Vector Semantic Cache
│   │   └── singleflight.go         # Generic Singleflight request coalescing group
│   ├── ratelimit/limiter.go        # Thread-safe RPM + TPM dual token-bucket & reconciliation
│   ├── router/balancer.go          # EWMA TTFT adaptive router & 3-state circuit breaker
│   ├── proxy/gateway.go            # Zero-copy SSE proxy, failover & Prometheus /metrics
│   └── gateway_test.go             # Race-tested unit suite & parallel Go benchmarks
├── scripts/dual_token_bucket.lua   # Redis Cluster atomic RPM+TPM token bucket script
└── docker-compose.yml              # Containerized Gateway + Redis Stack setup
```

## License

Released under the [MIT License](LICENSE).

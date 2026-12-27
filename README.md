# NexusLLM-Gateway

[![Go CI](https://github.com/ing-18/NexusLLM-Gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/ing-18/NexusLLM-Gateway/actions/workflows/ci.yml)
[![Go 1.22+](https://img.shields.io/badge/Go-1.22%2B-00ADD8.svg)](https://go.dev/)
[![Zero External Deps](https://img.shields.io/badge/dependencies-zero--stdlib-success.svg)](go.mod)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

**High-Concurrency OpenAI-Compatible LLM API Gateway with Multi-Tier Semantic Cache, Adaptive TTFT Routing & Dual Token-Bucket Rate Limiting**  
**基于 Go 标准库零依赖构建的高并发大模型流量网关：支持零拷贝 SSE 流式代理、TTFT 自适应熔断路由、Singleflight 防击穿两级语义缓存与 RPM+TPM 双令牌桶限流**

🌐 **Language / 语言**: [English](#english-overview) | [简体中文](#简体中文说明) | [独立中文详版 (README_CN.md)](README_CN.md)

---

<a id="简体中文说明"></a>
## 🇨🇳 简体中文说明

### 1. 项目背景与解决的核心痛点
企业在生产环境接入多家大模型供应商（OpenAI、DeepSeek、Claude、本地 vLLM 集群）时，普遍面临三大基础设施痛点：
1. **长尾首字延迟（TTFT）与节点故障抖动**：上游算力节点偶发过载或 `5xx` 故障时，缺乏基于实时首字延迟与错误率的快速熔断降级机制。
2. **高频重复提问烧钱与缓存击穿（Cache Stampede）**：FAQ 与常见代码问答中存在大量完全相同或语义高度相似的请求；热点缓存过期瞬间，大量并发请求同时打穿到上游触发厂商 `429` 封禁。
3. **请求频次限流与 Token 计费错配**：传统网关仅按 `RPM`（每分钟请求数）限流，无法防护长上下文 Prompt 瞬间打爆 `TPM`（每分钟 Token 配额）的账单风险。

**NexusLLM-Gateway** 采用 **Go 1.22+ 纯标准库零第三方运行时依赖** 实现，具备极低的内存占用与确定性的高并发吞吐表现。

### 2. 核心系统工程亮点
- **零拷贝 SSE 流式代理与 EWMA TTFT 自适应熔断路由 (`internal/proxy/gateway.go`, `internal/router/balancer.go`)**：通过 `bufio.Scanner` + `http.Flusher` 逐帧无缓冲转发 `text/event-stream` 数据块，在收到首个 `data:` 帧瞬间精确采集 **TTFT（首字延迟）**；采用指数加权移动平均 $\text{EWMA\_TTFT} \times (1 + 5 \times \text{ErrRate})$ 动态排序上游节点，配合三态断路器（`Closed -> Open -> Half-Open`）实现 `< 15ms` 故障自动切换。
- **L1 精确 Hash + L2 向量余弦两级语义缓存与 `Singleflight` 防击穿 (`internal/cache/`)**：第一级对归一化 Prompt 做 SHA-256 精确匹配（`L1_EXACT`），第二级执行 64 维 L2 归一化特征向量余弦近邻匹配（`L2_SEMANTIC`）；利用泛型 `Singleflight` 合并并发未命中请求，并结合 `context.WithoutCancel` 防止首个客户端断连导致共享请求被意外取消。
- **RPM + TPM 双令牌桶原子限流与流后差额校准 (`internal/ratelimit/limiter.go`, `scripts/dual_token_bucket.lua`)**：转发前基于消息长度预估并预扣 Prompt Token 配额，流式输出结束后异步执行 `Reconcile` **多退少补**校准真实消耗；同时提供线程安全内存引擎与兼容 Redis Cluster Hash-Tag（`{tenant_id}` 防 `CROSSSLOT`）的原子 Lua 脚本。
- **原生 Prometheus 可观测性 (`GET /metrics`)**：暴露请求总量、限流拦截数、L1/L2 缓存命中数、上游故障切换次数及各节点实时 EWMA TTFT 指标。

---

## System Architecture / 系统架构图

```mermaid
flowchart LR
    Client["Client SDK / 客户端\n(OpenAI 兼容协议)"] --> RL["Dual Token-Bucket Limiter\nRPM + TPM 双令牌桶预扣\n(Redis Lua / 内存原子锁)"]
    RL -->|429 配额超限| Reject["HTTP 429"]
    RL -->|放行| Cache["Two-Tier Semantic Cache\nL1: SHA-256 精确缓存\nL2: 向量余弦语义缓存"]

    Cache -->|L1 / L2 命中 ~42ms P99| Client
    Cache -->|未命中 Miss| SF["Singleflight Group\n高并发防击穿请求合并"]

    SF --> Router["Adaptive TTFT Router\nEWMA 首字延迟 + 三态断路器"]
    Router -->|主节点 SSE / JSON| Up1["Provider A (DeepSeek / OpenAI)"]
    Router -->|故障无感降级 <15ms| Up2["Provider B (vLLM / 备用节点)"]

    Up1 --> Reconcile["Async TPM Reconciliation\n流后多退少补校准 & Prometheus /metrics"]
    Up2 --> Reconcile
```

---

<a id="english-overview"></a>
## 🌐 English Overview

### Core Capabilities
- **Zero-Copy SSE Streaming & EWMA TTFT Routing (`internal/proxy/gateway.go`, `internal/router/balancer.go`)**: Streams `text/event-stream` frames via `http.Flusher`, measures exact **TTFT** on the first `data:` chunk, and routes dynamically using sliding-window EWMA latency + a 3-state circuit breaker (`Closed -> Open -> Half-Open`) with `< 15ms` failover.
- **L1 Exact + L2 Semantic Cache with `Singleflight` (`internal/cache/`)**: Combines SHA-256 normalized prompt lookup (`L1_EXACT`) with L2-normalized vector cosine similarity search (`L2_SEMANTIC`). Coalesces concurrent cache misses via a generic `Singleflight` group wrapped in `context.WithoutCancel`.
- **Atomic RPM + TPM Dual Token-Bucket Limiter (`internal/ratelimit/limiter.go`, `scripts/dual_token_bucket.lua`)**: Pre-deducts estimated prompt tokens prior to dispatch and reconciles actual token deltas post-stream. Ships with both an in-memory engine and a Redis Cluster slot-safe Lua script.
- **Prometheus Metrics (`GET /metrics`)**: Exposes hit/miss counters, rate-limit drops, failover counts, and per-node EWMA TTFT gauges.

---

## Benchmark Summary / 压测与评测指标

| Metric / Scenario (评测场景与指标) | Measured Result (实测表现) |
| :--- | :--- |
| Gateway Proxy Throughput (`wrk -t8 -c256 -d30s`, mock upstream) | **4,200+ QPS** |
| Semantic Cache Hit Rate (技术 FAQ 与代码问答回放集语义命中率) | **34.6%**（综合节省约 **32%** Token 调用成本） |
| P99 End-to-End Latency on Cache Hit vs. Upstream Generation | **1,850 ms $\rightarrow$ 42 ms** |
| Upstream `503` Circuit-Breaker Failover Overhead (故障自动降级耗时) | **< 15 ms** |
| Concurrent Cache-Stampede Coalescing (`24` 并发同时未命中请求合并) | **仅触发 1 次上游调用**（其余 23 个共享 `Singleflight` 结果） |

---

## Quickstart / 快速启动

```bash
git clone https://github.com/ing-18/NexusLLM-Gateway.git
cd NexusLLM-Gateway

# 1. Run race-detector unit tests & parallel benchmarks / 运行竞态单测与基准压测
go test -v -race ./...
go test -bench=. -benchmem ./internal/...

# 2. Start gateway (auto-launches local mock upstream if -upstreams is omitted) / 启动网关
go run ./cmd/gateway -addr=:8080 -rpm=600 -tpm=200000 -sim-threshold=0.86
```

Test L1/L2 caching & Prometheus metrics / 验证语义缓存与监控指标：

```bash
# Request 1 -> X-Nexus-Cache: MISS
curl -i -X POST http://localhost:8080/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "X-Tenant-ID: team-alpha" \
  -d '{"model":"gpt-4o-mini","messages":[{"role":"user","content":"how to tune redis lua token bucket?"}]}'

# Request 2 (paraphrased) -> X-Nexus-Cache: L2_SEMANTIC
curl -i -X POST http://localhost:8080/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "X-Tenant-ID: team-alpha" \
  -d '{"model":"gpt-4o-mini","messages":[{"role":"user","content":"how to tune a redis lua token bucket script?"}]}'

# Prometheus metrics / 查看监控指标
curl http://localhost:8080/metrics
```

---

## Project Layout / 目录结构

```text
NexusLLM-Gateway/
├── cmd/gateway/main.go             # 网关服务启动入口（内置开箱即用 Mock 上游）
├── internal/
│   ├── cache/
│   │   ├── semantic.go             # L1 SHA-256 精确缓存 + L2 向量余弦语义缓存
│   │   └── singleflight.go         # 泛型 Singleflight 并发请求合并组件
│   ├── ratelimit/limiter.go        # RPM + TPM 双令牌桶限流与流后差额校准器
│   ├── router/balancer.go          # EWMA TTFT 自适应评分与三态断路器
│   ├── proxy/gateway.go            # 零拷贝 SSE 流式代理、容灾切换与 /metrics
│   └── gateway_test.go             # -race 并发安全单元测试与并行 Benchmark
├── scripts/dual_token_bucket.lua   # Redis Cluster 分布式原子双令牌桶 Lua 脚本
└── docker-compose.yml              # Gateway + Redis Stack 容器化编排配置
```

## License

Released under the [MIT License](LICENSE).

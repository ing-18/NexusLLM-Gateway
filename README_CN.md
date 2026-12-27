# NexusLLM-Gateway（中文系统架构与源码导读）

[![Go CI](https://github.com/ing-18/NexusLLM-Gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/ing-18/NexusLLM-Gateway/actions/workflows/ci.yml)
[![Go 1.22+](https://img.shields.io/badge/Go-1.22%2B-00ADD8.svg)](https://go.dev/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

🌐 [Back to Bilingual / English README](README.md)

## 一、 核心模块与并发安全设计

1. **`internal/cache/singleflight.go` & `semantic.go`**：
   - 使用 Go 1.18+ 泛型手写无外部依赖的 `Group[V any]`，并在 `internal/proxy/gateway.go` 中通过 `context.WithoutCancel(r.Context())` 剥离首请求取消信号，防止第一个客户端超时断连拖垮其余共享等待中的并发协程。
   - `TwoTierSemanticCache` 使用读写锁 `sync.RWMutex` 保障高并发读性能，并通过 `atomic.Uint64` 无锁累加精确命中、语义命中与未命中指标。
2. **`internal/ratelimit/limiter.go` & `scripts/dual_token_bucket.lua`**：
   - 解决大模型流式输出“请求发起时未知最终生成 Token 数”的计费限流难题：请求准入阶段预估输入 Token 预扣减，流结束后调用 `Reconcile` 多退少补。
   - Redis 分布式脚本采用 `KEYS[1] = ratelimit:{tenant_id}:bucket` Hash-Tag 设计，确保在 Redis Cluster 分片集群下处于同一 CRC16 槽位并单线程原子执行。
3. **`internal/router/balancer.go` & `internal/proxy/gateway.go`**：
   - SSE 流式转发每读取一行立即调用 `http.Flusher.Flush()` 实现零缓冲透传，并在首帧 `data:` 到达时更新上游节点的 EWMA TTFT。
   - 三态断路器（`StateClosed` / `StateOpen` / `StateHalfOpen`）在连续失败达到阈值时自动摘除故障节点，冷却期后自动半开探测恢复。

## 二、 运行测试与压测

```bash
go test -v -race ./...
go test -bench=. -benchmem ./internal/...
```

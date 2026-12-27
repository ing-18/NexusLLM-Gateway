package router

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type CircuitState int

const (
	StateClosed CircuitState = iota
	StateOpen
	StateHalfOpen
)

type UpstreamNode struct {
	Name    string
	BaseURL string
	APIKey  string
}

type nodeHealth struct {
	node            UpstreamNode
	ewmaTTFTMs      float64
	ewmaErrRate     float64
	consecutiveFail int
	state           CircuitState
	openedAt        time.Time
}

// AdaptiveBalancer routes LLM traffic using EWMA TTFT (Time-To-First-Token) + error rate scoring
// and protects degraded providers with a 3-state circuit breaker.
type AdaptiveBalancer struct {
	mu            sync.RWMutex
	nodes         map[string]*nodeHealth
	order         []string
	failThreshold int
	openCooldown  time.Duration
	Failovers     atomic.Uint64
}

func NewAdaptiveBalancer(upstreams []UpstreamNode, failThreshold int, openCooldown time.Duration) *AdaptiveBalancer {
	if failThreshold <= 0 {
		failThreshold = 3
	}
	if openCooldown <= 0 {
		openCooldown = 10 * time.Second
	}
	m := make(map[string]*nodeHealth, len(upstreams))
	ord := make([]string, 0, len(upstreams))
	for _, u := range upstreams {
		m[u.Name] = &nodeHealth{
			node:       u,
			ewmaTTFTMs: 120.0,
			state:      StateClosed,
		}
		ord = append(ord, u.Name)
	}
	return &AdaptiveBalancer{
		nodes:         m,
		order:         ord,
		failThreshold: failThreshold,
		openCooldown:  openCooldown,
	}
}

type scoredNode struct {
	node  UpstreamNode
	score float64
}

// CandidateOrder returns eligible upstream nodes ordered by lowest adaptive latency/error penalty.
func (b *AdaptiveBalancer) CandidateOrder() []UpstreamNode {
	now := time.Now()
	b.mu.Lock()
	eligible := make([]scoredNode, 0, len(b.nodes))
	fallbackAll := make([]scoredNode, 0, len(b.nodes))

	for _, name := range b.order {
		nh := b.nodes[name]
		if nh.state == StateOpen && now.Sub(nh.openedAt) >= b.openCooldown {
			nh.state = StateHalfOpen
		}
		penalty := nh.ewmaTTFTMs * (1.0 + 5.0*nh.ewmaErrRate)
		sn := scoredNode{node: nh.node, score: penalty}
		fallbackAll = append(fallbackAll, sn)
		if nh.state != StateOpen {
			eligible = append(eligible, sn)
		}
	}
	b.mu.Unlock()

	target := eligible
	if len(target) == 0 {
		target = fallbackAll
	}
	sort.SliceStable(target, func(i, j int) bool {
		return target[i].score < target[j].score
	})

	out := make([]UpstreamNode, len(target))
	for i, s := range target {
		out[i] = s.node
	}
	return out
}

// RecordSuccess updates sliding EWMA TTFT and closes any half-open circuit.
func (b *AdaptiveBalancer) RecordSuccess(name string, ttft time.Duration) {
	ms := float64(ttft.Microseconds()) / 1000.0
	if ms < 0.1 {
		ms = 0.1
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	nh, ok := b.nodes[name]
	if !ok {
		return
	}
	const alpha = 0.3
	nh.ewmaTTFTMs = (1.0-alpha)*nh.ewmaTTFTMs + alpha*ms
	nh.ewmaErrRate = (1.0 - alpha) * nh.ewmaErrRate
	nh.consecutiveFail = 0
	nh.state = StateClosed
}

// RecordFailure increments consecutive failure count and trips the circuit breaker on threshold.
func (b *AdaptiveBalancer) RecordFailure(name string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	nh, ok := b.nodes[name]
	if !ok {
		return
	}
	const alpha = 0.3
	nh.ewmaErrRate = (1.0-alpha)*nh.ewmaErrRate + alpha*1.0
	nh.consecutiveFail++
	if nh.consecutiveFail >= b.failThreshold || nh.state == StateHalfOpen {
		nh.state = StateOpen
		nh.openedAt = time.Now()
	}
}

func (b *AdaptiveBalancer) NodeTTFTSnapshot() map[string]float64 {
	b.mu.RLock()
	defer b.mu.RUnlock()
	snap := make(map[string]float64, len(b.nodes))
	for k, v := range b.nodes {
		snap[k] = v.ewmaTTFTMs
	}
	return snap
}

package ratelimit

import (
	"math"
	"sync"
	"time"
)

type tenantBucket struct {
	rpm    float64
	tpm    float64
	lastAt time.Time
}

// DualBucketLimiter enforces atomic RPM (Requests/min) and TPM (Tokens/min) quotas per tenant
// with pre-deduction before upstream dispatch and post-stream token delta reconciliation.
type DualBucketLimiter struct {
	mu      sync.Mutex
	maxRPM  float64
	maxTPM  float64
	buckets map[string]*tenantBucket
}

func NewDualBucketLimiter(maxRPM, maxTPM int) *DualBucketLimiter {
	if maxRPM <= 0 {
		maxRPM = 120
	}
	if maxTPM <= 0 {
		maxTPM = 100000
	}
	return &DualBucketLimiter{
		maxRPM:  float64(maxRPM),
		maxTPM:  float64(maxTPM),
		buckets: make(map[string]*tenantBucket),
	}
}

func (l *DualBucketLimiter) getAndRefill(tenantID string, now time.Time) *tenantBucket {
	b, ok := l.buckets[tenantID]
	if !ok {
		b = &tenantBucket{
			rpm:    l.maxRPM,
			tpm:    l.maxTPM,
			lastAt: now,
		}
		l.buckets[tenantID] = b
		return b
	}
	elapsedMin := now.Sub(b.lastAt).Minutes()
	if elapsedMin > 0 {
		b.rpm = math.Min(l.maxRPM, b.rpm+elapsedMin*l.maxRPM)
		b.tpm = math.Min(l.maxTPM, b.tpm+elapsedMin*l.maxTPM)
		b.lastAt = now
	}
	return b
}

// Acquire pre-deducts 1 request and estimatedTokens if both buckets have sufficient quota.
func (l *DualBucketLimiter) Acquire(tenantID string, estimatedTokens int) bool {
	if estimatedTokens < 1 {
		estimatedTokens = 1
	}
	need := float64(estimatedTokens)

	l.mu.Lock()
	defer l.mu.Unlock()

	b := l.getAndRefill(tenantID, time.Now())
	if b.rpm < 1.0 || b.tpm < need {
		return false
	}
	b.rpm -= 1.0
	b.tpm -= need
	return true
}

// Reconcile adjusts the TPM bucket once streaming finishes (refunding over-estimates or charging extra output tokens).
func (l *DualBucketLimiter) Reconcile(tenantID string, estimatedTokens, actualTokens int) {
	delta := float64(actualTokens - estimatedTokens)
	l.mu.Lock()
	defer l.mu.Unlock()

	b := l.getAndRefill(tenantID, time.Now())
	b.tpm = math.Max(0, math.Min(l.maxTPM, b.tpm-delta))
}

// Remaining returns current available (rpm, tpm) for observability/testing.
func (l *DualBucketLimiter) Remaining(tenantID string) (int, int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	b := l.getAndRefill(tenantID, time.Now())
	return int(b.rpm), int(b.tpm)
}

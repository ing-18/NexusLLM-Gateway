package cache

import (
	"crypto/sha256"
	"encoding/hex"
	"hash/fnv"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const EmbedDim = 64

// Entry stores a cached LLM completion along with its L2-normalized semantic vector.
type Entry struct {
	PromptHash string
	Model      string
	Response   string
	TokensUsed int
	Vector     [EmbedDim]float32
	ExpiresAt  time.Time
}

// TwoTierSemanticCache combines L1 exact SHA-256 prompt lookup with L2 cosine similarity lookup.
type TwoTierSemanticCache struct {
	mu          sync.RWMutex
	exact       map[string]*Entry
	vectors     []*Entry
	maxEntries  int
	threshold   float64
	ttl         time.Duration
	ExactHits   atomic.Uint64
	SemanticHit atomic.Uint64
	Misses      atomic.Uint64
}

func NewTwoTierSemanticCache(maxEntries int, threshold float64, ttl time.Duration) *TwoTierSemanticCache {
	if maxEntries <= 0 {
		maxEntries = 2048
	}
	if threshold <= 0 {
		threshold = 0.86
	}
	if ttl <= 0 {
		ttl = 10 * time.Minute
	}
	return &TwoTierSemanticCache{
		exact:      make(map[string]*Entry, maxEntries),
		vectors:    make([]*Entry, 0, maxEntries),
		maxEntries: maxEntries,
		threshold:  threshold,
		ttl:        ttl,
	}
}

func NormalizePrompt(model, prompt string) string {
	fields := strings.Fields(strings.ToLower(strings.TrimSpace(prompt)))
	return strings.ToLower(strings.TrimSpace(model)) + "::" + strings.Join(fields, " ")
}

func HashKey(normalized string) string {
	sum := sha256.Sum256([]byte(normalized))
	return hex.EncodeToString(sum[:])
}

// EmbedText computes a fast deterministic 64-d L2-normalized character/token n-gram embedding.
// In distributed deployments this vector can also be supplied by an external ONNX/Redis HNSW worker.
func EmbedText(text string) [EmbedDim]float32 {
	var vec [EmbedDim]float32
	clean := strings.ToLower(strings.Join(strings.Fields(text), " "))
	runes := []rune(clean)

	for i := 0; i < len(runes); i++ {
		for n := 2; n <= 4 && i+n <= len(runes); n++ {
			gram := string(runes[i : i+n])
			h := fnv.New32a()
			_, _ = h.Write([]byte(gram))
			sum := h.Sum32()
			idx := sum % EmbedDim
			sign := float32(1.0)
			if (sum>>16)&1 == 1 {
				sign = -1.0
			}
			vec[idx] += sign
		}
	}

	var normSq float64
	for _, v := range vec {
		normSq += float64(v * v)
	}
	if normSq > 0 {
		inv := float32(1.0 / math.Sqrt(normSq))
		for i := range vec {
			vec[i] *= inv
		}
	}
	return vec
}

func cosineSim(a, b [EmbedDim]float32) float64 {
	var dot float32
	for i := 0; i < EmbedDim; i++ {
		dot += a[i] * b[i]
	}
	return float64(dot)
}

// Lookup queries L1 exact hash first, then falls back to L2 vector cosine similarity search.
func (c *TwoTierSemanticCache) Lookup(model, prompt string) (resp string, hitType string, ok bool) {
	now := time.Now()
	norm := NormalizePrompt(model, prompt)
	key := HashKey(norm)

	c.mu.RLock()
	if ent, exists := c.exact[key]; exists && now.Before(ent.ExpiresAt) {
		c.mu.RUnlock()
		c.ExactHits.Add(1)
		return ent.Response, "L1_EXACT", true
	}

	qVec := EmbedText(prompt)
	bestSim := -1.0
	var bestEntry *Entry
	for _, ent := range c.vectors {
		if ent.Model != model || !now.Before(ent.ExpiresAt) {
			continue
		}
		sim := cosineSim(qVec, ent.Vector)
		if sim >= c.threshold && sim > bestSim {
			bestSim = sim
			bestEntry = ent
		}
	}
	c.mu.RUnlock()

	if bestEntry != nil {
		c.SemanticHit.Add(1)
		return bestEntry.Response, "L2_SEMANTIC", true
	}

	c.Misses.Add(1)
	return "", "MISS", false
}

// Store inserts or refreshes a prompt completion in both L1 hash map and L2 vector index.
func (c *TwoTierSemanticCache) Store(model, prompt, response string, tokens int) {
	norm := NormalizePrompt(model, prompt)
	key := HashKey(norm)
	ent := &Entry{
		PromptHash: key,
		Model:      model,
		Response:   response,
		TokensUsed: tokens,
		Vector:     EmbedText(prompt),
		ExpiresAt:  time.Now().Add(c.ttl),
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if _, exists := c.exact[key]; !exists && len(c.vectors) >= c.maxEntries {
		oldest := c.vectors[0]
		c.vectors = c.vectors[1:]
		delete(c.exact, oldest.PromptHash)
	}
	c.exact[key] = ent
	c.vectors = append(c.vectors, ent)
}

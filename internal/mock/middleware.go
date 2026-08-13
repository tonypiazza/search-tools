package mock

import (
	"math/rand"
	"net/http"
	"sync"
	"time"
)

// WithErrorInjection wraps h and, with probability rate, responds 503 instead
// of calling h. 503 (not 4xx) so the discover client's retry path is exercised.
// rng makes behavior deterministic when seeded. A rate <= 0 returns h unchanged.
func WithErrorInjection(h http.Handler, rate float64, rng *rand.Rand) http.Handler {
	if rate <= 0 {
		return h
	}
	var mu sync.Mutex
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		inject := rng.Float64() < rate
		mu.Unlock()
		if inject {
			http.Error(w, `{"error":"injected transient failure"}`, http.StatusServiceUnavailable)
			return
		}
		h.ServeHTTP(w, r)
	})
}

// computeDelay returns avg ± up-to-variance using rng. The result is in
// [avg-variance, avg+variance); callers should skip sleeping when it is <= 0.
func computeDelay(avg, variance time.Duration, rng *rand.Rand) time.Duration {
	delay := avg
	if variance > 0 {
		jitter := time.Duration(rng.Int63n(int64(2*variance))) - variance
		delay += jitter
	}
	return delay
}

// WithLatency wraps h and sleeps avg ± up-to-variance before serving. rng makes
// the jitter deterministic when seeded. avg<=0 && variance<=0 returns h unchanged.
func WithLatency(h http.Handler, avg, variance time.Duration, rng *rand.Rand) http.Handler {
	if avg <= 0 && variance <= 0 {
		return h
	}
	var mu sync.Mutex
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		delay := computeDelay(avg, variance, rng)
		mu.Unlock()
		if delay > 0 {
			time.Sleep(delay)
		}
		h.ServeHTTP(w, r)
	})
}

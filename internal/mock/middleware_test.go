package mock

import (
	"math/rand"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"testing"
	"time"
)

func TestErrorInjectionIsDeterministicAndRetryable(t *testing.T) {
	base := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	// rate 1.0 → always inject. Must use a 5xx so the discover client retries.
	h := WithErrorInjection(base, 1.0, rand.New(rand.NewSource(1)))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/_cluster/stats", nil))
	if rec.Code < 500 {
		t.Errorf("rate=1.0 should inject a 5xx, got %d", rec.Code)
	}
}

func TestErrorInjectionZeroRate(t *testing.T) {
	base := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTeapot)
	})
	h := WithErrorInjection(base, 0.0, rand.New(rand.NewSource(1)))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/", nil))
	if rec.Code != http.StatusTeapot {
		t.Errorf("rate=0 should pass through, got %d", rec.Code)
	}
}

func TestErrorInjectionSeedIsReproducible(t *testing.T) {
	base := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	seq := func() []bool {
		rng := rand.New(rand.NewSource(42))
		h := WithErrorInjection(base, 0.5, rng)
		out := make([]bool, 20)
		for i := range out {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest("GET", "/", nil))
			out[i] = rec.Code >= 500
		}
		return out
	}
	a, b := seq(), seq()
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("error injection not deterministic for a fixed seed:\n%v\n%v", a, b)
	}
	// Sanity: rate=0.5 over 20 trials should produce a mix, not all-true/all-false,
	// which also confirms the rng is actually consulted (not a constant).
	var hits int
	for _, v := range a {
		if v {
			hits++
		}
	}
	if hits == 0 || hits == len(a) {
		t.Errorf("rate=0.5 produced %d/%d injections; expected a mix (rng not exercised?)", hits, len(a))
	}
}

func TestErrorInjectionConcurrentRaceSafe(t *testing.T) {
	base := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	h := WithErrorInjection(base, 0.5, rand.New(rand.NewSource(1)))
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest("GET", "/", nil))
		}()
	}
	wg.Wait()
}

func TestComputeDelayBounds(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	avg := 100 * time.Millisecond
	variance := 40 * time.Millisecond
	for i := 0; i < 1000; i++ {
		d := computeDelay(avg, variance, rng)
		if d < avg-variance || d >= avg+variance {
			t.Fatalf("computeDelay out of [%v,%v): got %v", avg-variance, avg+variance, d)
		}
	}
	// Zero variance → exactly avg, deterministically.
	if d := computeDelay(avg, 0, rng); d != avg {
		t.Errorf("zero variance: got %v want %v", d, avg)
	}
}

func TestLatencyZeroIsNoop(t *testing.T) {
	base := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	// avg=0, variance=0 → returns the base handler unchanged, no delay.
	h := WithLatency(base, 0, 0, rand.New(rand.NewSource(1)))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/", nil))
	if rec.Code != http.StatusOK {
		t.Errorf("got %d", rec.Code)
	}
}

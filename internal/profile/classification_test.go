package profile

import "testing"

func TestClassifyWorkload_WriteHeavy(t *testing.T) {
	w := &Workload{
		Indexing: WorkloadIndexing{DocsPerSec: 10000},
		Search:   WorkloadSearch{QueriesPerSec: 500},
	}
	c := ClassifyWorkload(w, nil)

	if c.Pattern != "write-heavy" {
		t.Errorf("expected write-heavy, got %s", c.Pattern)
	}
	if c.WriteRatio < 0.9 {
		t.Errorf("expected write ratio > 0.9, got %.2f", c.WriteRatio)
	}
}

func TestClassifyWorkload_WriteDominant(t *testing.T) {
	w := &Workload{
		Indexing: WorkloadIndexing{DocsPerSec: 7000},
		Search:   WorkloadSearch{QueriesPerSec: 3000},
	}
	c := ClassifyWorkload(w, nil)

	if c.Pattern != "write-dominant" {
		t.Errorf("expected write-dominant, got %s", c.Pattern)
	}
}

func TestClassifyWorkload_ReadHeavy(t *testing.T) {
	w := &Workload{
		Indexing: WorkloadIndexing{DocsPerSec: 100},
		Search:   WorkloadSearch{QueriesPerSec: 5000},
	}
	c := ClassifyWorkload(w, nil)

	if c.Pattern != "read-heavy" {
		t.Errorf("expected read-heavy, got %s", c.Pattern)
	}
	if c.ReadRatio < 0.9 {
		t.Errorf("expected read ratio > 0.9, got %.2f", c.ReadRatio)
	}
}

func TestClassifyWorkload_ReadDominant(t *testing.T) {
	w := &Workload{
		Indexing: WorkloadIndexing{DocsPerSec: 3000},
		Search:   WorkloadSearch{QueriesPerSec: 7000},
	}
	c := ClassifyWorkload(w, nil)

	if c.Pattern != "read-dominant" {
		t.Errorf("expected read-dominant, got %s", c.Pattern)
	}
}

func TestClassifyWorkload_Balanced(t *testing.T) {
	w := &Workload{
		Indexing: WorkloadIndexing{DocsPerSec: 4500},
		Search:   WorkloadSearch{QueriesPerSec: 5500},
	}
	c := ClassifyWorkload(w, nil)

	if c.Pattern != "balanced" {
		t.Errorf("expected balanced, got %s", c.Pattern)
	}
}

func TestClassifyWorkload_Idle(t *testing.T) {
	w := &Workload{}
	c := ClassifyWorkload(w, nil)

	if c.Pattern != "idle" {
		t.Errorf("expected idle, got %s", c.Pattern)
	}
}

func TestClassifyWorkload_BurstFactor(t *testing.T) {
	w := &Workload{
		Indexing: WorkloadIndexing{DocsPerSec: 5000},
		Search:   WorkloadSearch{QueriesPerSec: 1000},
	}
	m := &Monitoring{
		Available:               true,
		PeakIndexingDocsPerSec:  25000, // 5× current
		PeakSearchQueriesPerSec: 2000,  // 2× current
	}

	c := ClassifyWorkload(w, m)

	// Burst factor should be 5.0 (indexing peak / current)
	if c.BurstFactor != 5.0 {
		t.Errorf("expected burst factor 5.0, got %.1f", c.BurstFactor)
	}
}

func TestClassifyWorkload_BurstFactor_SearchDominant(t *testing.T) {
	w := &Workload{
		Indexing: WorkloadIndexing{DocsPerSec: 1000},
		Search:   WorkloadSearch{QueriesPerSec: 500},
	}
	m := &Monitoring{
		Available:               true,
		PeakIndexingDocsPerSec:  2000, // 2×
		PeakSearchQueriesPerSec: 5000, // 10×
	}

	c := ClassifyWorkload(w, m)

	// Should use the larger burst (search = 10×)
	if c.BurstFactor != 10.0 {
		t.Errorf("expected burst factor 10.0, got %.1f", c.BurstFactor)
	}
}

func TestClassifyWorkload_DefaultBurstWithoutMonitoring(t *testing.T) {
	w := &Workload{
		Indexing: WorkloadIndexing{DocsPerSec: 5000},
		Search:   WorkloadSearch{QueriesPerSec: 1000},
	}

	c := ClassifyWorkload(w, nil)

	if c.BurstFactor != DefaultBurstFactor {
		t.Errorf("expected default burst factor %.1f without monitoring, got %.1f", DefaultBurstFactor, c.BurstFactor)
	}
}

func TestClassifyWorkload_BurstFactorOverride(t *testing.T) {
	w := &Workload{
		Indexing: WorkloadIndexing{DocsPerSec: 5000},
		Search:   WorkloadSearch{QueriesPerSec: 1000},
	}

	c := ClassifyWorkload(w, nil, 2.5)

	if c.BurstFactor != 2.5 {
		t.Errorf("expected override burst factor 2.5, got %.1f", c.BurstFactor)
	}
}

package discover

import (
	"testing"

	"github.com/aiven/cluster-assess/internal/profile"
)

func TestComputeSizeDistribution(t *testing.T) {
	sizes := []int64{100, 200, 300, 400, 500, 600, 700, 800, 900, 1000}

	dist := computeSizeDistribution(sizes)

	if dist.Min != 100 {
		t.Errorf("expected min=100, got %d", dist.Min)
	}
	if dist.Max != 1000 {
		t.Errorf("expected max=1000, got %d", dist.Max)
	}
	if dist.Avg != 550 {
		t.Errorf("expected avg=550, got %f", dist.Avg)
	}
	// P50 = 5th element (index 4) = 500
	if dist.P50 != 500 {
		t.Errorf("expected p50=500, got %f", dist.P50)
	}
	// P95 = ceil(0.95*10)-1 = 9th element = 1000
	if dist.P95 != 1000 {
		t.Errorf("expected p95=1000, got %f", dist.P95)
	}
}

func TestComputeSizeDistribution_Empty(t *testing.T) {
	dist := computeSizeDistribution(nil)
	if dist.Min != 0 || dist.Max != 0 || dist.Avg != 0 {
		t.Errorf("expected all zeros for empty input, got %+v", dist)
	}
}

func TestComputeSizeDistribution_Single(t *testing.T) {
	dist := computeSizeDistribution([]int64{42})
	if dist.Min != 42 || dist.Max != 42 {
		t.Errorf("expected min=max=42, got min=%d max=%d", dist.Min, dist.Max)
	}
}

func TestPercentile(t *testing.T) {
	sorted := []int64{10, 20, 30, 40, 50, 60, 70, 80, 90, 100}

	tests := []struct {
		p    int
		want int64
	}{
		{50, 50},
		{95, 100},
		{10, 10},
		{100, 100},
	}
	for _, tc := range tests {
		got := percentile(sorted, tc.p)
		if got != tc.want {
			t.Errorf("percentile(p%d) = %d, want %d", tc.p, got, tc.want)
		}
	}
}

func TestMeasureDepth(t *testing.T) {
	doc := map[string]interface{}{
		"a": map[string]interface{}{
			"b": map[string]interface{}{
				"c": "leaf",
			},
		},
		"x": "flat",
	}

	depth := measureDepth(doc, 0)
	if depth != 2 {
		t.Errorf("expected depth=2, got %d", depth)
	}
}

func TestCountFields(t *testing.T) {
	doc := map[string]interface{}{
		"name":  "test",
		"age":   30,
		"tags":  []interface{}{"a", "b", "c"},
		"nested": map[string]interface{}{
			"inner": "value",
		},
	}

	fieldCounts := make(map[string]int)
	fieldBytes := make(map[string][]int)
	var maxNesting, maxArrayLen, totalArrayLen, arrayCount int

	count := countFields(doc, "", fieldCounts, fieldBytes, 0, &maxNesting, &maxArrayLen, &totalArrayLen, &arrayCount)

	// name, age, tags, nested, nested.inner = 5
	if count != 5 {
		t.Errorf("expected 5 fields, got %d", count)
	}
	if maxArrayLen != 3 {
		t.Errorf("expected maxArrayLen=3, got %d", maxArrayLen)
	}
	if arrayCount != 1 {
		t.Errorf("expected arrayCount=1, got %d", arrayCount)
	}
	if maxNesting != 1 {
		t.Errorf("expected maxNesting=1, got %d", maxNesting)
	}
}

// Verify SamplingConfig defaults
func TestSamplingConfig_Defaults(t *testing.T) {
	cfg := SamplingConfig{}
	if cfg.Percent != 0 {
		t.Errorf("expected zero-value percent before normalization")
	}
	// The actual normalization happens inside CollectSampling
}

// Verify profile types are correctly structured
func TestShardSampling_Structure(t *testing.T) {
	s := profile.ShardSampling{
		ShardID:     0,
		DocsSampled: 100,
		DocSizeBytes: profile.SizeDistribution{
			Min: 50,
			Max: 500,
			Avg: 200,
			P50: 180,
			P95: 450,
		},
		FieldDensity: profile.FieldDensity{Avg: 0.8, Min: 0.5},
		Sparsity:     profile.Sparsity{TotalFields: 20, FrequentlyAbsentFields: 5, FrequentlyAbsentRatio: 0.25},
		NestingDepth: profile.NestingDepth{Max: 3, Avg: 1.5},
		ArrayLengths: profile.ArrayLengths{Max: 10, Avg: 3.2},
	}

	if s.ShardID != 0 {
		t.Error("unexpected shard ID")
	}
	if s.Sparsity.FrequentlyAbsentRatio != 0.25 {
		t.Error("unexpected sparsity ratio")
	}
}

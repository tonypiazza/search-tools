package mock

import "testing"

func TestDefaultClusterStatsAreSelfConsistent(t *testing.T) {
	c := DefaultCluster()

	if len(c.Nodes) == 0 {
		t.Fatal("default cluster has no nodes")
	}

	stats := c.ClusterStats()

	if stats.Nodes.Count.Total != len(c.Nodes) {
		t.Errorf("stats node total %d != len(Nodes) %d", stats.Nodes.Count.Total, len(c.Nodes))
	}
	if stats.Indices.Count != len(c.Indices) {
		t.Errorf("stats index count %d != len(Indices) %d", stats.Indices.Count, len(c.Indices))
	}

	// Docs and store size must be the sum across indices (single source of truth).
	var wantDocs int64
	var wantBytes int64
	for _, idx := range c.Indices {
		wantDocs += idx.Docs
		wantBytes += idx.SizeBytes
	}
	if stats.Indices.Docs.Count != wantDocs {
		t.Errorf("stats docs %d != summed docs %d", stats.Indices.Docs.Count, wantDocs)
	}
	if stats.Indices.Store.SizeInBytes != wantBytes {
		t.Errorf("stats store %d != summed bytes %d", stats.Indices.Store.SizeInBytes, wantBytes)
	}
	if stats.Status != "green" {
		t.Errorf("expected green status, got %q", stats.Status)
	}

	var wantPrimaries, wantTotalShards int
	for _, idx := range c.Indices {
		wantPrimaries += idx.Shards
		wantTotalShards += idx.Shards * (1 + idx.Replicas)
	}
	if stats.Indices.Shards.Primaries != wantPrimaries {
		t.Errorf("stats primaries %d != summed primaries %d", stats.Indices.Shards.Primaries, wantPrimaries)
	}
	if stats.Indices.Shards.Total != wantTotalShards {
		t.Errorf("stats total shards %d != summed total shards %d", stats.Indices.Shards.Total, wantTotalShards)
	}
}

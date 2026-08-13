package mock

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadConfigBuildsCluster(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cluster.json")
	content := `{
		"distribution": "elasticsearch",
		"version": "8.13.0",
		"cluster_name": "from-file",
		"nodes": [
			{"id":"n1","name":"n1","ip":"10.0.0.1","roles":["master","data"],"mem_total":17179869184,"heap_max":8589934592,"heap_used":4294967296,"fs_total":1000000000000,"fs_available":700000000000,"processors":8}
		],
		"indices": [
			{"name":"my-index","shards":2,"replicas":1,"docs":1000,"size_bytes":1048576,"refresh_interval":"1s","codec":"default"}
		]
	}`
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}

	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	c := cfg.BuildCluster()

	if c.Distribution != Elasticsearch {
		t.Errorf("distribution: got %q want elasticsearch", c.Distribution)
	}
	if c.ClusterName != "from-file" {
		t.Errorf("name: got %q", c.ClusterName)
	}
	if len(c.Nodes) != 1 || c.Nodes[0].Name != "n1" {
		t.Errorf("nodes not loaded: %+v", c.Nodes)
	}
	if len(c.Indices) != 1 || c.Indices[0].Name != "my-index" {
		t.Errorf("indices not loaded: %+v", c.Indices)
	}
}

func TestLoadConfigEmptyUsesDefaults(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "empty.json")
	if err := os.WriteFile(path, []byte(`{}`), 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	c := cfg.BuildCluster()
	// Empty config => fall back to DefaultCluster's values.
	def := DefaultCluster()
	if c.Distribution != def.Distribution {
		t.Errorf("distribution: got %q want default %q", c.Distribution, def.Distribution)
	}
	if len(c.Nodes) != len(def.Nodes) {
		t.Errorf("nodes: got %d want default %d", len(c.Nodes), len(def.Nodes))
	}
	if len(c.Indices) != len(def.Indices) {
		t.Errorf("indices: got %d want default %d", len(c.Indices), len(def.Indices))
	}
}

func TestLoadConfigPartialOverlaysDefaults(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "partial.json")
	// Only distribution is set; nodes/indices/version omitted → keep defaults.
	if err := os.WriteFile(path, []byte(`{"distribution":"elasticsearch"}`), 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	c := cfg.BuildCluster()
	def := DefaultCluster()

	if c.Distribution != Elasticsearch {
		t.Errorf("distribution: got %q want elasticsearch", c.Distribution)
	}
	// Unspecified fields keep DefaultCluster values.
	if c.Version != def.Version {
		t.Errorf("version: got %q want default %q", c.Version, def.Version)
	}
	if len(c.Nodes) != len(def.Nodes) {
		t.Errorf("nodes: got %d want default %d", len(c.Nodes), len(def.Nodes))
	}
	if len(c.Indices) != len(def.Indices) {
		t.Errorf("indices: got %d want default %d", len(c.Indices), len(def.Indices))
	}
}

func TestLoadConfigErrors(t *testing.T) {
	if _, err := LoadConfig("/nonexistent/path/cluster.json"); err == nil {
		t.Error("expected error for missing file")
	}
	dir := t.TempDir()
	bad := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(bad, []byte(`{not valid json`), 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(bad); err == nil {
		t.Error("expected error for malformed json")
	}
}

func TestLoadConfigCarriesCircuitBreakerFields(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cb.json")
	content := `{"knn_circuit_breaker_triggered": true, "bulk_rejection_rate": 0.25}`
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	c := cfg.BuildCluster()
	if !c.KNNCircuitBreakerTriggered {
		t.Error("KNNCircuitBreakerTriggered not carried from config")
	}
	if c.BulkRejectionRate != 0.25 {
		t.Errorf("BulkRejectionRate: got %v want 0.25", c.BulkRejectionRate)
	}
}

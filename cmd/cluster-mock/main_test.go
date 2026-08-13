package main

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/aiven/cluster-assess/internal/discover"
	"github.com/aiven/cluster-assess/internal/mock"
)

func TestBuildClusterDefault(t *testing.T) {
	c, err := buildCluster(buildOpts{})
	if err != nil {
		t.Fatalf("buildCluster: %v", err)
	}
	def := mock.DefaultCluster()
	if c.Distribution != def.Distribution || len(c.Nodes) != len(def.Nodes) {
		t.Errorf("default mismatch: dist=%q nodes=%d", c.Distribution, len(c.Nodes))
	}
}

func TestBuildClusterOverridesWinOverConfig(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "c.json")
	// config says opensearch / 2.13.0; flags must override to elasticsearch / 9.9.9
	if err := os.WriteFile(path, []byte(`{"distribution":"opensearch","version":"2.13.0"}`), 0644); err != nil {
		t.Fatal(err)
	}
	c, err := buildCluster(buildOpts{configPath: path, distribution: "elasticsearch", version: "9.9.9"})
	if err != nil {
		t.Fatalf("buildCluster: %v", err)
	}
	if c.Distribution != mock.Elasticsearch {
		t.Errorf("distribution: got %q want elasticsearch (flag should win over config)", c.Distribution)
	}
	if c.Version != "9.9.9" {
		t.Errorf("version: got %q want 9.9.9 (flag should win over config)", c.Version)
	}
}

func TestBuildClusterBadConfigErrors(t *testing.T) {
	if _, err := buildCluster(buildOpts{configPath: "/nonexistent/cluster.json"}); err == nil {
		t.Error("expected error for missing config file")
	}
}

func TestBuildClusterAppliesCircuitBreakerOverrides(t *testing.T) {
	// No config file; CB overrides applied directly.
	c, err := buildCluster(buildOpts{
		knnCircuitBreaker:    true,
		knnCircuitBreakerSet: true,
		bulkRejectionRate:    0.5,
		bulkRejectionRateSet: true,
	})
	if err != nil {
		t.Fatalf("buildCluster: %v", err)
	}
	if !c.KNNCircuitBreakerTriggered {
		t.Error("knn circuit breaker override not applied")
	}
	if c.BulkRejectionRate != 0.5 {
		t.Errorf("bulk rejection rate: got %v want 0.5", c.BulkRejectionRate)
	}
}

func TestBuildClusterCircuitBreakerUnsetKeepsConfig(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cb.json")
	if err := os.WriteFile(path, []byte(`{"bulk_rejection_rate":0.3,"knn_circuit_breaker_triggered":true}`), 0644); err != nil {
		t.Fatal(err)
	}
	// Flags NOT set (Set=false) → config values preserved.
	c, err := buildCluster(buildOpts{configPath: path})
	if err != nil {
		t.Fatalf("buildCluster: %v", err)
	}
	if !c.KNNCircuitBreakerTriggered {
		t.Error("config knn breaker should be preserved when flag unset")
	}
	if c.BulkRejectionRate != 0.3 {
		t.Errorf("config bulk rate should be preserved when flag unset: got %v", c.BulkRejectionRate)
	}
}

func TestBuildClusterExplicitZeroOverridesConfig(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cb.json")
	if err := os.WriteFile(path, []byte(`{"bulk_rejection_rate":0.3}`), 0644); err != nil {
		t.Fatal(err)
	}
	// Explicit --bulk-rejection-rate 0 (Set=true, value=0) must override the
	// config's 0.3 — this is the case the *Set mechanism exists for, distinct
	// from an unset flag which would preserve 0.3.
	c, err := buildCluster(buildOpts{configPath: path, bulkRejectionRate: 0, bulkRejectionRateSet: true})
	if err != nil {
		t.Fatalf("buildCluster: %v", err)
	}
	if c.BulkRejectionRate != 0 {
		t.Errorf("explicit --bulk-rejection-rate 0 should override config 0.3, got %v", c.BulkRejectionRate)
	}
}

func TestAssessRunsAgainstMock(t *testing.T) {
	c := mock.DefaultCluster()
	srv := httptest.NewServer(mock.NewRouter(c))
	defer srv.Close()

	client, err := discover.NewClient(discover.ClientConfig{Host: srv.URL, MaxRetries: 0})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	ctx := context.Background()

	info, err := discover.CollectClusterInfo(ctx, client)
	if err != nil {
		t.Fatalf("CollectClusterInfo: %v", err)
	}
	if info.Version != c.Version {
		t.Errorf("version: got %q want %q", info.Version, c.Version)
	}

	nodes, _, err := discover.CollectNodes(ctx, client)
	if err != nil {
		t.Fatalf("CollectNodes: %v", err)
	}
	if nodes.Total != len(c.Nodes) {
		t.Errorf("nodes: got %d want %d", nodes.Total, len(c.Nodes))
	}

	indices, err := discover.CollectIndices(ctx, client)
	if err != nil {
		t.Fatalf("CollectIndices: %v", err)
	}
	if len(indices.Items) != len(c.Indices) {
		t.Errorf("indices: got %d want %d", len(indices.Items), len(c.Indices))
	}
}

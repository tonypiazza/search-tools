package mock

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/aiven/cluster-assess/internal/discover"
)

func TestDiscoverCollectsIndices(t *testing.T) {
	c := DefaultCluster()
	srv := httptest.NewServer(NewRouter(c))
	defer srv.Close()

	client, _ := discover.NewClient(discover.ClientConfig{Host: srv.URL, MaxRetries: 0})

	indices, err := discover.CollectIndices(context.Background(), client)
	if err != nil {
		t.Fatalf("CollectIndices: %v", err)
	}
	if len(indices.Items) != len(c.Indices) {
		t.Fatalf("got %d indices, want %d", len(indices.Items), len(c.Indices))
	}
	var found bool
	for _, idx := range indices.Items {
		if idx.Name == "logs-000001" {
			found = true
			if idx.PrimaryShards != 3 {
				t.Errorf("logs-000001 primaries: got %d want 3", idx.PrimaryShards)
			}
		}
	}
	if !found {
		t.Error("logs-000001 not found in collected indices")
	}

	// Directly verify the settings/mapping endpoints. CollectIndices swallows
	// settings/mapping errors, so without these assertions a regression in the
	// settingsPayload/mappingPayload JSON shape would go unnoticed.
	var metrics bool
	for _, idx := range indices.Items {
		if idx.Name != "metrics-000001" {
			continue
		}
		metrics = true
		if idx.Settings.Codec != "best_compression" {
			t.Errorf("metrics-000001 codec: got %q want %q", idx.Settings.Codec, "best_compression")
		}
		if idx.Settings.RefreshInterval != "5s" {
			t.Errorf("metrics-000001 refresh_interval: got %q want %q", idx.Settings.RefreshInterval, "5s")
		}
		var valueType string
		for _, f := range idx.Mapping.Fields {
			if f.Path == "value" {
				valueType = f.Type
			}
		}
		if valueType != "double" {
			t.Errorf("metrics-000001 mapping field \"value\" type: got %q want %q", valueType, "double")
		}
	}
	if !metrics {
		t.Error("metrics-000001 not found in collected indices")
	}
}

func TestDistributionGating(t *testing.T) {
	get := func(c *Cluster, path string) int {
		srv := httptest.NewServer(NewRouter(c))
		defer srv.Close()
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}

	os := DefaultCluster() // OpenSearch
	es := DefaultCluster()
	es.Distribution = Elasticsearch

	// ES-only endpoints: 404 on OpenSearch, present on ES.
	if code := get(os, "/_ilm/policy"); code != http.StatusNotFound {
		t.Errorf("/_ilm/policy on OpenSearch: got %d want 404", code)
	}
	if code := get(es, "/_ilm/policy"); code != http.StatusOK {
		t.Errorf("/_ilm/policy on Elasticsearch: got %d want 200", code)
	}

	// OpenSearch-only endpoints: present on OpenSearch, 404 on ES.
	if code := get(os, "/_plugins/_ism/policies"); code != http.StatusOK {
		t.Errorf("/_plugins/_ism/policies on OpenSearch: got %d want 200", code)
	}
	if code := get(es, "/_plugins/_ism/policies"); code != http.StatusNotFound {
		t.Errorf("/_plugins/_ism/policies on Elasticsearch: got %d want 404", code)
	}
}

func TestDiscoverCollectsNodes(t *testing.T) {
	c := DefaultCluster()
	srv := httptest.NewServer(NewRouter(c))
	defer srv.Close()

	client, _ := discover.NewClient(discover.ClientConfig{Host: srv.URL, MaxRetries: 0})

	nodes, _, err := discover.CollectNodes(context.Background(), client)
	if err != nil {
		t.Fatalf("CollectNodes: %v", err)
	}
	if nodes.Total != len(c.Nodes) {
		t.Fatalf("got %d nodes, want %d", nodes.Total, len(c.Nodes))
	}

	// CollectNodes swallows fs-stats errors, so assert disk size to lock the fs payload shape.
	var gotDisk bool
	for _, topo := range nodes.Topologies {
		if topo.DiskGB > 0 {
			gotDisk = true
		}
	}
	if !gotDisk {
		t.Error("no topology has DiskGB > 0; fs stats payload not parsed")
	}
}

func TestKNNCircuitBreakerStateIsConfigurable(t *testing.T) {
	c := DefaultCluster()
	c.KNNCircuitBreakerTriggered = true
	srv := httptest.NewServer(NewRouter(c))
	defer srv.Close()

	client, _ := discover.NewClient(discover.ClientConfig{Host: srv.URL, MaxRetries: 0})

	var resp map[string]interface{}
	if err := client.GetJSON(context.Background(), "/_plugins/_knn/stats", &resp); err != nil {
		t.Fatalf("knn stats: %v", err)
	}
	if got, _ := resp["knn_circuit_breaker_triggered"].(bool); !got {
		t.Errorf("knn_circuit_breaker_triggered: got %v want true", resp["knn_circuit_breaker_triggered"])
	}
}

func TestCatIndicesPatternFiltersMonitoring(t *testing.T) {
	c := DefaultCluster()
	srv := httptest.NewServer(NewRouter(c))
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/_cat/indices/.monitoring-*")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer resp.Body.Close()
	var rows []map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&rows); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(rows) != 0 {
		t.Errorf("expected 0 monitoring indices, got %d", len(rows))
	}
	// Base route still returns all.
	resp2, err := http.Get(srv.URL + "/_cat/indices")
	if err != nil {
		t.Fatalf("GET base: %v", err)
	}
	defer resp2.Body.Close()
	var all []map[string]interface{}
	json.NewDecoder(resp2.Body).Decode(&all)
	if len(all) != len(c.Indices) {
		t.Errorf("base _cat/indices: got %d want %d", len(all), len(c.Indices))
	}
}

func TestMigrationDeprecationsGating(t *testing.T) {
	// ES: 200. OpenSearch: 404 (NOT 405).
	es := DefaultCluster()
	es.Distribution = Elasticsearch
	srvES := httptest.NewServer(NewRouter(es))
	defer srvES.Close()
	r1, _ := http.Get(srvES.URL + "/_migration/deprecations")
	r1.Body.Close()
	if r1.StatusCode != http.StatusOK {
		t.Errorf("ES /_migration/deprecations: got %d want 200", r1.StatusCode)
	}
	os := DefaultCluster() // OpenSearch
	srvOS := httptest.NewServer(NewRouter(os))
	defer srvOS.Close()
	r2, _ := http.Get(srvOS.URL + "/_migration/deprecations")
	r2.Body.Close()
	if r2.StatusCode != http.StatusNotFound {
		t.Errorf("OS /_migration/deprecations: got %d want 404 (not 405)", r2.StatusCode)
	}
}

package discover

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestCollectClusterInfo(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/_cluster/stats":
			json.NewEncoder(w).Encode(ClusterStats{
				ClusterName: "test-cluster",
				ClusterUUID: "abc-123",
				Status:      "green",
			})
		case "/_cluster/settings":
			w.Write([]byte(`{"persistent":{"cluster.routing.allocation.enable":"all"},"transient":{},"defaults":{}}`))
		case "/":
			w.Write([]byte(`{"version":{"number":"8.12.1"}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c, _ := NewClient(ClientConfig{Host: srv.URL, MaxRetries: 0})
	info, err := CollectClusterInfo(context.Background(), c)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if info.Name != "test-cluster" {
		t.Errorf("expected cluster name test-cluster, got %s", info.Name)
	}
	if info.UUID != "abc-123" {
		t.Errorf("expected UUID abc-123, got %s", info.UUID)
	}
	if info.Version != "8.12.1" {
		t.Errorf("expected version 8.12.1, got %s", info.Version)
	}
	if info.Settings.Persistent["cluster.routing.allocation.enable"] != "all" {
		t.Error("expected persistent setting not found")
	}
}

func TestCollectClusterInfo_FailsOnMissingStats(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(500)
		w.Write([]byte(`{"error":"cluster not ready"}`))
	}))
	defer srv.Close()

	c, _ := NewClient(ClientConfig{Host: srv.URL, MaxRetries: 0})
	_, err := CollectClusterInfo(context.Background(), c)
	if err == nil {
		t.Fatal("expected error when cluster stats fails")
	}
}

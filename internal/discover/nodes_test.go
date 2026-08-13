package discover

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestCollectNodes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/_nodes":
			resp := NodesInfoResponse{
				Nodes: map[string]NodeInfo{
					"node1": {
						Name:  "node-1",
						Host:  "10.0.0.1",
						Roles: []string{"data", "master", "ingest"},
						OS: struct {
							Name                string `json:"name"`
							PrettyName          string `json:"pretty_name"`
							AvailableProcessors int    `json:"available_processors"`
							AllocatedProcessors int    `json:"allocated_processors"`
							Mem                 struct {
								TotalInBytes int64 `json:"total_in_bytes"`
							} `json:"mem"`
						}{
							PrettyName:          "Linux",
							AvailableProcessors: 8,
							Mem:                 struct{ TotalInBytes int64 `json:"total_in_bytes"` }{TotalInBytes: 32 * 1024 * 1024 * 1024},
						},
						JVM: struct {
							Version string `json:"version"`
							Mem     struct {
								HeapMaxInBytes int64 `json:"heap_max_in_bytes"`
							} `json:"mem"`
						}{
							Version: "17.0.6",
							Mem:     struct{ HeapMaxInBytes int64 `json:"heap_max_in_bytes"` }{HeapMaxInBytes: 16 * 1024 * 1024 * 1024},
						},
					},
					"node2": {
						Name:  "node-2",
						Host:  "10.0.0.2",
						Roles: []string{"data", "master", "ingest"},
						OS: struct {
							Name                string `json:"name"`
							PrettyName          string `json:"pretty_name"`
							AvailableProcessors int    `json:"available_processors"`
							AllocatedProcessors int    `json:"allocated_processors"`
							Mem                 struct {
								TotalInBytes int64 `json:"total_in_bytes"`
							} `json:"mem"`
						}{
							PrettyName:          "Linux",
							AvailableProcessors: 8,
							Mem:                 struct{ TotalInBytes int64 `json:"total_in_bytes"` }{TotalInBytes: 32 * 1024 * 1024 * 1024},
						},
						JVM: struct {
							Version string `json:"version"`
							Mem     struct {
								HeapMaxInBytes int64 `json:"heap_max_in_bytes"`
							} `json:"mem"`
						}{
							Version: "17.0.6",
							Mem:     struct{ HeapMaxInBytes int64 `json:"heap_max_in_bytes"` }{HeapMaxInBytes: 16 * 1024 * 1024 * 1024},
						},
					},
				},
			}
			json.NewEncoder(w).Encode(resp)
		case "/_nodes/stats/fs":
			w.Write([]byte(`{"nodes":{}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c, _ := NewClient(ClientConfig{Host: srv.URL, MaxRetries: 0})
	nodes, nodeInfos, err := CollectNodes(context.Background(), c)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if nodes.Total != 2 {
		t.Errorf("expected 2 total nodes, got %d", nodes.Total)
	}
	if nodes.ByRole["data"] != 2 {
		t.Errorf("expected 2 data nodes, got %d", nodes.ByRole["data"])
	}
	if nodes.ByRole["master"] != 2 {
		t.Errorf("expected 2 master nodes, got %d", nodes.ByRole["master"])
	}
	if len(nodes.Topologies) != 1 {
		t.Errorf("expected 1 topology (identical nodes), got %d", len(nodes.Topologies))
	}
	if len(nodes.Topologies) == 1 && nodes.Topologies[0].Count != 2 {
		t.Errorf("expected topology count=2, got %d", nodes.Topologies[0].Count)
	}
	if len(nodeInfos) != 2 {
		t.Errorf("expected 2 node infos returned, got %d", len(nodeInfos))
	}
}

func TestSortedStrings(t *testing.T) {
	input := []string{"data", "master", "ingest", "coordinating_only"}
	result := sortedStrings(input)

	expected := []string{"coordinating_only", "data", "ingest", "master"}
	for i, v := range expected {
		if result[i] != v {
			t.Errorf("position %d: expected %s, got %s", i, v, result[i])
		}
	}

	// Original should be unchanged
	if input[0] != "data" {
		t.Error("original slice was modified")
	}
}

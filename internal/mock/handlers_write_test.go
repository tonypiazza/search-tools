package mock

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aiven/cluster-assess/internal/discover"
)

func TestBulkReportsPerItemSuccess(t *testing.T) {
	c := DefaultCluster()
	srv := httptest.NewServer(NewRouter(c))
	defer srv.Close()

	client, _ := discover.NewClient(discover.ClientConfig{Host: srv.URL, MaxRetries: 0})

	body := strings.Join([]string{
		`{"index":{"_index":"logs-000001"}}`,
		`{"message":"a"}`,
		`{"index":{"_index":"logs-000001"}}`,
		`{"message":"b"}`,
		"",
	}, "\n")

	raw, err := client.Post(context.Background(), "/_bulk", strings.NewReader(body))
	if err != nil {
		t.Fatalf("bulk: %v", err)
	}

	var resp struct {
		Errors bool `json:"errors"`
		Items  []struct {
			Index struct {
				Status int `json:"status"`
			} `json:"index"`
		} `json:"items"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatalf("unmarshal bulk resp: %v", err)
	}
	if resp.Errors {
		t.Error("expected errors=false")
	}
	if len(resp.Items) != 2 {
		t.Fatalf("expected 2 items, got %d", len(resp.Items))
	}
	for i, it := range resp.Items {
		if it.Index.Status != 201 {
			t.Errorf("item %d status: got %d want 201", i, it.Index.Status)
		}
	}
}

// TestAllReplicasSettings verifies the GET /_all/_settings/index.number_of_replicas
// response decodes into the exact struct that internal/ingest/replicas.go
// (DisableReplicas) uses, with the replica count as a string.
func TestAllReplicasSettings(t *testing.T) {
	c := DefaultCluster()
	srv := httptest.NewServer(NewRouter(c))
	defer srv.Close()

	client, _ := discover.NewClient(discover.ClientConfig{Host: srv.URL, MaxRetries: 0})

	// Mirror the decode target from internal/ingest/replicas.go DisableReplicas.
	var settings map[string]struct {
		Settings struct {
			Index struct {
				NumberOfReplicas string `json:"number_of_replicas"`
			} `json:"index"`
		} `json:"settings"`
	}
	if err := client.GetJSON(context.Background(), "/_all/_settings/index.number_of_replicas", &settings); err != nil {
		t.Fatalf("get replica settings: %v", err)
	}

	s, ok := settings["logs-000001"]
	if !ok {
		t.Fatalf("expected logs-000001 in settings, got keys %v", keysOf(settings))
	}
	if got := s.Settings.Index.NumberOfReplicas; got != "1" {
		t.Errorf("number_of_replicas: got %q want %q", got, "1")
	}
}

func keysOf[V any](m map[string]V) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	return ks
}

func TestSearchReturnsHits(t *testing.T) {
	c := DefaultCluster()
	srv := httptest.NewServer(NewRouter(c))
	defer srv.Close()

	client, _ := discover.NewClient(discover.ClientConfig{Host: srv.URL, MaxRetries: 0})
	raw, err := client.Post(context.Background(), "/logs-000001/_search",
		strings.NewReader(`{"size":1,"query":{"match_all":{}}}`))
	if err != nil {
		t.Fatalf("search: %v", err)
	}
	var resp struct {
		Hits struct {
			Total struct {
				Value int `json:"value"`
			} `json:"total"`
			Hits []struct {
				Source map[string]interface{} `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatalf("unmarshal search resp: %v", err)
	}
	if resp.Hits.Total.Value == 0 {
		t.Error("expected non-zero total hits")
	}
	if len(resp.Hits.Hits) == 0 {
		t.Error("expected at least one sample hit")
	}
}

func TestBulkCircuitBreakerRejectsItems(t *testing.T) {
	c := DefaultCluster()
	c.BulkRejectionRate = 1.0 // reject every item with a circuit_breaking_exception
	srv := httptest.NewServer(NewRouter(c))
	defer srv.Close()

	client, _ := discover.NewClient(discover.ClientConfig{Host: srv.URL, MaxRetries: 0})

	body := strings.Join([]string{
		`{"index":{"_index":"logs-000001"}}`,
		`{"message":"a"}`,
		"",
	}, "\n")

	raw, err := client.Post(context.Background(), "/_bulk", strings.NewReader(body))
	if err != nil {
		t.Fatalf("bulk should return HTTP 200 even when items are rejected: %v", err)
	}

	var resp struct {
		Errors bool `json:"errors"`
		Items  []struct {
			Index struct {
				Status int `json:"status"`
				Error  struct {
					Type string `json:"type"`
				} `json:"error"`
			} `json:"index"`
		} `json:"items"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !resp.Errors {
		t.Error("expected errors=true when items rejected")
	}
	if len(resp.Items) != 1 {
		t.Fatalf("expected 1 item, got %d", len(resp.Items))
	}
	if resp.Items[0].Index.Status != 429 {
		t.Errorf("status: got %d want 429", resp.Items[0].Index.Status)
	}
	if resp.Items[0].Index.Error.Type != "circuit_breaking_exception" {
		t.Errorf("error type: got %q want circuit_breaking_exception", resp.Items[0].Index.Error.Type)
	}
}

func TestBulkPartialRejectionEveryNth(t *testing.T) {
	c := DefaultCluster()
	c.BulkRejectionRate = 0.5 // round(1/0.5)=2 → every 2nd item rejected
	srv := httptest.NewServer(NewRouter(c))
	defer srv.Close()
	client, _ := discover.NewClient(discover.ClientConfig{Host: srv.URL, MaxRetries: 0})

	// 4 docs (8 NDJSON lines: action+doc each).
	body := strings.Join([]string{
		`{"index":{"_index":"logs-000001"}}`, `{"n":1}`,
		`{"index":{"_index":"logs-000001"}}`, `{"n":2}`,
		`{"index":{"_index":"logs-000001"}}`, `{"n":3}`,
		`{"index":{"_index":"logs-000001"}}`, `{"n":4}`,
		"",
	}, "\n")
	raw, err := client.Post(context.Background(), "/_bulk", strings.NewReader(body))
	if err != nil {
		t.Fatalf("bulk: %v", err)
	}
	var resp struct {
		Errors bool `json:"errors"`
		Items  []struct {
			Index struct {
				Status int `json:"status"`
			} `json:"index"`
		} `json:"items"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(resp.Items) != 4 {
		t.Fatalf("expected 4 items, got %d", len(resp.Items))
	}
	want := []int{201, 429, 201, 429}
	for i, it := range resp.Items {
		if it.Index.Status != want[i] {
			t.Errorf("item %d status: got %d want %d", i, it.Index.Status, want[i])
		}
	}
	if !resp.Errors {
		t.Error("expected errors=true (some items rejected)")
	}
}

func TestBulkNoRejectionByDefault(t *testing.T) {
	c := DefaultCluster() // BulkRejectionRate defaults to 0
	srv := httptest.NewServer(NewRouter(c))
	defer srv.Close()
	client, _ := discover.NewClient(discover.ClientConfig{Host: srv.URL, MaxRetries: 0})

	body := strings.Join([]string{
		`{"index":{"_index":"logs-000001"}}`, `{"message":"a"}`, "",
	}, "\n")
	raw, err := client.Post(context.Background(), "/_bulk", strings.NewReader(body))
	if err != nil {
		t.Fatalf("bulk: %v", err)
	}
	var resp struct {
		Errors bool `json:"errors"`
		Items  []struct {
			Index struct {
				Status int `json:"status"`
			} `json:"index"`
		} `json:"items"`
	}
	json.Unmarshal(raw, &resp)
	if resp.Errors {
		t.Error("expected errors=false with default (no) rejection")
	}
	if resp.Items[0].Index.Status != 201 {
		t.Errorf("status: got %d want 201", resp.Items[0].Index.Status)
	}
}

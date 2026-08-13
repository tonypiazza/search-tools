package discover

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestFlattenProperties(t *testing.T) {
	props := map[string]interface{}{
		"name": map[string]interface{}{
			"type": "text",
			"fields": map[string]interface{}{
				"keyword": map[string]interface{}{
					"type": "keyword",
				},
			},
		},
		"address": map[string]interface{}{
			"properties": map[string]interface{}{
				"street": map[string]interface{}{
					"type": "text",
				},
				"city": map[string]interface{}{
					"type":     "keyword",
					"analyzer": "standard",
				},
			},
		},
		"age": map[string]interface{}{
			"type": "integer",
		},
	}

	fields := flattenProperties("", props)

	// Should produce: name, address (object), address.street, address.city, age = 5 fields
	if len(fields) != 5 {
		t.Fatalf("expected 5 fields, got %d", len(fields))
	}

	fieldMap := make(map[string]string)
	for _, f := range fields {
		fieldMap[f.Path] = f.Type
	}

	if fieldMap["name"] != "text" {
		t.Errorf("expected name=text, got %q", fieldMap["name"])
	}
	if fieldMap["address"] != "object" {
		t.Errorf("expected address=object, got %q", fieldMap["address"])
	}
	if fieldMap["address.street"] != "text" {
		t.Errorf("expected address.street=text, got %q", fieldMap["address.street"])
	}
	if fieldMap["address.city"] != "keyword" {
		t.Errorf("expected address.city=keyword, got %q", fieldMap["address.city"])
	}
	if fieldMap["age"] != "integer" {
		t.Errorf("expected age=integer, got %q", fieldMap["age"])
	}

	// Check multi-fields
	for _, f := range fields {
		if f.Path == "name" {
			if f.Fields == nil || f.Fields["keyword"] != "keyword" {
				t.Errorf("expected name to have keyword multi-field, got %v", f.Fields)
			}
		}
	}

	// Check address properties count
	for _, f := range fields {
		if f.Path == "address" {
			if f.PropertiesCount != 2 {
				t.Errorf("expected address.PropertiesCount=2, got %d", f.PropertiesCount)
			}
		}
	}
}

func TestFlattenProperties_DeepNesting(t *testing.T) {
	props := map[string]interface{}{
		"level1": map[string]interface{}{
			"properties": map[string]interface{}{
				"level2": map[string]interface{}{
					"properties": map[string]interface{}{
						"level3": map[string]interface{}{
							"type": "keyword",
						},
					},
				},
			},
		},
	}

	fields := flattenProperties("", props)
	// level1 (object), level1.level2 (object), level1.level2.level3 (keyword) = 3
	if len(fields) != 3 {
		t.Fatalf("expected 3 fields, got %d", len(fields))
	}

	fieldMap := make(map[string]string)
	for _, f := range fields {
		fieldMap[f.Path] = f.Type
	}
	if fieldMap["level1.level2.level3"] != "keyword" {
		t.Errorf("expected level1.level2.level3=keyword, got %q", fieldMap["level1.level2.level3"])
	}
}

func TestParseInt64(t *testing.T) {
	tests := []struct {
		input string
		want  int64
	}{
		{"12345", 12345},
		{"0", 0},
		{"", 0},
		{"abc", 0},
		{"9999999999", 9999999999},
	}
	for _, tc := range tests {
		got := parseInt64(tc.input)
		if got != tc.want {
			t.Errorf("parseInt64(%q) = %d, want %d", tc.input, got, tc.want)
		}
	}
}

func TestParseInt(t *testing.T) {
	tests := []struct {
		input string
		want  int
	}{
		{"5", 5},
		{"0", 0},
		{"", 0},
	}
	for _, tc := range tests {
		got := parseInt(tc.input)
		if got != tc.want {
			t.Errorf("parseInt(%q) = %d, want %d", tc.input, got, tc.want)
		}
	}
}

func TestCollectIndices_SkipsSystemIndices(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/_cat/indices":
			json.NewEncoder(w).Encode([]CatIndex{
				{Index: ".kibana", Health: "green", Status: "open", DocsCount: "10", StoreSize: "1000", PriShards: "1", Replicas: "0"},
				{Index: "my-index", Health: "green", Status: "open", DocsCount: "100", StoreSize: "5000", PriShards: "2", Replicas: "1"},
			})
		case "/my-index/_settings":
			w.Write([]byte(`{"my-index":{"settings":{"index":{"number_of_shards":"2","number_of_replicas":"1"}}}}`))
		case "/my-index/_mapping":
			w.Write([]byte(`{"my-index":{"mappings":{"properties":{"title":{"type":"text"}}}}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c, _ := NewClient(ClientConfig{Host: srv.URL, MaxRetries: 0})
	indices, err := CollectIndices(context.Background(), c)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if indices.TotalCount != 1 {
		t.Errorf("expected 1 index (system skipped), got %d", indices.TotalCount)
	}
	if len(indices.Items) != 1 {
		t.Fatalf("expected 1 item, got %d", len(indices.Items))
	}
	if indices.Items[0].Name != "my-index" {
		t.Errorf("expected my-index, got %s", indices.Items[0].Name)
	}
	if indices.Items[0].Docs != 100 {
		t.Errorf("expected 100 docs, got %d", indices.Items[0].Docs)
	}
}

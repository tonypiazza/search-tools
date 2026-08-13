package ingest

import (
	"encoding/json"
	"fmt"
	"testing"
)

func TestTransformPushEvent(t *testing.T) {
	cfg, err := LoadConfig("../../configs/github-archive.json")
	if err != nil {
		t.Fatal(err)
	}

	doc := map[string]interface{}{
		"id":         "123",
		"type":       "PushEvent",
		"created_at": "2024-01-01T14:30:00Z",
		"public":     true,
		"actor": map[string]interface{}{
			"login": "dependabot[bot]",
			"id":    float64(49699333),
		},
		"repo": map[string]interface{}{
			"name": "google/grpc",
			"id":   float64(12345),
		},
		"org": map[string]interface{}{
			"login": "google",
		},
		"payload": map[string]interface{}{
			"ref":           "refs/heads/main",
			"size":          float64(3),
			"distinct_size": float64(2),
		},
	}

	result := cfg.TransformDoc(doc, "PushEvent")
	out, _ := json.MarshalIndent(result, "", "  ")
	fmt.Println(string(out))

	if result["repo_owner"] != "google" {
		t.Errorf("expected repo_owner=google, got %v", result["repo_owner"])
	}
	if result["repo_name"] != "grpc" {
		t.Errorf("expected repo_name=grpc, got %v", result["repo_name"])
	}
	if result["is_bot"] != true {
		t.Errorf("expected is_bot=true, got %v", result["is_bot"])
	}
	if result["ref"] != "main" {
		t.Errorf("expected ref=main, got %v", result["ref"])
	}
	if result["hour_of_day"] != 14 {
		t.Errorf("expected hour_of_day=14, got %v", result["hour_of_day"])
	}
	if result["day_of_week"] != "Monday" {
		t.Errorf("expected day_of_week=Monday, got %v", result["day_of_week"])
	}
}

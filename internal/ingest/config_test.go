package ingest

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aiven/cluster-assess/internal/discover"
)

func testConfig() *IngestConfig {
	return &IngestConfig{
		IndexPattern: "{type}-{created_at|daily}",
		IncludeTypes: []string{"PushEvent", "PullRequestEvent", "IssuesEvent"},
		RouteField:   "type",
		TimeField:    "created_at",
		Template:     &IndexTemplateConfig{Shards: 3, Replicas: 1},
		Mappings: map[string]TypeMapping{
			"PushEvent": {
				Include: []string{"id", "created_at"},
				Flatten: map[string]string{
					"actor.login": "user_login",
					"repo.name":   "repo_name",
					"payload.ref": "ref",
				},
			},
			"PullRequestEvent": {
				Include: []string{"id", "created_at"},
				Flatten: map[string]string{
					"actor.login":                "user_login",
					"payload.pull_request.title": "pr_title",
					"payload.action":             "action",
				},
			},
		},
	}
}

func TestResolveIndex_DailyPattern(t *testing.T) {
	cfg := testConfig()
	doc := map[string]interface{}{
		"type":       "PushEvent",
		"created_at": "2024-01-05T14:30:00Z",
	}

	idx := cfg.ResolveIndex(doc)
	if idx != "pushevent-2024.01.05" {
		t.Errorf("expected pushevent-2024.01.05, got %s", idx)
	}
}

func TestResolveIndex_HourlyPattern(t *testing.T) {
	cfg := testConfig()
	cfg.IndexPattern = "{type}-{created_at|hourly}"
	doc := map[string]interface{}{
		"type":       "IssuesEvent",
		"created_at": "2024-01-05T14:30:00Z",
	}

	idx := cfg.ResolveIndex(doc)
	if idx != "issuesevent-2024.01.05-14" {
		t.Errorf("expected issuesevent-2024.01.05-14, got %s", idx)
	}
}

func TestResolveIndex_MonthlyPattern(t *testing.T) {
	cfg := testConfig()
	cfg.IndexPattern = "{type}-{created_at|monthly}"
	doc := map[string]interface{}{
		"type":       "PushEvent",
		"created_at": "2024-03-15T08:00:00Z",
	}

	idx := cfg.ResolveIndex(doc)
	if idx != "pushevent-2024.03" {
		t.Errorf("expected pushevent-2024.03, got %s", idx)
	}
}

func TestResolveIndex_FieldOnly(t *testing.T) {
	cfg := testConfig()
	cfg.IndexPattern = "events-{type}"
	doc := map[string]interface{}{
		"type": "PushEvent",
	}

	idx := cfg.ResolveIndex(doc)
	if idx != "events-pushevent" {
		t.Errorf("expected events-pushevent, got %s", idx)
	}
}

func TestResolveIndex_MissingField(t *testing.T) {
	cfg := testConfig()
	doc := map[string]interface{}{
		"created_at": "2024-01-05T14:30:00Z",
		// "type" is missing
	}

	idx := cfg.ResolveIndex(doc)
	if idx != "unknown-2024.01.05" {
		t.Errorf("expected unknown-2024.01.05, got %s", idx)
	}
}

func TestResolveIndex_InvalidTimestamp(t *testing.T) {
	cfg := testConfig()
	doc := map[string]interface{}{
		"type":       "PushEvent",
		"created_at": "not-a-date",
	}

	idx := cfg.ResolveIndex(doc)
	if idx != "pushevent-unknown" {
		t.Errorf("expected pushevent-unknown, got %s", idx)
	}
}

func TestResolveIndex_Lowercase(t *testing.T) {
	cfg := testConfig()
	doc := map[string]interface{}{
		"type":       "PullRequestEvent",
		"created_at": "2024-01-05T14:30:00Z",
	}

	idx := cfg.ResolveIndex(doc)
	// Should be lowercase
	if idx != "pullrequestevent-2024.01.05" {
		t.Errorf("expected lowercase index name, got %s", idx)
	}
}

func TestTransformDoc_Flatten(t *testing.T) {
	cfg := testConfig()
	doc := map[string]interface{}{
		"id":         "12345",
		"type":       "PushEvent",
		"created_at": "2024-01-05T14:30:00Z",
		"actor":      map[string]interface{}{"login": "octocat"},
		"repo":       map[string]interface{}{"name": "octocat/hello-world"},
		"payload":    map[string]interface{}{"ref": "refs/heads/main", "size": 3},
	}

	result := cfg.TransformDoc(doc, "PushEvent")

	if result["user_login"] != "octocat" {
		t.Errorf("expected user_login=octocat, got %v", result["user_login"])
	}
	if result["repo_name"] != "octocat/hello-world" {
		t.Errorf("expected repo_name=octocat/hello-world, got %v", result["repo_name"])
	}
	if result["ref"] != "refs/heads/main" {
		t.Errorf("expected ref=refs/heads/main, got %v", result["ref"])
	}
}

func TestTransformDoc_IncludesTopLevelFields(t *testing.T) {
	cfg := testConfig()
	doc := map[string]interface{}{
		"id":         "12345",
		"created_at": "2024-01-05T14:30:00Z",
		"actor":      map[string]interface{}{"login": "octocat"},
	}

	result := cfg.TransformDoc(doc, "PushEvent")

	if result["id"] != "12345" {
		t.Errorf("expected id=12345, got %v", result["id"])
	}
	if result["created_at"] != "2024-01-05T14:30:00Z" {
		t.Errorf("expected created_at preserved, got %v", result["created_at"])
	}
}

func TestTransformDoc_DeepNested(t *testing.T) {
	cfg := testConfig()
	doc := map[string]interface{}{
		"id":         "99",
		"created_at": "2024-01-05T14:30:00Z",
		"actor":      map[string]interface{}{"login": "user1"},
		"payload": map[string]interface{}{
			"action": "opened",
			"pull_request": map[string]interface{}{
				"title": "Fix bug",
			},
		},
	}

	result := cfg.TransformDoc(doc, "PullRequestEvent")

	if result["pr_title"] != "Fix bug" {
		t.Errorf("expected pr_title=Fix bug, got %v", result["pr_title"])
	}
	if result["action"] != "opened" {
		t.Errorf("expected action=opened, got %v", result["action"])
	}
}

func TestTransformDoc_MissingNestedField(t *testing.T) {
	cfg := testConfig()
	doc := map[string]interface{}{
		"id":         "99",
		"created_at": "2024-01-05T14:30:00Z",
		// actor is missing entirely
	}

	result := cfg.TransformDoc(doc, "PushEvent")

	// Should not panic, user_login should be absent
	if _, ok := result["user_login"]; ok {
		t.Error("expected user_login to be absent when source is missing")
	}
}

func TestTransformDoc_UnknownType(t *testing.T) {
	cfg := testConfig()
	doc := map[string]interface{}{
		"id":   "1",
		"type": "WatchEvent",
	}

	// No mapping for WatchEvent — should return doc as-is
	result := cfg.TransformDoc(doc, "WatchEvent")
	if result["id"] != "1" {
		t.Errorf("expected passthrough for unknown type, got %v", result)
	}
}

func TestShouldInclude(t *testing.T) {
	cfg := testConfig()

	tests := []struct {
		eventType string
		want      bool
	}{
		{"PushEvent", true},
		{"PullRequestEvent", true},
		{"IssuesEvent", true},
		{"WatchEvent", false},
		{"DeleteEvent", false},
		{"", false},
	}
	for _, tc := range tests {
		got := cfg.ShouldInclude(tc.eventType)
		if got != tc.want {
			t.Errorf("ShouldInclude(%q) = %v, want %v", tc.eventType, got, tc.want)
		}
	}
}

func TestShouldInclude_EmptyList(t *testing.T) {
	cfg := testConfig()
	cfg.IncludeTypes = nil

	// Empty include list means include everything
	if !cfg.ShouldInclude("AnyEvent") {
		t.Error("empty include list should allow all types")
	}
}

func TestLoadConfig(t *testing.T) {
	// Write a temp config file
	content := `{
		"index_pattern": "{type}-{created_at|daily}",
		"include_types": ["PushEvent"],
		"route_field": "type",
		"time_field": "created_at",
		"template": {"shards": 2, "replicas": 0},
		"mappings": {
			"PushEvent": {
				"include": ["id"],
				"flatten": {"actor.login": "user"}
			}
		}
	}`

	tmpDir := t.TempDir()
	path := filepath.Join(tmpDir, "test-config.json")
	os.WriteFile(path, []byte(content), 0644)

	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if cfg.IndexPattern != "{type}-{created_at|daily}" {
		t.Errorf("unexpected index pattern: %s", cfg.IndexPattern)
	}
	if len(cfg.IncludeTypes) != 1 || cfg.IncludeTypes[0] != "PushEvent" {
		t.Errorf("unexpected include types: %v", cfg.IncludeTypes)
	}
	if cfg.Template == nil || cfg.Template.Shards != 2 {
		t.Error("expected template with 2 shards")
	}
	if cfg.Mappings["PushEvent"].Flatten["actor.login"] != "user" {
		t.Error("expected flatten mapping")
	}
}

func TestLoadConfig_InvalidJSON(t *testing.T) {
	tmpDir := t.TempDir()
	path := filepath.Join(tmpDir, "bad.json")
	os.WriteFile(path, []byte(`{invalid`), 0644)

	_, err := LoadConfig(path)
	if err == nil {
		t.Fatal("expected error for invalid JSON")
	}
}

func TestLoadConfig_MissingFile(t *testing.T) {
	_, err := LoadConfig("/nonexistent/path.json")
	if err == nil {
		t.Fatal("expected error for missing file")
	}
}

func TestGetNestedField(t *testing.T) {
	doc := map[string]interface{}{
		"actor": map[string]interface{}{
			"login": "octocat",
		},
		"payload": map[string]interface{}{
			"pull_request": map[string]interface{}{
				"title": "Fix bug",
			},
		},
		"top_level": "value",
	}

	tests := []struct {
		path string
		want interface{}
	}{
		{"actor.login", "octocat"},
		{"payload.pull_request.title", "Fix bug"},
		{"top_level", "value"},
		{"missing", nil},
		{"actor.missing", nil},
		{"deeply.nested.missing.path", nil},
	}
	for _, tc := range tests {
		got := getNestedField(doc, tc.path)
		if got != tc.want {
			t.Errorf("getNestedField(%q) = %v, want %v", tc.path, got, tc.want)
		}
	}
}

func TestGenerateURLs(t *testing.T) {
	urls, err := generateURLs("https://example.com/{date}-{hour}.json.gz", "2024-01-01", "2024-01-02")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// 2 days × 24 hours = 48 URLs
	if len(urls) != 48 {
		t.Fatalf("expected 48 URLs, got %d", len(urls))
	}

	// Check first and last
	if urls[0] != "https://example.com/2024-01-01-0.json.gz" {
		t.Errorf("first URL: %s", urls[0])
	}
	if urls[47] != "https://example.com/2024-01-02-23.json.gz" {
		t.Errorf("last URL: %s", urls[47])
	}
}

func TestGenerateURLs_SingleDay(t *testing.T) {
	urls, err := generateURLs("https://x.com/{date}-{hour}.gz", "2024-03-15", "2024-03-15")
	if err != nil {
		t.Fatal(err)
	}
	if len(urls) != 24 {
		t.Errorf("expected 24 URLs for single day, got %d", len(urls))
	}
}

func TestGenerateURLs_InvalidDates(t *testing.T) {
	_, err := generateURLs("https://x.com/{date}.gz", "not-a-date", "2024-01-01")
	if err == nil {
		t.Fatal("expected error for invalid start date")
	}

	_, err = generateURLs("https://x.com/{date}.gz", "2024-01-01", "bad")
	if err == nil {
		t.Fatal("expected error for invalid end date")
	}
}

func TestGenerateURLs_EndBeforeStart(t *testing.T) {
	_, err := generateURLs("https://x.com/{date}.gz", "2024-01-05", "2024-01-01")
	if err == nil {
		t.Fatal("expected error when end before start")
	}
}

func TestBulkAction_UsesDocIDField(t *testing.T) {
	cfg := testConfig()
	cfg.DocIDField = "id"

	got := cfg.BulkAction("pushevent", map[string]interface{}{"id": "34501230218"})
	if want := `{"index":{"_id":"34501230218","_index":"pushevent"}}`; got != want {
		t.Errorf("BulkAction = %s, want %s", got, want)
	}

	got = cfg.BulkAction("pushevent", map[string]interface{}{"id": float64(34501230218)})
	if want := `{"index":{"_id":"34501230218","_index":"pushevent"}}`; got != want {
		t.Errorf("numeric id: BulkAction = %s, want %s", got, want)
	}
}

func TestBulkAction_WithoutDocIDField(t *testing.T) {
	cfg := testConfig()

	got := cfg.BulkAction("pushevent", map[string]interface{}{"id": "34501230218"})
	if want := `{"index":{"_index":"pushevent"}}`; got != want {
		t.Errorf("BulkAction = %s, want %s", got, want)
	}

	cfg.DocIDField = "id"
	got = cfg.BulkAction("pushevent", map[string]interface{}{"created_at": "2024-01-01T00:00:00Z"})
	if want := `{"index":{"_index":"pushevent"}}`; got != want {
		t.Errorf("missing field: BulkAction = %s, want %s", got, want)
	}
}

func TestLoadConfig_GithubArchiveSetsDocIDField(t *testing.T) {
	cfg, err := LoadConfig(filepath.Join("..", "..", "configs", "github-archive.json"))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.DocIDField != "id" {
		t.Errorf("DocIDField = %q, want %q", cfg.DocIDField, "id")
	}
}

func TestCreateTemplates_MatchesTypeIndexAndAppliesShardOverrides(t *testing.T) {
	bodies := map[string]string{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		bodies[r.URL.Path] = string(b)
		w.Write([]byte(`{"acknowledged":true}`))
	}))
	defer srv.Close()
	client, err := discover.NewClient(discover.ClientConfig{Host: srv.URL, Auth: discover.AuthNone, MaxRetries: 0})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	cfg := testConfig()
	cfg.Template = &IndexTemplateConfig{Shards: 1, Replicas: 0}
	cfg.ShardOverrides = map[string]int{"PushEvent": 5}
	if err := cfg.CreateTemplates(context.Background(), client); err != nil {
		t.Fatalf("CreateTemplates: %v", err)
	}

	var push struct {
		IndexPatterns []string `json:"index_patterns"`
		Template      struct {
			Settings struct {
				Shards   int `json:"number_of_shards"`
				Replicas int `json:"number_of_replicas"`
			} `json:"settings"`
		} `json:"template"`
	}
	if err := json.Unmarshal([]byte(bodies["/_index_template/pushevent-template"]), &push); err != nil {
		t.Fatalf("pushevent template body: %v", err)
	}
	if strings.Join(push.IndexPatterns, ",") != "pushevent,pushevent-*" {
		t.Errorf("index_patterns = %v, want [pushevent pushevent-*]", push.IndexPatterns)
	}
	if push.Template.Settings.Shards != 5 || push.Template.Settings.Replicas != 0 {
		t.Errorf("pushevent shards/replicas = %d/%d, want 5/0", push.Template.Settings.Shards, push.Template.Settings.Replicas)
	}
	if !strings.Contains(bodies["/_index_template/issuesevent-template"], `"number_of_shards": 1`) {
		t.Errorf("issuesevent should keep the template default of 1 shard: %s", bodies["/_index_template/issuesevent-template"])
	}
}

func TestLoadConfig_GithubArchiveSetsShardOverrides(t *testing.T) {
	cfg, err := LoadConfig(filepath.Join("..", "..", "configs", "github-archive.json"))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.ShardOverrides["PushEvent"] != 5 {
		t.Errorf("ShardOverrides[PushEvent] = %d, want 5", cfg.ShardOverrides["PushEvent"])
	}
}

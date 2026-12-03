package discover

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestIsBuiltInILMPolicy(t *testing.T) {
	cases := []struct {
		name    string
		meta    map[string]interface{}
		builtIn bool
	}{
		{"custom-policy", map[string]interface{}{"managed": true}, true},
		{".siem-signals-default", nil, true},
		{"logs@lifecycle", nil, true},
		{"slm-history-ilm-policy", nil, true},
		{"30-days-default", nil, true},
		{"metricbeat", nil, false},
		{"app-logs-retention", nil, false},
		{"app-logs-retention", map[string]interface{}{"managed": false}, false},
	}
	for _, c := range cases {
		if got := isBuiltInILMPolicy(c.name, c.meta); got != c.builtIn {
			t.Errorf("isBuiltInILMPolicy(%q, %v) = %v, want %v", c.name, c.meta, got, c.builtIn)
		}
	}
}

func TestCollectILMPolicies_MarksBuiltIn(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{
			"logs": {"policy": {"_meta": {"managed": true}, "phases": {"hot": {"min_age": "0ms", "actions": {"rollover": {}}}}}},
			"app-retention": {"policy": {"phases": {"delete": {"min_age": "30d", "actions": {"delete": {}}}}}}
		}`))
	}))
	defer srv.Close()

	c, _ := NewClient(ClientConfig{Host: srv.URL, MaxRetries: 0})
	policies, err := CollectILMPolicies(context.Background(), c)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	builtIn := map[string]bool{}
	for _, p := range policies {
		builtIn[p.Name] = p.BuiltIn
	}
	if !builtIn["logs"] || builtIn["app-retention"] {
		t.Errorf("expected only logs to be built-in, got %v", builtIn)
	}
}

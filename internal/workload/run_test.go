package workload

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aiven/cluster-assess/internal/discover"
)

func TestRunWriter_FinishesInFlightBatchWhenRunEnds(t *testing.T) {
	sent := make(chan struct{}, 1)
	var acknowledged atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case sent <- struct{}{}:
		default:
		}
		time.Sleep(300 * time.Millisecond)
		items := make([]string, 50)
		for i := range items {
			items[i] = `{"index":{"status":201}}`
		}
		acknowledged.Add(50)
		fmt.Fprintf(w, `{"errors":false,"items":[%s]}`, strings.Join(items, ","))
	}))
	defer srv.Close()

	client, err := discover.NewClient(discover.ClientConfig{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	plan := &Plan{WriteIndex: "pushevent", SampleDocs: []map[string]interface{}{{"id": "1"}}}
	var nextID atomic.Int64
	w := newWorkers(client, Config{Plan: plan, IDPrefix: "sim-test"}, &nextID)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		w.runWriter(ctx, 5000, 0)
		close(done)
	}()
	<-sent
	cancel()
	<-done

	if w.writeErrors.Load() != 0 {
		t.Errorf("write errors = %d, want 0", w.writeErrors.Load())
	}
	if w.docsIndexed.Load() != acknowledged.Load() || w.docsIndexed.Load() == 0 {
		t.Errorf("docs counted = %d, server acknowledged %d", w.docsIndexed.Load(), acknowledged.Load())
	}
}

func TestBuildBulkBody_AssignsSequentialIDs(t *testing.T) {
	plan := &Plan{
		WriteIndex: "pushevent",
		SampleDocs: []map[string]interface{}{{"id": "34501230218", "actor_login": "octocat"}},
	}
	var nextID atomic.Int64

	body := buildBulkBody(plan, 3, "sim-test", &nextID)
	lines := strings.Split(strings.TrimSuffix(body, "\n"), "\n")
	if len(lines) != 6 {
		t.Fatalf("got %d lines, want 6", len(lines))
	}
	for i := 0; i < 3; i++ {
		var action map[string]map[string]string
		if err := json.Unmarshal([]byte(lines[2*i]), &action); err != nil {
			t.Fatalf("action %d: %v", i, err)
		}
		var doc map[string]interface{}
		if err := json.Unmarshal([]byte(lines[2*i+1]), &doc); err != nil {
			t.Fatalf("doc %d: %v", i, err)
		}
		want := docID("sim-test", int64(i+1))
		if action["index"]["_id"] != want || doc["id"] != want {
			t.Errorf("write %d: _id=%v id=%v, want both %s", i, action["index"]["_id"], doc["id"], want)
		}
		if action["index"]["_index"] != "pushevent" {
			t.Errorf("write %d: _index=%v, want pushevent", i, action["index"]["_index"])
		}
	}
	if plan.SampleDocs[0]["id"] != "34501230218" {
		t.Errorf("sample doc was modified: id=%v", plan.SampleDocs[0]["id"])
	}
}

func TestBuildBulkBody_AutoIDsOmitsID(t *testing.T) {
	plan := &Plan{
		WriteIndex: "pushevent",
		SampleDocs: []map[string]interface{}{{"id": "34501230218", "actor_login": "octocat"}},
	}
	var nextID atomic.Int64

	body := buildBulkBody(plan, 2, "", &nextID)
	lines := strings.Split(strings.TrimSuffix(body, "\n"), "\n")
	if len(lines) != 4 {
		t.Fatalf("got %d lines, want 4", len(lines))
	}
	for i := 0; i < 2; i++ {
		var action map[string]map[string]string
		if err := json.Unmarshal([]byte(lines[2*i]), &action); err != nil {
			t.Fatalf("action %d: %v", i, err)
		}
		var doc map[string]interface{}
		if err := json.Unmarshal([]byte(lines[2*i+1]), &doc); err != nil {
			t.Fatalf("doc %d: %v", i, err)
		}
		if _, ok := action["index"]["_id"]; ok {
			t.Errorf("write %d: action has _id %v, want none", i, action["index"]["_id"])
		}
		if _, ok := doc["id"]; ok {
			t.Errorf("write %d: doc has id %v, want none", i, doc["id"])
		}
	}
	if nextID.Load() != 0 {
		t.Errorf("nextID = %d, want 0", nextID.Load())
	}
	if got := lastID("", nextID.Load()); got != "" {
		t.Errorf("lastID = %q, want empty", got)
	}
}

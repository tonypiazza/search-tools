package workload

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aiven/cluster-assess/internal/discover"
	"github.com/aiven/cluster-assess/internal/fakees"
)

func runAgainstFake(t *testing.T, cfg Config, d time.Duration) (*fakees.Server, []GroundTruthEntry, *Stats) {
	t.Helper()
	return runAgainst(t, fakees.New(), cfg, d)
}

func runAgainst(t *testing.T, es *fakees.Server, cfg Config, d time.Duration) (*fakees.Server, []GroundTruthEntry, *Stats) {
	t.Helper()
	srv := httptest.NewServer(es)
	t.Cleanup(srv.Close)
	client, err := discover.NewClient(discover.ClientConfig{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "gt.jsonl")
	gt, err := CreateGroundTruth(path, "idx", cfg.DataStream, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	cfg.Plan = &Plan{WriteIndex: "idx", SampleDocs: []map[string]interface{}{{"id": "1", "actor": "octocat", "n": 3}}}
	cfg.GroundTruth = gt
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	stats, err := Run(ctx, client, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := gt.Close(); err != nil {
		t.Fatal(err)
	}
	return es, readGroundTruth(t, path), stats
}

func readGroundTruth(t *testing.T, path string) []GroundTruthEntry {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []GroundTruthEntry
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 1<<20), 1<<26)
	for sc.Scan() {
		var e GroundTruthEntry
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			t.Fatalf("bad ground-truth line %s: %v", sc.Text(), err)
		}
		out = append(out, e)
	}
	return out
}

func TestRun_DefaultSendsOnlyPlainBulk(t *testing.T) {
	es, entries, _ := runAgainstFake(t, Config{WriteRate: 2000, Workers: 1, IDPrefix: "sim-t"}, 300*time.Millisecond)
	for _, r := range es.Requests {
		if r != "POST /_bulk" {
			t.Fatalf("unexpected request %q", r)
		}
	}
	for _, e := range entries[1:] {
		if e.Kind != KindBulk || *e.ExpectedOutcome != OutcomeNothingToRewrite || e.PredictedItems[ItemHadID] != len(e.Lines) {
			t.Fatalf("entry = %+v, want a bulk of HAD_ID lines", e)
		}
	}
}

func TestRun_SourceIDScenarios(t *testing.T) {
	cfg := Config{
		WriteRate: 4000, Workers: 2, IDPrefix: "", MixedIDPrefix: "sim-t",
		SingleWriteRatio: 0.2, BeatsBulkRatio: 0.3, MixedBulkRatio: 0.3,
		UpdateRatio: 0.2, DeleteRatio: 0.2, FollowupDelay: 200 * time.Millisecond,
	}
	_, entries, stats := runAgainstFake(t, cfg, 1500*time.Millisecond)

	if entries[0].Kind != KindHeader || entries[0].Index != "idx" {
		t.Fatalf("first line = %+v, want header for idx", entries[0])
	}
	writtenAt := map[string]time.Time{} // source-generated _id -> time of the write that returned it
	filteredLines := 0
	kinds := map[string]int{}
	mixedOps := map[string]bool{}
	for _, e := range entries[1:] {
		kinds[e.Kind]++
		ts, _ := time.Parse(time.RFC3339Nano, e.TS)
		switch e.Kind {
		case KindSingle:
			if e.Method != "POST" || e.Path != "/idx/_doc" || !e.Selected || *e.ExpectedOutcome != OutcomeRewritten || e.ReturnedID == "" {
				t.Errorf("single = %+v", e)
			}
			writtenAt[e.ReturnedID] = ts
		case KindBulk:
			if !e.Selected {
				t.Errorf("bulk not selected: %s", e.Path)
			}
			if e.Path == BeatsBulkPath {
				if *e.ExpectedOutcome != OutcomeNothingToRewrite || e.PredictedItems[ItemNoIDInItem] != len(e.Lines) {
					t.Errorf("beats bulk outcome %s items %v", *e.ExpectedOutcome, e.PredictedItems)
				}
				for _, l := range e.Lines {
					if l.Op != "create" || l.HadID || l.DocSeq == 0 {
						t.Errorf("beats line = %+v", l)
					}
					filteredLines++
				}
				continue
			}
			for _, l := range e.Lines {
				if l.Op == "update" || l.Op == "delete" {
					checkFollowup(t, writtenAt, l.ID, ts, cfg.FollowupDelay)
				}
				if !l.HadID && l.ReturnedID != nil {
					writtenAt[*l.ReturnedID] = ts
				}
				mixedOps[l.Op+map[bool]string{true: "+id", false: ""}[l.HadID]] = true
			}
		case KindUpdate, KindDelete:
			if e.Selected || e.ExpectedOutcome != nil || e.Status != 200 {
				t.Errorf("follow-up = %+v", e)
			}
			wantPath := "/idx/_update/" + e.TargetID
			if e.Kind == KindDelete {
				wantPath = "/idx/_doc/" + e.TargetID
			}
			if e.Path != wantPath {
				t.Errorf("follow-up path = %s, want %s", e.Path, wantPath)
			}
			checkFollowup(t, writtenAt, e.TargetID, ts, cfg.FollowupDelay)
		}
	}
	t.Logf("requests by kind: %v; bulk line ops: %v; Beats lines: %d", kinds, mixedOps, filteredLines)
	for _, k := range []string{KindSingle, KindBulk, KindUpdate, KindDelete} {
		if kinds[k] == 0 {
			t.Errorf("no %s requests in %v", k, kinds)
		}
	}
	for _, op := range []string{"index", "index+id", "create", "create+id", "update+id", "delete+id"} {
		if !mixedOps[op] {
			t.Errorf("no %s line in any non-Beats bulk; saw %v", op, mixedOps)
		}
	}
	if filteredLines == 0 {
		t.Error("no Beats-style bulk lines")
	}
	if stats.SingleWrites != int64(kinds[KindSingle]) || stats.FollowupErrors != 0 {
		t.Errorf("stats = %+v", stats)
	}
}

// checkFollowup fails unless id was returned by an earlier write at least delay before ts.
func checkFollowup(t *testing.T, writtenAt map[string]time.Time, id string, ts time.Time, delay time.Duration) {
	t.Helper()
	w, ok := writtenAt[id]
	if !ok {
		t.Errorf("follow-up for %s, which no earlier write returned", id)
		return
	}
	if ts.Sub(w) < delay {
		t.Errorf("follow-up for %s sent %s after its write, want at least %s", id, ts.Sub(w), delay)
	}
}

func TestMixedActions_UsesDueFollowups(t *testing.T) {
	var nextID atomic.Int64
	w := newWorkers(nil, Config{Plan: &Plan{WriteIndex: "idx", SampleDocs: []map[string]interface{}{{"a": 1}}},
		MixedIDPrefix: "sim-t", UpdateRatio: 1, FollowupDelay: time.Millisecond}, &nextID)
	w.followups.offer("g1", "", time.Now().Add(-time.Second))
	w.followups.offer("g2", "", time.Now().Add(time.Hour)) // not due
	actions := w.mixedActions(10, false)
	if len(actions) != 10 {
		t.Fatalf("got %d actions, want 10", len(actions))
	}
	updates := 0
	for _, a := range actions {
		if a.Op == "update" {
			updates++
			if a.ID != "g1" || a.Doc["doc"] == nil {
				t.Errorf("update action = %+v", a)
			}
		}
		if (a.Op == "index" || a.Op == "create") && a.ID != "" && !strings.HasPrefix(a.ID, "sim-t-") {
			t.Errorf("explicit _id %q lacks the mixed prefix", a.ID)
		}
	}
	if updates != 1 || w.followups.pending() != 1 {
		t.Errorf("updates = %d pending = %d, want 1 and 1", updates, w.followups.pending())
	}
}

func TestEncodeBulk_DeleteHasNoDocLine(t *testing.T) {
	body := encodeBulk("idx", []bulkAction{
		{Op: "delete", ID: "a"},
		{Op: "update", ID: "b", Doc: map[string]interface{}{"doc": map[string]interface{}{"x": 1}}},
		{Op: "create", Doc: map[string]interface{}{"y": 2}},
	})
	want := `{"delete":{"_id":"a","_index":"idx"}}
{"update":{"_id":"b","_index":"idx"}}
{"doc":{"x":1}}
{"create":{"_index":"idx"}}
{"y":2}
`
	if string(body) != want {
		t.Errorf("body =\n%s\nwant\n%s", body, want)
	}
}

func TestMarkDoc_OnlyWithGroundTruth(t *testing.T) {
	var nextID atomic.Int64
	doc := map[string]interface{}{}
	newWorkers(nil, Config{}, &nextID).markDoc(doc)
	if _, ok := doc["sim_doc_seq"]; ok {
		t.Error("doc marked without a ground-truth log")
	}
	w := newWorkers(nil, Config{GroundTruth: &GroundTruth{}}, &nextID)
	a, b := map[string]interface{}{}, map[string]interface{}{}
	w.markDoc(a)
	w.markDoc(b)
	if a["sim_doc_seq"] == nil || a["sim_doc_seq"] == b["sim_doc_seq"] {
		t.Errorf("markers = %v, %v; want distinct", a["sim_doc_seq"], b["sim_doc_seq"])
	}
}

func TestRun_Priority3Scenarios(t *testing.T) {
	es := fakees.New()
	es.AddDataStream("ds")
	cfg := Config{
		WriteRate: 4000, Workers: 2, MixedIDPrefix: "sim-t",
		SingleWriteRatio: 0.2, BeatsBulkRatio: 0.3, MixedBulkRatio: 0.3,
		UpdateRatio: 0.3, DeleteRatio: 0.3, FollowupDelay: 100 * time.Millisecond,
		FailureRatio: 0.05, FailureField: "n",
		SingleWriteQueryRatio: 0.5, Pipeline: "sim-pipe",
		GzipBulkRatio: 0.5, NewConnectionRatio: 0.2,
		DataStream: "ds", DataStreamRatio: 0.3,
	}
	_, entries, stats := runAgainst(t, es, cfg, 1500*time.Millisecond)

	if entries[0].DataStream != "ds" {
		t.Errorf("header = %+v, want data_stream ds", entries[0])
	}
	routingOf := map[string]string{} // returned _id -> routing of the single write
	seen := map[string]int{}
	for _, e := range entries[1:] {
		path, query, _ := strings.Cut(e.Path, "?")
		if e.Connection == "close" {
			seen["close"]++
		}
		switch e.Kind {
		case KindSingle:
			if e.Index == "ds" {
				seen["ds single"]++
				if strings.Contains(query, "op_type=index") {
					t.Errorf("data stream single write with op_type=index: %s", e.Path)
				}
			}
			if path != "/"+e.Index+"/_doc" || !e.Selected {
				t.Errorf("single path %s for index %s", e.Path, e.Index)
			}
			for _, p := range []string{"refresh=", "routing=", "op_type=", "pipeline=sim-pipe"} {
				if strings.Contains(query, p) {
					seen[p]++
				}
			}
			if e.TypeConflict {
				seen["conflict single"]++
				if e.Status != 400 || *e.ExpectedOutcome != OutcomeSourceStatusNotOK {
					t.Errorf("conflicting single = %+v", e)
				}
			}
			if e.ReturnedID != "" && e.Index == "idx" {
				for _, kv := range strings.Split(query, "&") {
					if r, ok := strings.CutPrefix(kv, "routing="); ok {
						routingOf[e.ReturnedID] = r
					}
				}
			}
		case KindBulk:
			if e.ContentEncoding == "gzip" {
				seen["gzip"]++
			}
			for _, l := range e.Lines {
				if l.Index != e.Index {
					t.Errorf("line index %s in a bulk for %s", l.Index, e.Index)
				}
				if e.Index == "ds" {
					seen["ds line"]++
					if l.Op != "create" {
						t.Errorf("data stream bulk line %s, want create", l.Op)
					}
				}
				if l.TypeConflict {
					seen["conflict line"]++
					want := ItemSourceItemFailed
					if l.HadID {
						want = ItemHadID
					}
					if l.ItemStatus != 400 || l.Predicted != want {
						t.Errorf("conflicting line = %+v, want status 400 and %s", l, want)
					}
				}
			}
		case KindUpdate, KindDelete:
			if e.Index != "idx" {
				t.Errorf("follow-up on %s, want only idx", e.Index)
			}
			if r, ok := routingOf[e.TargetID]; ok {
				seen["routed follow-up"]++
				if !strings.Contains(query, "routing="+r) {
					t.Errorf("follow-up %s lacks routing %s", e.Path, r)
				}
			}
			if e.Status != 200 {
				t.Errorf("follow-up = %+v", e)
			}
		}
	}
	t.Logf("seen: %v", seen)
	for _, k := range []string{"close", "ds single", "ds line", "refresh=", "routing=", "op_type=", "pipeline=sim-pipe",
		"conflict single", "conflict line", "gzip", "routed follow-up"} {
		if seen[k] == 0 {
			t.Errorf("no %q in the run", k)
		}
	}
	if stats.ConflictsSent == 0 || stats.ConflictsRejected != stats.ConflictsSent || stats.WriteErrors != 0 || stats.FollowupErrors != 0 {
		t.Errorf("stats = %+v, want every conflict rejected and no errors", stats)
	}
	gzipped := 0
	for _, h := range es.Headers {
		if h.Get("Content-Encoding") == "gzip" {
			gzipped++
		}
	}
	if gzipped != seen["gzip"] {
		t.Errorf("server saw %d gzip bodies, ground truth logged %d", gzipped, seen["gzip"])
	}
}

func TestConflictField(t *testing.T) {
	plan := &Plan{WriteGroup: &IndexGroup{Fields: []Field{
		{Path: "actor", Type: "keyword"}, {Path: "repo.stars", Type: "long"}, {Path: "sim_doc_seq", Type: "long"},
		{Path: "n", Type: "long"}, {Path: "created_at", Type: "date"},
	}}}
	if got := ConflictField(plan); got != "created_at" {
		t.Errorf("ConflictField = %q, want created_at (first top-level number/date/boolean, sorted)", got)
	}
	if got := ConflictField(&Plan{WriteGroup: &IndexGroup{Fields: []Field{{Path: "actor", Type: "keyword"}}}}); got != "" {
		t.Errorf("ConflictField = %q, want none", got)
	}
}

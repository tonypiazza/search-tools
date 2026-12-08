package verify

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aiven/cluster-assess/internal/discover"
	"github.com/aiven/cluster-assess/internal/fakees"
	"github.com/aiven/cluster-assess/internal/workload"
)

// simulate runs the Priority 1 and 2 scenarios against a fake source and returns it with the expectations.
func simulate(t *testing.T) (*fakees.Server, *Expectations) {
	t.Helper()
	es, path := simulateWith(t, fakees.New(), workload.Config{})
	return es, load(t, path, "")
}

// simulateWith runs every Priority 1 and 2 scenario plus the extra settings in cfg, and returns the
// source and the ground-truth path.
func simulateWith(t *testing.T, es *fakees.Server, extra workload.Config) (*fakees.Server, string) {
	t.Helper()
	es.Put("seed-1", `{"actor":"seed"}`) // pre-existing doc, not written by the run
	srv := httptest.NewServer(es)
	defer srv.Close()
	client, _ := discover.NewClient(discover.ClientConfig{Host: srv.URL})

	path := filepath.Join(t.TempDir(), "gt.jsonl")
	gt, err := workload.CreateGroundTruth(path, "idx", extra.DataStream, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	cfg := extra
	cfg.WriteRate, cfg.Workers, cfg.MixedIDPrefix = 4000, 2, "sim-t"
	cfg.SingleWriteRatio, cfg.BeatsBulkRatio, cfg.MixedBulkRatio = 0.2, 0.3, 0.3
	cfg.UpdateRatio, cfg.DeleteRatio, cfg.FollowupDelay = 0.2, 0.2, 150*time.Millisecond
	cfg.Plan = &workload.Plan{WriteIndex: "idx", SampleDocs: []map[string]interface{}{{"actor": "octocat", "n": 3}}}
	cfg.GroundTruth = gt
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := workload.Run(ctx, client, cfg); err != nil {
		t.Fatal(err)
	}
	gt.Close()
	return es, path
}

func load(t *testing.T, path, index string) *Expectations {
	t.Helper()
	f, _ := os.Open(path)
	defer f.Close()
	exp, err := LoadGroundTruth(f, index)
	if err != nil {
		t.Fatal(err)
	}
	return exp
}

// replay returns a target as a replayer with --preserve-source-generated-ids would leave it:
// identical, except that filter_path writes got new _ids.
func replay(source *fakees.Server) *fakees.Server {
	target := source.Clone()
	for _, id := range source.Filtered {
		if _, ok := target.Doc(id); ok {
			target.Rename(id, "replayed-"+id)
		}
	}
	return target
}

func verifyAgainst(t *testing.T, exp *Expectations, source, target *fakees.Server, allowUnpreserved int) *Report {
	t.Helper()
	clusterOf := func(s *fakees.Server) Cluster {
		srv := httptest.NewServer(s)
		t.Cleanup(srv.Close)
		c, _ := discover.NewClient(discover.ClientConfig{Host: srv.URL})
		return ClientCluster{Client: c}
	}
	r, err := Verify(context.Background(), exp, clusterOf(source), clusterOf(target), Options{AllowUnpreserved: allowUnpreserved})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func count(r *Report, prefix string) int {
	for _, c := range r.Categories {
		if strings.HasPrefix(c.Name, prefix) {
			return c.Count
		}
	}
	return -1
}

func printed(r *Report) string {
	var b bytes.Buffer
	r.Print(&b)
	return b.String()
}

func TestVerify_SourceAgainstItselfPasses(t *testing.T) {
	source, exp := simulate(t)
	r := verifyAgainst(t, exp, source, source, 0)
	if !r.Passed() {
		t.Fatalf("source vs source failed:\n%s", printed(r))
	}
	if count(r, "Written docs matching") != len(exp.Live) || len(exp.Live) == 0 {
		t.Errorf("matching = %d, want %d live docs", count(r, "Written docs matching"), len(exp.Live))
	}
	// Against itself, filter_path docs keep their _ids, so they count with the seed doc as untracked.
	if got, want := count(r, "Docs on both not written"), len(source.Filtered)+1; got != want {
		t.Errorf("untracked = %d, want %d (filter_path docs + 1 seed)", got, want)
	}
}

func TestVerify_FaithfulReplayPasses(t *testing.T) {
	source, exp := simulate(t)
	r := verifyAgainst(t, exp, source, replay(source), 0)
	out := printed(r)
	if !r.Passed() {
		t.Fatalf("faithful replay failed:\n%s", out)
	}
	if len(source.Filtered) == 0 || count(r, "filter_path docs") != len(source.Filtered) {
		t.Errorf("filter_path divergence = %d, want %d", count(r, "filter_path docs"), len(source.Filtered))
	}
	if len(exp.Deleted) == 0 || count(r, "  of which updated") == 0 {
		t.Errorf("run had %d deletes and %d updated docs; want both", len(exp.Deleted), count(r, "  of which updated"))
	}
	p := exp.Predicted
	if p.Requests[workload.OutcomeRewritten] == 0 || p.Requests[workload.OutcomeNothingToRewrite] == 0 ||
		p.Items[workload.ItemIDAdded] == 0 || p.Items[workload.ItemNoIDInItem] != len(source.Filtered) || p.Items[workload.ItemHadID] == 0 ||
		p.Items[workload.ItemNotIndexOrCreate] == 0 {
		t.Errorf("predicted = %+v", p)
	}
	if !strings.Contains(out, "PASS") || !strings.Contains(out, "SOURCE_RESPONSE_UNAVAILABLE") {
		t.Errorf("report:\n%s", out)
	}
}

func anyID(m map[string]bool) string {
	for id := range m {
		return id
	}
	return ""
}

func liveID(exp *Expectations, updated bool) string {
	for id, d := range exp.Live {
		if (d.UpdatedCreatedAt != "") == updated && !exp.Uncertain[id] {
			return id
		}
	}
	return ""
}

func TestVerify_DetectsReplayErrors(t *testing.T) {
	source, exp := simulate(t)
	deletedID := anyID(exp.Deleted)

	cases := []struct {
		name     string
		damage   func(target *fakees.Server)
		category string
		count    int
		allow    int // --allow-unpreserved
		fails    bool
	}{
		{"delete not applied", func(tg *fakees.Server) { tg.Put(deletedID, `{"actor":"zombie"}`) }, "Deleted docs present on target", 1, 0, true},
		{"update not applied", func(tg *fakees.Server) {
			tg.Put(liveID(exp, true), `{"actor":"octocat","n":3,"created_at":"stale"}`)
		}, "Written docs with different _source", 1, 0, true},
		{"write lost", func(tg *fakees.Server) { tg.Remove(liveID(exp, false)) }, "Written docs missing on target", 1, 0, true},
		{"extra doc", func(tg *fakees.Server) { tg.Put("stray", `{"x":1}`) }, "Unexpected docs only on target", 1, 0, true},
		{"filter_path doc lost", func(tg *fakees.Server) { tg.Remove("replayed-" + source.Filtered[0]) }, "Unexpected docs only on source", 1, 0, true},
		{"filter_path doc replayed twice", func(tg *fakees.Server) {
			d, _ := tg.Doc("replayed-" + source.Filtered[0])
			tg.Put("replayed-again", string(d))
		}, "Unexpected docs only on target", 1, 0, true},
		{"_id not preserved", func(tg *fakees.Server) { id := liveID(exp, false); tg.Rename(id, "regen-"+id) }, "Docs on target under a different _id", 1, 0, true},
		{"_id not preserved, within allowance", func(tg *fakees.Server) { id := liveID(exp, false); tg.Rename(id, "regen-"+id) }, "Docs on target under a different _id", 1, 1, false},
		{"_id not preserved, then update missed it", func(tg *fakees.Server) {
			id := liveID(exp, true)
			src, _ := source.Doc(id)
			var doc map[string]interface{}
			json.Unmarshal(src, &doc)
			doc["created_at"] = "before-update"
			b, _ := json.Marshal(doc)
			tg.Remove(id)
			tg.Put("regen-"+id, string(b))
		}, "  of which with different _source", 1, 1, false},
		{"_id not preserved, then delete missed it", func(tg *fakees.Server) {
			tg.Put("regen-"+deletedID, fmt.Sprintf(`{"actor":"octocat","sim_doc_seq":%d}`, exp.SeqOf[deletedID]))
		}, "Docs on target under a different _id", 1, 1, false},
		{"no _ids preserved", func(tg *fakees.Server) {
			for id := range exp.Live {
				if _, ok := tg.Doc(id); ok && !strings.HasPrefix(id, "sim-t-") {
					tg.Rename(id, "regen-"+id)
				}
			}
		}, "Docs on target under a different _id", -1, 0, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			target := replay(source)
			c.damage(target)
			r := verifyAgainst(t, exp, source, target, c.allow)
			if r.Passed() == c.fails {
				t.Errorf("passed = %v, want %v:\n%s", r.Passed(), !c.fails, printed(r))
			}
			if got := count(r, c.category); (c.count >= 0 && got != c.count) || got == 0 {
				t.Errorf("%q = %d, want %d:\n%s", c.category, got, c.count, printed(r))
			}
		})
	}
}

func TestVerify_UnansweredWritePairedBySeq(t *testing.T) {
	exp, _ := LoadGroundTruth(strings.NewReader(`{"kind":"header","index":"idx"}
{"seq":1,"kind":"single","method":"POST","path":"/idx/_doc","status":0,"doc_seq":7,"selected":true,"expected_outcome":null}
`), "")
	source, target := fakees.New(), fakees.New()
	source.Put("a", `{"sim_doc_seq":7}`)
	target.Put("b", `{"sim_doc_seq":7}`)
	r := verifyAgainst(t, exp, source, target, 1)
	if !r.Passed() || count(r, "Docs on target under a different _id") != 1 {
		t.Errorf("unanswered write not paired:\n%s", printed(r))
	}
}

func TestLoadGroundTruth_FollowupState(t *testing.T) {
	gt := `{"kind":"header","index":"idx"}
{"seq":1,"kind":"single","method":"POST","path":"/idx/_doc","status":201,"returned_id":"a","selected":true,"expected_outcome":"REWRITTEN"}
{"seq":2,"kind":"single","method":"POST","path":"/idx/_doc","status":201,"returned_id":"b","doc_seq":2,"selected":true,"expected_outcome":"REWRITTEN"}
{"seq":3,"kind":"single","method":"POST","path":"/idx/_doc","status":0,"error":"timeout","doc_seq":3,"selected":true,"expected_outcome":null}
{"seq":4,"kind":"update","method":"POST","path":"/idx/_update/a","status":200,"target_id":"a","update_doc":{"created_at":"T1"},"selected":false,"expected_outcome":null}
{"seq":5,"kind":"delete","method":"DELETE","path":"/idx/_doc/b","status":0,"target_id":"b","selected":false,"expected_outcome":null}
{"seq":6,"kind":"bulk","method":"POST","path":"/_bulk","status":200,"selected":true,"expected_outcome":"NOTHING_TO_REWRITE","predicted_items":{"NO_ID_IN_ITEM":1,"NOT_INDEX_OR_CREATE":1},"lines":[{"op":"create","had_id":false,"item_status":201,"returned_id":null,"doc_seq":11},{"op":"delete","id":"a","had_id":true,"item_status":200,"returned_id":"a"}]}
{"seq":7,"kind":"single","method":"POST","path":"/idx/_doc","status":201,"returned_id":"c","selected":true,"expected_outcome":"REWRITTEN"}
{"seq":8,"kind":"update","method":"POST","path":"/idx/_update/c","status":503,"target_id":"c","selected":false,"expected_outcome":null}
{"seq":9,"kind":"bulk","method":"POST","path":"/_bulk","status":0,"selected":true,"expected_outcome":null,"lines":[{"op":"delete","id":"d","had_id":true,"item_status":0,"returned_id":null},{"op":"index","had_id":false,"item_status":0,"returned_id":null,"doc_seq":12}]}
`
	exp, err := LoadGroundTruth(strings.NewReader(gt), "")
	if err != nil {
		t.Fatal(err)
	}
	if len(exp.Live) != 2 || exp.Live["b"] == nil || exp.Live["c"] == nil || !exp.Deleted["a"] || !exp.Uncertain["b"] ||
		!exp.Uncertain["c"] || !exp.Uncertain["d"] || !exp.Filtered[11] || !exp.Unanswered[3] || exp.SeqOf["b"] != 2 {
		t.Errorf("live=%v deleted=%v uncertain=%v filtered=%v unanswered=%v seqOf=%v", exp.Live, exp.Deleted, exp.Uncertain, exp.Filtered, exp.Unanswered, exp.SeqOf)
	}
	p := exp.Predicted
	if !exp.Unanswered[12] {
		t.Error("index line of an unanswered bulk not marked unanswered")
	}
	if p.Requests["REWRITTEN"] != 3 || p.Requests["NOTHING_TO_REWRITE"] != 1 || p.Unpredicted != 2 || p.Unselected != 3 ||
		p.Items["NO_ID_IN_ITEM"] != 1 || p.NoResponse != 3 {
		t.Errorf("predicted = %+v", p)
	}
}

func TestVerify_Priority3RunPassesForIndexAndDataStream(t *testing.T) {
	es := fakees.New()
	es.AddDataStream("ds")
	source, path := simulateWith(t, es, workload.Config{
		FailureRatio: 0.05, FailureField: "n", SingleWriteQueryRatio: 0.5,
		GzipBulkRatio: 0.5, NewConnectionRatio: 0.2, DataStream: "ds", DataStreamRatio: 0.3,
	})
	target := replay(source)

	idx := load(t, path, "")
	ds := load(t, path, "ds")
	if idx.Index != "idx" || ds.Index != "ds" || idx.DataStream != "ds" {
		t.Fatalf("indices = %s, %s (data stream %s)", idx.Index, ds.Index, idx.DataStream)
	}
	if len(ds.Live) == 0 || len(ds.Deleted) != 0 || len(ds.Filtered) == 0 {
		t.Errorf("data stream expectations: %d live, %d deleted, %d filtered", len(ds.Live), len(ds.Deleted), len(ds.Filtered))
	}
	for id := range ds.Live {
		if idx.Live[id] != nil {
			t.Fatalf("%s expected in both the index and the data stream", id)
		}
	}
	routed := 0
	for id := range idx.Live {
		if source.Routing(id) != "" {
			routed++
		}
	}
	if routed == 0 {
		t.Error("no routed docs in the run")
	}
	for _, exp := range []*Expectations{idx, ds} {
		r := verifyAgainst(t, exp, source, target, 0)
		if !r.Passed() {
			t.Errorf("%s failed:\n%s", exp.Index, printed(r))
		}
		if count(r, "Written docs matching") != len(exp.Live) {
			t.Errorf("%s: matching = %d, want %d", exp.Index, count(r, "Written docs matching"), len(exp.Live))
		}
	}

	// A data stream doc lost on the target fails the data stream's check, not the index's.
	var lost string
	for id := range ds.Live {
		lost = id
		break
	}
	target.Remove(lost)
	if r := verifyAgainst(t, ds, source, target, 0); r.Passed() || count(r, "Written docs missing on target") != 1 {
		t.Errorf("lost data stream doc not caught:\n%s", printed(r))
	}
	if r := verifyAgainst(t, idx, source, target, 0); !r.Passed() {
		t.Errorf("index check failed for a data stream doc:\n%s", printed(r))
	}
}

func TestDocs_FailsWhenScrolledDocIsNotFound(t *testing.T) {
	es := fakees.New()
	es.Put("a", `{"x":1}`)
	srv := httptest.NewServer(es)
	defer srv.Close()
	c, _ := discover.NewClient(discover.ClientConfig{Host: srv.URL})
	_, err := ClientCluster{Client: c}.Docs(context.Background(), []string{"a"}, map[string]Loc{"a": {Index: "idx", Routing: "wrong"}})
	if err == nil || !strings.Contains(err.Error(), "not found") {
		t.Errorf("err = %v, want not found", err)
	}
}

func TestVerify_DetectsLocationChanges(t *testing.T) {
	es := fakees.New()
	es.AddDataStream("ds")
	source, path := simulateWith(t, es, workload.Config{SingleWriteQueryRatio: 1, DataStream: "ds", DataStreamRatio: 0.3})
	idx, ds := load(t, path, ""), load(t, path, "ds")

	var routed string
	for id := range idx.Live {
		if source.Routing(id) != "" && !idx.Uncertain[id] {
			routed = id
			break
		}
	}
	if routed == "" {
		t.Fatal("no routed doc in the run")
	}
	t.Run("routing dropped", func(t *testing.T) {
		target := replay(source)
		target.SetRouting(routed, "")
		r := verifyAgainst(t, idx, source, target, 0)
		if r.Passed() || count(r, "Docs with different routing") != 1 {
			t.Errorf("dropped routing not caught:\n%s", printed(r))
		}
	})
	t.Run("data stream replayed as a plain index", func(t *testing.T) {
		target := replay(source)
		target.ConvertToIndex("ds")
		r := verifyAgainst(t, ds, source, target, 0)
		if r.Passed() || count(r, "Docs in a data stream on only one side") != r.SourceDocs {
			t.Errorf("plain index not caught (want all %d docs):\n%s", r.SourceDocs, printed(r))
		}
	})
}

func TestLoadGroundTruth_IndexSelection(t *testing.T) {
	current := `{"kind":"header","index":"idx","data_stream":"ds"}
{"seq":1,"kind":"single","index":"idx","status":201,"returned_id":"a","selected":true,"expected_outcome":"REWRITTEN"}
{"seq":2,"kind":"single","index":"ds","status":201,"returned_id":"b","selected":true,"expected_outcome":"REWRITTEN"}
`
	for _, c := range []struct{ index, want string }{{"", "a"}, {"idx", "a"}, {"ds", "b"}} {
		exp, err := LoadGroundTruth(strings.NewReader(current), c.index)
		if err != nil || len(exp.Live) != 1 || exp.Live[c.want] == nil {
			t.Errorf("--index %q: live=%v err=%v, want only %s", c.index, exp, err, c.want)
		}
	}
	if _, err := LoadGroundTruth(strings.NewReader(current), "idx-typo"); err == nil || !strings.Contains(err.Error(), "not written by this run") {
		t.Errorf("unknown --index: err = %v", err)
	}

	// A log from before entries named their index: --index renames its one index.
	legacy := `{"kind":"header","index":"idx"}
{"seq":1,"kind":"single","status":201,"returned_id":"a","selected":true,"expected_outcome":"REWRITTEN"}
`
	if exp, err := LoadGroundTruth(strings.NewReader(legacy), "idx-alias"); err != nil || exp.Live["a"] == nil || exp.Index != "idx-alias" {
		t.Errorf("legacy override: exp=%+v err=%v", exp, err)
	}

	empty := `{"kind":"header","index":"idx"}
{"seq":1,"kind":"read","status":200,"selected":false,"expected_outcome":null}
`
	if _, err := LoadGroundTruth(strings.NewReader(empty), ""); err == nil || !strings.Contains(err.Error(), "no writes") {
		t.Errorf("empty ground truth: err = %v", err)
	}
}

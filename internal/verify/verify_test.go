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

// simulate runs every source-ID scenario against a fake source and returns it with the expectations.
func simulate(t *testing.T) (*fakees.Server, *Expectations) {
	t.Helper()
	es := fakees.New()
	es.Put("seed-1", `{"actor":"seed"}`) // pre-existing doc, not written by the run
	srv := httptest.NewServer(es)
	defer srv.Close()
	client, _ := discover.NewClient(discover.ClientConfig{Host: srv.URL})

	path := filepath.Join(t.TempDir(), "gt.jsonl")
	gt, err := workload.CreateGroundTruth(path, "idx", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err = workload.Run(ctx, client, workload.Config{
		WriteRate: 4000, Workers: 2, MixedIDPrefix: "sim-t",
		SingleWriteRatio: 0.2, BeatsBulkRatio: 0.3, MixedBulkRatio: 0.3,
		UpdateRatio: 0.2, DeleteRatio: 0.2, FollowupDelay: 150 * time.Millisecond,
		Plan:        &workload.Plan{WriteIndex: "idx", SampleDocs: []map[string]interface{}{{"actor": "octocat", "n": 3}}},
		GroundTruth: gt,
	})
	if err != nil {
		t.Fatal(err)
	}
	gt.Close()

	f, _ := os.Open(path)
	defer f.Close()
	exp, err := LoadGroundTruth(f)
	if err != nil {
		t.Fatal(err)
	}
	return es, exp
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
`))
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
	exp, err := LoadGroundTruth(strings.NewReader(gt))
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

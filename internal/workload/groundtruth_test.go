package workload

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestIsSelected(t *testing.T) {
	cases := []struct {
		method, path string
		want         bool
	}{
		{"POST", "/idx/_doc", true},
		{"POST", "/idx/_doc/", true},
		{"POST", "/idx/_doc?refresh=true", true},
		{"PUT", "/idx/_doc", false},
		{"GET", "/idx/_doc", false},
		{"post", "/idx/_doc", false},
		{"POST", "/idx/_doc/abc", false},
		{"PUT", "/idx/_doc/abc", false},
		{"PUT", "/idx/_create/abc", false},
		{"POST", "/idx/_update/abc", false},
		{"DELETE", "/idx/_doc/abc", false},
		{"POST", "/_foo/_doc", false},
		{"POST", "/_bulk", true},
		{"PUT", "/_bulk", true},
		{"POST", "/_bulk/", true},
		{"POST", BeatsBulkPath, true},
		{"POST", "/idx/_bulk", true},
		{"POST", "/a,b/_bulk", true},
		{"POST", "/_foo/_bulk", false},
		{"POST", "/_BULK", false},
		{"POST", "/_bulk/x", false},
		{"POST", "/idx/_search", false},
	}
	for _, c := range cases {
		if got := IsSelected(c.method, c.path); got != c.want {
			t.Errorf("IsSelected(%s %s) = %v, want %v", c.method, c.path, got, c.want)
		}
	}
}

func TestPredictSingle(t *testing.T) {
	cases := []struct {
		name    string
		status  int
		body    string
		outcome string
		id      string
	}{
		{"created", 201, `{"_index":"idx","_id":"abc","result":"created"}`, OutcomeRewritten, "abc"},
		{"ok", 200, `{"_id":"abc"}`, OutcomeRewritten, "abc"},
		{"rejected", 400, `{"error":{}}`, OutcomeSourceStatusNotOK, ""},
		{"accepted", 202, `{"_id":"abc"}`, OutcomeSourceStatusNotOK, ""},
		{"no id", 201, `{"result":"created"}`, OutcomeNoIDInResponse, ""},
		{"empty id", 201, `{"_id":""}`, OutcomeNoIDInResponse, ""},
		{"numeric id", 201, `{"_id":7}`, OutcomeNoIDInResponse, ""},
		{"empty body", 201, ``, OutcomeNoIDInResponse, ""},
		{"array body", 201, `[1]`, OutcomeNoIDInResponse, ""},
		{"not json", 201, `oops`, OutcomeParseError, ""},
		{"over 1 MiB", 201, `{"_id":"abc","pad":"` + strings.Repeat("x", 1<<20) + `"}`, OutcomeParseError, ""},
	}
	for _, c := range cases {
		outcome, id := PredictSingle(c.status, []byte(c.body))
		if outcome != c.outcome || id != c.id {
			t.Errorf("%s: got (%s, %q), want (%s, %q)", c.name, outcome, id, c.outcome, c.id)
		}
	}
}

func lines(specs ...string) []BulkLine {
	var out []BulkLine
	for _, s := range specs {
		op, id, _ := strings.Cut(s, ":")
		out = append(out, BulkLine{Op: op, ID: id, HadID: id != ""})
	}
	return out
}

func TestPredictBulk_AutoIDsRewritten(t *testing.T) {
	l := lines("index", "index")
	got := PredictBulk(200, []byte(`{"errors":false,"items":[{"index":{"_id":"a","status":201}},{"index":{"_id":"b","status":201}}]}`), l)
	if got != OutcomeRewritten {
		t.Fatalf("outcome = %s, want REWRITTEN", got)
	}
	if c := CountItems(l); c[ItemIDAdded] != 2 || len(c) != 1 {
		t.Errorf("items = %v, want 2 ID_ADDED", c)
	}
	if *l[1].ReturnedID != "b" || l[1].ItemStatus != 201 {
		t.Errorf("line 1 = %+v", l[1])
	}
}

func TestPredictBulk_BeatsFilterPath(t *testing.T) {
	l := lines("create", "create")
	// What filter_path=errors,items.*.error,items.*.status,items.*.failure_store leaves.
	got := PredictBulk(200, []byte(`{"errors":false,"items":[{"create":{"status":201}},{"create":{"status":201}}]}`), l)
	if got != OutcomeNothingToRewrite {
		t.Fatalf("outcome = %s, want NOTHING_TO_REWRITE", got)
	}
	if c := CountItems(l); c[ItemNoIDInItem] != 2 || len(c) != 1 {
		t.Errorf("items = %v, want 2 NO_ID_IN_ITEM", c)
	}
	if l[0].ReturnedID != nil {
		t.Errorf("returned_id = %v, want nil", *l[0].ReturnedID)
	}
}

func TestPredictBulk_MixedLines(t *testing.T) {
	l := lines("index", "index:x1", "create", "create:x2", "update:u1", "delete:d1", "index:x3", "create", "index")
	body := `{"errors":true,"items":[
		{"index":{"_id":"g1","status":201}},
		{"index":{"_id":"x1","status":201}},
		{"create":{"_id":"g2","status":201}},
		{"create":{"_id":"x2","status":201}},
		{"update":{"_id":"u1","status":404}},
		{"delete":{"_id":"d1","status":200}},
		{"index":{"_id":"x3","status":400}},
		{"create":{"status":409}},
		{"index":{"_id":"g3"}}
	]}`
	if got := PredictBulk(200, []byte(body), l); got != OutcomeRewritten {
		t.Fatalf("outcome = %s, want REWRITTEN", got)
	}
	want := []string{ItemIDAdded, ItemHadID, ItemIDAdded, ItemHadID, ItemNotIndexOrCreate, ItemNotIndexOrCreate,
		ItemHadID, ItemSourceItemFailed, ItemSourceItemFailed}
	for i, w := range want {
		if l[i].Predicted != w {
			t.Errorf("line %d (%s %s): predicted %s, want %s", i, l[i].Op, l[i].ID, l[i].Predicted, w)
		}
	}
}

func TestPredictBulk_NothingAddedWhenAllHadIDs(t *testing.T) {
	l := lines("index:a", "index:b")
	got := PredictBulk(200, []byte(`{"items":[{"index":{"_id":"a","status":201}},{"index":{"_id":"b","status":200}}]}`), l)
	if got != OutcomeNothingToRewrite || CountItems(l)[ItemHadID] != 2 {
		t.Errorf("outcome = %s items = %v, want NOTHING_TO_REWRITE with 2 HAD_ID", got, CountItems(l))
	}
}

func TestPredictBulk_ItemMissingOpKeyFails(t *testing.T) {
	l := lines("index")
	if got := PredictBulk(200, []byte(`{"items":[{"create":{"_id":"a","status":201}}]}`), l); got != OutcomeNothingToRewrite || l[0].Predicted != ItemSourceItemFailed {
		t.Errorf("outcome = %s item = %s, want NOTHING_TO_REWRITE with SOURCE_ITEM_FAILED", got, l[0].Predicted)
	}
}

func TestPredictBulk_NotCounted(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
		want   string
	}{
		{"status not 200", 201, `{"items":[{"index":{"_id":"a","status":201}}]}`, OutcomeSourceStatusNotOK},
		{"server error", 500, `{}`, OutcomeSourceStatusNotOK},
		{"no items", 200, `{"errors":false}`, OutcomeItemCountMismatch},
		{"items not array", 200, `{"items":{}}`, OutcomeItemCountMismatch},
		{"too few items", 200, `{"items":[]}`, OutcomeItemCountMismatch},
		{"not json", 200, `<html>`, OutcomeParseError},
	}
	for _, c := range cases {
		l := lines("index")
		if got := PredictBulk(c.status, []byte(c.body), l); got != c.want {
			t.Errorf("%s: outcome = %s, want %s", c.name, got, c.want)
		}
		if n := len(CountItems(l)); n != 0 {
			t.Errorf("%s: %d item outcomes counted, want none", c.name, n)
		}
	}
}

func TestHashSource_IgnoresKeyOrderAndKeepsNumbers(t *testing.T) {
	a, _ := HashSource([]byte(`{"b":1,"a":{"y":2,"x":12345678901234567890}}`))
	b, _ := HashSource([]byte(` {"a":{"x":12345678901234567890,"y":2},"b":1}`))
	c, _ := HashSource([]byte(`{"a":{"x":12345678901234567891,"y":2},"b":1}`))
	if a != b {
		t.Error("same doc with different key order hashed differently")
	}
	if a == c {
		t.Error("docs differing in a large integer hashed the same")
	}
}

func TestGroundTruth_WritesHeaderAndEntries(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gt.jsonl")
	g, err := CreateGroundTruth(path, "idx", "", time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	g.Record(GroundTruthEntry{Seq: g.NextSeq(), Kind: KindDelete, Method: "DELETE", Path: "/idx/_doc/a", Status: 200, TargetID: "a"})
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(path)
	got := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(got) != 2 {
		t.Fatalf("got %d lines, want 2:\n%s", len(got), data)
	}
	if !strings.Contains(got[0], `"kind":"header"`) || !strings.Contains(got[0], `"index":"idx"`) {
		t.Errorf("header = %s", got[0])
	}
	if !strings.Contains(got[1], `"seq":1`) || !strings.Contains(got[1], `"expected_outcome":null`) || !strings.Contains(got[1], `"selected":false`) {
		t.Errorf("entry = %s", got[1])
	}
}

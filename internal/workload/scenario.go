package workload

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/aiven/cluster-assess/internal/discover"
)

// BeatsBulkPath is the bulk path Beats uses: its filter_path leaves no _id in the response items
// (elastic/beats libbeat/outputs/elasticsearch/client.go).
const BeatsBulkPath = "/_bulk?filter_path=errors,items.*.error,items.*.status,items.*.failure_store"

// writeRetries matches the cluster-simulate client's MaxRetries: one retry on a transport error or 5xx.
const writeRetries = 1

// bulkAction is one action of a bulk request. Doc is nil for delete.
type bulkAction struct {
	Op  string
	ID  string // _id in the action line; empty to let the cluster generate it
	Doc map[string]interface{}
}

func (a bulkAction) line() BulkLine {
	l := BulkLine{Op: a.Op, ID: a.ID, HadID: a.ID != ""}
	l.DocSeq, _ = a.Doc["sim_doc_seq"].(int64)
	if a.Op == "update" {
		l.UpdateDoc, _ = a.Doc["doc"].(map[string]interface{})
	}
	return l
}

func encodeBulk(index string, actions []bulkAction) []byte {
	var b strings.Builder
	for _, a := range actions {
		meta := map[string]string{"_index": index}
		if a.ID != "" {
			meta["_id"] = a.ID
		}
		action, _ := json.Marshal(map[string]map[string]string{a.Op: meta})
		b.Write(action)
		b.WriteByte('\n')
		if a.Doc != nil {
			doc, _ := json.Marshal(a.Doc)
			b.Write(doc)
			b.WriteByte('\n')
		}
	}
	return []byte(b.String())
}

// updateDoc returns a partial doc that always differs from what the original write stored: written
// docs carry a second-precision created_at, the update sets millisecond precision.
func updateDoc(now time.Time) map[string]interface{} {
	return map[string]interface{}{"created_at": now.UTC().Format("2006-01-02T15:04:05.000Z07:00")}
}

// followup is an update or delete scheduled for an _id the source returned.
type followup struct {
	ID  string
	Op  string // "update" or "delete"
	Due time.Time
}

// followupQueue holds _ids the source generated, each picked for at most one update or delete
// that becomes due a fixed delay after the write. A nil queue schedules nothing.
type followupQueue struct {
	mu          sync.Mutex
	items       []followup
	delay       time.Duration
	updateRatio float64
	deleteRatio float64
}

func newFollowupQueue(updateRatio, deleteRatio float64, delay time.Duration) *followupQueue {
	if updateRatio <= 0 && deleteRatio <= 0 {
		return nil
	}
	return &followupQueue{delay: delay, updateRatio: updateRatio, deleteRatio: deleteRatio}
}

// offer decides whether the _id gets a follow-up and, if so, which.
func (q *followupQueue) offer(id string, now time.Time) {
	if q == nil {
		return
	}
	var op string
	switch r := rand.Float64(); {
	case r < q.updateRatio:
		op = "update"
	case r < q.updateRatio+q.deleteRatio:
		op = "delete"
	default:
		return
	}
	q.mu.Lock()
	q.items = append(q.items, followup{ID: id, Op: op, Due: now.Add(q.delay)})
	q.mu.Unlock()
}

// popDue removes and returns up to max follow-ups due at now. Items are appended with a fixed
// delay, so the queue is in due order apart from writers racing by a few microseconds.
func (q *followupQueue) popDue(now time.Time, max int) []followup {
	if q == nil || max <= 0 {
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	n := 0
	for n < len(q.items) && n < max && !q.items[n].Due.After(now) {
		n++
	}
	due := append([]followup(nil), q.items[:n]...)
	q.items = q.items[n:]
	return due
}

func (q *followupQueue) pending() int {
	if q == nil {
		return 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}

// send performs req, retrying once on a transport error or 5xx, and records every attempt in the
// ground-truth log as a copy of tmpl. predict fills in the fields that depend on a received
// response. It returns the last response (nil if none was received) and an error for a failure
// or a status of 400 or more.
func (w *workers) send(ctx context.Context, tmpl GroundTruthEntry, req discover.Request, predict func(*GroundTruthEntry, *discover.Response)) (*discover.Response, error) {
	var lastErr error
	for attempt := 0; attempt <= writeRetries; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Second * time.Duration(attempt)):
			}
		}
		e := tmpl
		e.Seq, e.TS = w.gt.NextSeq(), time.Now().UTC().Format(time.RFC3339Nano)
		e.Method, e.Path, e.Selected = req.Method, req.Path, IsSelected(req.Method, req.Path)
		resp, err := w.client.Send(ctx, req)
		if err != nil {
			e.Error = err.Error()
			w.gt.Record(e)
			lastErr = err
			continue
		}
		e.Status = resp.Status
		if predict != nil {
			predict(&e, resp)
		}
		if !e.Selected {
			e.ExpectedOutcome = nil
		}
		w.gt.Record(e)
		if resp.Status >= 500 {
			lastErr = &discover.APIError{StatusCode: resp.Status, Body: string(resp.Body)}
			continue
		}
		if resp.Status >= 400 {
			return resp, &discover.APIError{StatusCode: resp.Status, Body: string(resp.Body)}
		}
		return resp, nil
	}
	return nil, fmt.Errorf("request failed after %d attempts: %w", writeRetries+1, lastErr)
}

// markDoc gives a doc written under a ground-truth log a unique sim_doc_seq. cluster-verify uses
// it to pair a source doc with its replayed copy when the _id differs; docs mutated from the same
// sample within a second are otherwise identical.
func (w *workers) markDoc(doc map[string]interface{}) {
	if w.gt != nil && doc != nil {
		doc["sim_doc_seq"] = w.docSeq.Add(1)
	}
}

// writeSingle sends POST /<index>/_doc without an ID and returns whether the source indexed it.
func (w *workers) writeSingle(ctx context.Context) (bool, error) {
	doc := mutateDoc(w.plan.SampleDocs[rand.Intn(len(w.plan.SampleDocs))])
	w.markDoc(doc)
	body, _ := json.Marshal(doc)
	var returnedID string
	seq, _ := doc["sim_doc_seq"].(int64)
	resp, err := w.send(ctx, GroundTruthEntry{Kind: KindSingle, DocSeq: seq}, discover.Request{Method: http.MethodPost, Path: "/" + w.plan.WriteIndex + "/_doc", Body: body},
		func(e *GroundTruthEntry, resp *discover.Response) {
			outcome, id := PredictSingle(resp.Status, resp.Body)
			e.ReturnedID, e.ExpectedOutcome = id, &outcome
			returnedID = id
		})
	if err != nil {
		return false, err
	}
	w.singles.Add(1)
	if returnedID != "" {
		w.followups.offer(returnedID, time.Now())
	}
	return resp.Status == 200 || resp.Status == 201, nil
}

// writeBulk sends one bulk request of n lines in the style picked by the configured ratios and
// returns the number of documents the source indexed.
func (w *workers) writeBulk(ctx context.Context, n int) (int, error) {
	path := "/_bulk"
	var actions []bulkAction
	switch r := rand.Float64(); {
	case r < w.cfg.BeatsBulkRatio:
		path = BeatsBulkPath
		actions = w.beatsActions(n)
	case r < w.cfg.BeatsBulkRatio+w.cfg.MixedBulkRatio:
		actions = w.mixedActions(n)
	default:
		actions = buildBulkActions(w.plan, n, w.cfg.IDPrefix, w.nextID)
	}
	for _, a := range actions {
		if a.Op == "index" || a.Op == "create" {
			w.markDoc(a.Doc)
		}
	}
	body := encodeBulk(w.plan.WriteIndex, actions)
	lines := make([]BulkLine, len(actions))
	for i, a := range actions {
		lines[i] = a.line()
	}

	sent := append([]BulkLine(nil), lines...)
	_, err := w.send(ctx, GroundTruthEntry{Kind: KindBulk, Lines: sent}, discover.Request{Method: http.MethodPost, Path: path, Body: body},
		func(e *GroundTruthEntry, resp *discover.Response) {
			copy(lines, sent)
			outcome := PredictBulk(resp.Status, resp.Body, lines)
			e.Lines = append([]BulkLine(nil), lines...)
			e.PredictedItems = CountItems(lines)
			e.ExpectedOutcome = &outcome
		})
	if err != nil {
		return 0, err
	}

	indexed := 0
	now := time.Now()
	for _, l := range lines {
		ok := l.ItemStatus >= 200 && l.ItemStatus < 300
		switch {
		case !ok:
		case l.Op == "index" || l.Op == "create":
			indexed++
			if !l.HadID && l.ReturnedID != nil && *l.ReturnedID != "" {
				w.followups.offer(*l.ReturnedID, now)
			}
		case l.Op == "update":
			w.updates.Add(1)
		case l.Op == "delete":
			w.deletes.Add(1)
		}
	}
	return indexed, nil
}

// beatsActions returns n create lines without _id, as Beats sends to Elasticsearch 7.5 and later.
func (w *workers) beatsActions(n int) []bulkAction {
	actions := make([]bulkAction, n)
	for i := range actions {
		actions[i] = bulkAction{Op: "create", Doc: mutateDoc(w.plan.SampleDocs[rand.Intn(len(w.plan.SampleDocs))])}
	}
	return actions
}

// mixedActions returns n lines mixing index and create, with and without _id, plus update and
// delete lines for due follow-ups (up to a fifth of the lines).
func (w *workers) mixedActions(n int) []bulkAction {
	var actions []bulkAction
	for _, f := range w.followups.popDue(time.Now(), n/5) {
		a := bulkAction{Op: f.Op, ID: f.ID}
		if f.Op == "update" {
			a.Doc = map[string]interface{}{"doc": updateDoc(time.Now())}
		}
		actions = append(actions, a)
	}
	for len(actions) < n {
		doc := mutateDoc(w.plan.SampleDocs[rand.Intn(len(w.plan.SampleDocs))])
		a := bulkAction{Op: []string{"index", "create"}[rand.Intn(2)], Doc: doc}
		if rand.Intn(2) == 0 {
			a.ID = docID(w.cfg.MixedIDPrefix, w.nextID.Add(1))
			doc["id"] = a.ID
		}
		actions = append(actions, a)
	}
	rand.Shuffle(len(actions), func(i, j int) { actions[i], actions[j] = actions[j], actions[i] })
	return actions
}

// runFollowups sends due updates and deletes as single requests until ctx is done. A follow-up
// already sent when the run ends is allowed to finish, like a write.
func (w *workers) runFollowups(ctx context.Context) {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		for ctx.Err() == nil {
			due := w.followups.popDue(time.Now(), 1)
			if len(due) == 0 {
				break
			}
			w.sendFollowup(context.WithoutCancel(ctx), due[0])
		}
	}
}

func (w *workers) sendFollowup(ctx context.Context, f followup) {
	index := w.plan.WriteIndex
	id := url.PathEscape(f.ID)
	var err error
	switch f.Op {
	case "update":
		doc := updateDoc(time.Now())
		body, _ := json.Marshal(map[string]interface{}{"doc": doc})
		_, err = w.send(ctx, GroundTruthEntry{Kind: KindUpdate, TargetID: f.ID, UpdateDoc: doc},
			discover.Request{Method: http.MethodPost, Path: "/" + index + "/_update/" + id, Body: body}, nil)
		if err == nil {
			w.updates.Add(1)
		}
	case "delete":
		_, err = w.send(ctx, GroundTruthEntry{Kind: KindDelete, TargetID: f.ID},
			discover.Request{Method: http.MethodDelete, Path: "/" + index + "/_doc/" + id}, nil)
		if err == nil {
			w.deletes.Add(1)
		}
	}
	if err != nil {
		w.followupErrors.Add(1)
	}
}

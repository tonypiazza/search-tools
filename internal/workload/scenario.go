package workload

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/aiven/cluster-assess/internal/discover"
)

// BeatsBulkPath is the bulk path Beats uses: its filter_path leaves no _id in the response items
// (elastic/beats libbeat/outputs/elasticsearch/client.go).
const BeatsBulkPath = "/_bulk?filter_path=errors,items.*.error,items.*.status,items.*.failure_store"

// typeConflictValue is written to a mapped numeric, date or boolean field to make the source reject the doc.
const typeConflictValue = "sim-type-conflict"

// writeRetries matches the cluster-simulate client's MaxRetries: one retry on a transport error or 5xx.
const writeRetries = 1

// bulkAction is one action of a bulk request. Doc is nil for delete.
type bulkAction struct {
	Op           string
	Index        string // _index in the action line; empty for the request's default
	ID           string // _id in the action line; empty to let the cluster generate it
	Routing      string
	Doc          map[string]interface{}
	TypeConflict bool // Doc has a value that conflicts with the mapping
}

func (a bulkAction) line() BulkLine {
	l := BulkLine{Op: a.Op, Index: a.Index, ID: a.ID, Routing: a.Routing, HadID: a.ID != "", TypeConflict: a.TypeConflict}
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
		if a.Index != "" {
			meta["_index"] = a.Index
		}
		if a.ID != "" {
			meta["_id"] = a.ID
		}
		if a.Routing != "" {
			meta["routing"] = a.Routing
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

func gzipBytes(b []byte) []byte {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	zw.Write(b)
	zw.Close()
	return buf.Bytes()
}

// updateDoc returns a partial doc that always differs from what the original write stored: written
// docs carry a second-precision created_at, the update sets millisecond precision.
func updateDoc(now time.Time) map[string]interface{} {
	return map[string]interface{}{"created_at": now.UTC().Format("2006-01-02T15:04:05.000Z07:00")}
}

// followup is an update or delete scheduled for an _id the source returned.
type followup struct {
	ID      string
	Routing string // Routing the doc was written with
	Op      string // "update" or "delete"
	Due     time.Time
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
func (q *followupQueue) offer(id, routing string, now time.Time) {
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
	q.items = append(q.items, followup{ID: id, Routing: routing, Op: op, Due: now.Add(q.delay)})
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
		r := req
		if w.cfg.NewConnectionRatio > 0 && rand.Float64() < w.cfg.NewConnectionRatio {
			r.Close, e.Connection = true, "close"
		}
		e.Seq, e.TS = w.gt.NextSeq(), time.Now().UTC().Format(time.RFC3339Nano)
		e.Method, e.Path, e.Selected = r.Method, r.Path, IsSelected(r.Method, r.Path)
		resp, err := w.client.Send(ctx, r)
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

// pickTarget returns where the next write request goes: the data stream with probability
// DataStreamRatio, otherwise the write index.
func (w *workers) pickTarget() (index string, dataStream bool) {
	if w.cfg.DataStream != "" && rand.Float64() < w.cfg.DataStreamRatio {
		return w.cfg.DataStream, true
	}
	return w.plan.WriteIndex, false
}

// prepareDoc finishes a doc about to be written: @timestamp for a data stream, a value that
// conflicts with the mapping with probability FailureRatio, and the sim_doc_seq marker. It
// reports whether the doc got a conflicting value.
func (w *workers) prepareDoc(doc map[string]interface{}, dataStream bool) bool {
	if dataStream {
		doc["@timestamp"] = time.Now().UTC().Format(time.RFC3339)
	}
	conflict := false
	if w.cfg.FailureRatio > 0 && rand.Float64() < w.cfg.FailureRatio {
		field := w.cfg.FailureField
		if dataStream {
			field = "@timestamp"
		}
		if field != "" {
			doc[field] = typeConflictValue
			conflict = true
			w.conflictsSent.Add(1)
		}
	}
	w.markDoc(doc)
	return conflict
}

// singleWriteQuery returns, with probability SingleWriteQueryRatio, a query string of parameters
// the replayer must keep when it rewrites a single write, and the routing it sets. A data stream
// only accepts op_type=create, and rejects custom routing.
func (w *workers) singleWriteQuery(dataStream bool) (query, routing string) {
	if w.cfg.SingleWriteQueryRatio <= 0 || rand.Float64() >= w.cfg.SingleWriteQueryRatio {
		return "", ""
	}
	var params []string
	if rand.Intn(2) == 0 {
		params = append(params, "refresh="+[]string{"true", "false"}[rand.Intn(2)])
	}
	if rand.Intn(2) == 0 && !dataStream {
		routing = fmt.Sprintf("r%d", rand.Intn(10))
		params = append(params, "routing="+routing)
	}
	if rand.Intn(2) == 0 {
		opType := []string{"index", "create"}[rand.Intn(2)]
		if dataStream {
			opType = "create"
		}
		params = append(params, "op_type="+opType)
	}
	if w.cfg.Pipeline != "" && rand.Intn(2) == 0 {
		params = append(params, "pipeline="+url.QueryEscape(w.cfg.Pipeline))
	}
	if len(params) == 0 {
		params = append(params, "refresh=true")
	}
	return strings.Join(params, "&"), routing
}

// writeSingle sends POST /<index>/_doc without an ID and returns whether the source indexed it.
// A doc rejected for a deliberate type conflict is counted as such, not as an error.
func (w *workers) writeSingle(ctx context.Context) (bool, error) {
	index, dataStream := w.pickTarget()
	doc := mutateDoc(w.plan.SampleDocs[rand.Intn(len(w.plan.SampleDocs))])
	conflict := w.prepareDoc(doc, dataStream)
	body, _ := json.Marshal(doc)
	path := "/" + index + "/_doc"
	query, routing := w.singleWriteQuery(dataStream)
	if query != "" {
		path += "?" + query
	}
	var returnedID string
	seq, _ := doc["sim_doc_seq"].(int64)
	tmpl := GroundTruthEntry{Kind: KindSingle, Index: index, DocSeq: seq, TypeConflict: conflict}
	resp, err := w.send(ctx, tmpl, discover.Request{Method: http.MethodPost, Path: path, Body: body},
		func(e *GroundTruthEntry, resp *discover.Response) {
			outcome, id := PredictSingle(resp.Status, resp.Body)
			e.ReturnedID, e.ExpectedOutcome = id, &outcome
			returnedID = id
		})
	if err != nil {
		if conflict && resp != nil && resp.Status == 400 {
			w.conflictsRejected.Add(1)
			return false, nil
		}
		return false, err
	}
	w.singles.Add(1)
	if returnedID != "" && !dataStream {
		w.followups.offer(returnedID, routing, time.Now())
	}
	return resp.Status == 200 || resp.Status == 201, nil
}

// writeBulk sends one bulk request of n lines in the style picked by the configured ratios and
// returns the number of documents the source indexed.
func (w *workers) writeBulk(ctx context.Context, n int) (int, error) {
	index, dataStream := w.pickTarget()
	path := "/_bulk"
	var actions []bulkAction
	switch r := rand.Float64(); {
	case r < w.cfg.BeatsBulkRatio:
		path = BeatsBulkPath
		actions = w.beatsActions(n)
	case r < w.cfg.BeatsBulkRatio+w.cfg.MixedBulkRatio:
		actions = w.mixedActions(n, dataStream)
	default:
		actions = buildBulkActions(w.plan, n, w.cfg.IDPrefix, w.nextID)
		if dataStream {
			for i := range actions {
				actions[i].Op = "create" // A data stream rejects index actions
			}
		}
	}
	for i := range actions {
		actions[i].Index = index
		if a := actions[i]; a.Op == "index" || a.Op == "create" {
			actions[i].TypeConflict = w.prepareDoc(a.Doc, dataStream)
		}
	}
	body := encodeBulk(index, actions)
	lines := make([]BulkLine, len(actions))
	for i, a := range actions {
		lines[i] = a.line()
	}

	tmpl := GroundTruthEntry{Kind: KindBulk, Index: index}
	req := discover.Request{Method: http.MethodPost, Path: path, Body: body}
	if w.cfg.GzipBulkRatio > 0 && rand.Float64() < w.cfg.GzipBulkRatio {
		req.Body = gzipBytes(body)
		req.Header = http.Header{"Content-Encoding": {"gzip"}}
		tmpl.ContentEncoding = "gzip"
	}
	sent := append([]BulkLine(nil), lines...)
	tmpl.Lines = sent
	_, err := w.send(ctx, tmpl, req,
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
			if l.TypeConflict && l.ItemStatus == 400 {
				w.conflictsRejected.Add(1)
			}
		case l.Op == "index" || l.Op == "create":
			indexed++
			if !l.HadID && l.ReturnedID != nil && *l.ReturnedID != "" && !dataStream {
				w.followups.offer(*l.ReturnedID, l.Routing, now)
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
// delete lines for due follow-ups (up to a fifth of the lines). For a data stream, which takes
// neither index actions nor updates and deletes by _id, it returns only create lines.
func (w *workers) mixedActions(n int, dataStream bool) []bulkAction {
	var actions []bulkAction
	maxFollowups := n / 5
	if dataStream {
		maxFollowups = 0
	}
	for _, f := range w.followups.popDue(time.Now(), maxFollowups) {
		a := bulkAction{Op: f.Op, ID: f.ID, Routing: f.Routing}
		if f.Op == "update" {
			a.Doc = map[string]interface{}{"doc": updateDoc(time.Now())}
		}
		actions = append(actions, a)
	}
	for len(actions) < n {
		doc := mutateDoc(w.plan.SampleDocs[rand.Intn(len(w.plan.SampleDocs))])
		a := bulkAction{Op: []string{"index", "create"}[rand.Intn(2)], Doc: doc}
		if dataStream {
			a.Op = "create"
		}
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
	query := ""
	if f.Routing != "" {
		query = "?routing=" + url.QueryEscape(f.Routing)
	}
	var err error
	switch f.Op {
	case "update":
		doc := updateDoc(time.Now())
		body, _ := json.Marshal(map[string]interface{}{"doc": doc})
		_, err = w.send(ctx, GroundTruthEntry{Kind: KindUpdate, Index: index, TargetID: f.ID, UpdateDoc: doc},
			discover.Request{Method: http.MethodPost, Path: "/" + index + "/_update/" + id + query, Body: body}, nil)
		if err == nil {
			w.updates.Add(1)
		}
	case "delete":
		_, err = w.send(ctx, GroundTruthEntry{Kind: KindDelete, Index: index, TargetID: f.ID},
			discover.Request{Method: http.MethodDelete, Path: "/" + index + "/_doc/" + id + query}, nil)
		if err == nil {
			w.deletes.Add(1)
		}
	}
	if err != nil {
		w.followupErrors.Add(1)
	}
}

// ConflictField returns a top-level field of the write index mapped as a number, date or boolean,
// which rejects typeConflictValue. It returns "" if the mapping has none.
func ConflictField(plan *Plan) string {
	if plan == nil || plan.WriteGroup == nil {
		return ""
	}
	var candidates []string
	for _, f := range plan.WriteGroup.Fields {
		if strings.Contains(f.Path, ".") || f.Path == "sim_doc_seq" {
			continue
		}
		switch f.Type {
		case "long", "integer", "short", "byte", "double", "float", "half_float", "scaled_float", "date", "boolean":
			candidates = append(candidates, f.Path)
		}
	}
	if len(candidates) == 0 {
		return ""
	}
	sort.Strings(candidates)
	return candidates[0]
}

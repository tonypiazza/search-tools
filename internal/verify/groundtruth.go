// Package verify compares a source and target cluster after a replay, using the ground-truth log
// cluster-simulate wrote, to check that IDs the source generated were preserved on the target.
package verify

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"

	"github.com/aiven/cluster-assess/internal/workload"
)

// Expectations is what the ground-truth log says one index or data stream should contain after the run.
type Expectations struct {
	Index      string
	DataStream string // Data stream the run also wrote to, from the header

	Live      map[string]*Doc // _ids written and acknowledged, not deleted since
	Deleted   map[string]bool // _ids deleted with an acknowledged request or bulk line
	Uncertain map[string]bool // _ids with an update or delete that got no response or a 5xx, so its effect is unknown

	// Docs are identified across clusters by sim_doc_seq, which survives a change of _id.
	SeqOf      map[string]int64 // sim_doc_seq of each _id written and acknowledged
	Filtered   map[int64]bool   // Written under filter_path: indexed, but the client never learned the _id
	Unanswered map[int64]bool   // In a write that got no response or a 5xx: the source may or may not have it

	Predicted Predicted
}

// Doc is the expected state of one written document.
type Doc struct {
	UpdatedCreatedAt string // created_at set by the last acknowledged update; empty if never updated
}

// Predicted holds the replayer counter totals the ground truth predicts.
type Predicted struct {
	Requests    map[string]int // replaySourceGeneratedIdRequests by sourceGeneratedIdOutcome
	Items       map[string]int // replaySourceGeneratedIdBulkItems by sourceGeneratedIdBulkItemOutcome
	Unpredicted int            // Selected requests that got no response, so no outcome is predicted
	Unselected  int            // Requests the replayer doesn't select
	ByKind      map[string]int // Requests sent, by kind
	NoResponse  int            // Requests of any kind that got no response
}

// LoadGroundTruth reads a ground-truth log, keeping the docs written to index ("" for the write
// index named in the header). Predicted counter totals cover every request. Entries are processed
// in file order, which puts every write before its update or delete: a follow-up is only scheduled
// after the write's entry is recorded.
func LoadGroundTruth(r io.Reader, index string) (*Expectations, error) {
	exp := &Expectations{
		Live:       map[string]*Doc{},
		Deleted:    map[string]bool{},
		Uncertain:  map[string]bool{},
		SeqOf:      map[string]int64{},
		Filtered:   map[int64]bool{},
		Unanswered: map[int64]bool{},
		Predicted:  Predicted{Requests: map[string]int{}, Items: map[string]int{}, ByKind: map[string]int{}},
	}
	header := ""
	sawIndexField := false
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 1<<20), 1<<30)
	for n := 1; sc.Scan(); n++ {
		var e workload.GroundTruthEntry
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			return nil, fmt.Errorf("ground truth line %d: %w", n, err)
		}
		if e.Kind == workload.KindHeader {
			header, exp.DataStream = e.Index, e.DataStream
			if index == "" {
				index = e.Index
			}
			exp.Index = index
			continue
		}
		if e.Index != "" {
			sawIndexField = true
		}
		for _, l := range e.Lines {
			if l.Index != "" {
				sawIndexField = true
			}
		}
		// A log written before entries named their index wrote only to one index, which --index
		// may rename (an alias, or an index restored under another name).
		legacy := header
		if index != header && index != exp.DataStream {
			legacy = index
		}
		exp.add(e, legacy)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("reading ground truth: %w", err)
	}
	if exp.Index == "" {
		return nil, fmt.Errorf("ground truth has no header line with the index")
	}
	if exp.Index != header && exp.Index != exp.DataStream && sawIndexField {
		names := header
		if exp.DataStream != "" {
			names += " and data stream " + exp.DataStream
		}
		return nil, fmt.Errorf("--index %s was not written by this run, which wrote to %s", exp.Index, names)
	}
	if len(exp.Live) == 0 && len(exp.Deleted) == 0 && len(exp.Filtered) == 0 && len(exp.Uncertain) == 0 && len(exp.Unanswered) == 0 {
		return nil, fmt.Errorf("ground truth has no writes to %s to verify", exp.Index)
	}
	return exp, nil
}

// add records one entry. Entries and lines without an index field count as written to legacy.
func (exp *Expectations) add(e workload.GroundTruthEntry, legacy string) {
	p := &exp.Predicted
	p.ByKind[e.Kind]++
	if e.Status == 0 {
		p.NoResponse++
	}
	switch {
	case !e.Selected:
		p.Unselected++
	case e.ExpectedOutcome == nil:
		p.Unpredicted++
	default:
		p.Requests[*e.ExpectedOutcome]++
		for k, v := range e.PredictedItems {
			p.Items[k] += v
		}
	}

	inIndex := func(name string) bool {
		if name == "" {
			name = legacy
		}
		return name == exp.Index
	}
	ok := e.Status >= 200 && e.Status < 300
	// No response, or a 5xx: the source may still have applied the request.
	unknown := e.Status == 0 || e.Status >= 500
	if e.Kind != workload.KindBulk && !inIndex(e.Index) {
		return
	}
	switch e.Kind {
	case workload.KindSingle:
		switch {
		case ok && e.ReturnedID != "":
			exp.written(e.ReturnedID, e.DocSeq)
		case unknown && e.DocSeq != 0:
			exp.Unanswered[e.DocSeq] = true
		}
	case workload.KindBulk:
		if e.Status != 200 {
			if unknown {
				for _, l := range e.Lines {
					if inIndex(l.Index) {
						exp.unknownLine(l)
					}
				}
			}
			return
		}
		for _, l := range e.Lines {
			if !inIndex(l.Index) {
				continue
			}
			if l.ItemStatus < 200 || l.ItemStatus >= 300 {
				if l.ItemStatus == 0 || l.ItemStatus >= 500 {
					exp.unknownLine(l)
				}
				continue
			}
			switch l.Op {
			case "index", "create":
				switch {
				case l.ID != "":
					exp.written(l.ID, l.DocSeq)
				case l.ReturnedID != nil && *l.ReturnedID != "":
					exp.written(*l.ReturnedID, l.DocSeq)
				case l.DocSeq != 0:
					exp.Filtered[l.DocSeq] = true
				}
			case "update":
				exp.updated(l.ID, l.UpdateDoc)
			case "delete":
				exp.deleted(l.ID)
			}
		}
	case workload.KindUpdate:
		switch {
		case ok:
			exp.updated(e.TargetID, e.UpdateDoc)
		case unknown:
			exp.Uncertain[e.TargetID] = true
		}
	case workload.KindDelete:
		switch {
		case ok:
			exp.deleted(e.TargetID)
		case unknown:
			exp.Uncertain[e.TargetID] = true
		}
	}
}

// unknownLine records a bulk line whose effect on the source is unknown.
func (exp *Expectations) unknownLine(l workload.BulkLine) {
	switch l.Op {
	case "index", "create":
		if l.DocSeq != 0 {
			exp.Unanswered[l.DocSeq] = true
		}
	case "update", "delete":
		exp.Uncertain[l.ID] = true
	}
}

func (exp *Expectations) written(id string, seq int64) {
	exp.Live[id] = &Doc{}
	delete(exp.Deleted, id)
	if seq != 0 {
		exp.SeqOf[id] = seq
	}
}

func (exp *Expectations) updated(id string, doc map[string]interface{}) {
	d, ok := exp.Live[id]
	if !ok {
		return
	}
	if v, ok := doc["created_at"].(string); ok {
		d.UpdatedCreatedAt = v
	}
}

func (exp *Expectations) deleted(id string) {
	delete(exp.Live, id)
	exp.Deleted[id] = true
}

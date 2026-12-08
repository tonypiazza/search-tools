package verify

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/aiven/cluster-assess/internal/workload"
)

// DocInfo is what verify keeps of one document's _source.
type DocInfo struct {
	Hash      string // workload.HashSource of the _source
	CreatedAt string
	Seq       int64 // sim_doc_seq; 0 if absent
}

// Loc is where a doc lives: its concrete index (a backing index, for a data stream) and routing.
type Loc struct {
	Index   string
	Routing string
}

// Cluster is the read access verify needs to one cluster.
type Cluster interface {
	// IDs returns the location of every _id in the index or data stream.
	IDs(ctx context.Context, index string) (map[string]Loc, error)
	// Docs returns a digest of the _source of each doc, in the given order. A doc that isn't found is an error.
	Docs(ctx context.Context, ids []string, locs map[string]Loc) (map[string]DocInfo, error)
}

// Digest summarizes a raw _source.
func Digest(src []byte) (DocInfo, error) {
	h, err := workload.HashSource(src)
	if err != nil {
		return DocInfo{}, err
	}
	var doc struct {
		CreatedAt string      `json:"created_at"`
		Seq       json.Number `json:"sim_doc_seq"`
	}
	dec := json.NewDecoder(bytes.NewReader(src))
	dec.UseNumber()
	dec.Decode(&doc)
	seq, _ := doc.Seq.Int64()
	return DocInfo{Hash: h, CreatedAt: doc.CreatedAt, Seq: seq}, nil
}

// maxSamples is how many example _ids each failing category reports.
const maxSamples = 5

// Category is one line of the report. A failure category fails the verification when its count
// exceeds Limit; the rest are informational.
type Category struct {
	Name    string
	Count   int
	Failure bool
	Limit   int
	Note    string
	Samples []string
}

func (c *Category) failed() bool { return c.Failure && c.Count > c.Limit }

func (c *Category) add(id string) {
	c.Count++
	if len(c.Samples) < maxSamples {
		c.Samples = append(c.Samples, id)
	}
}

// Report is the outcome of a verification.
type Report struct {
	Index      string
	SourceDocs int
	TargetDocs int
	Categories []*Category
	Predicted  Predicted
}

// Passed reports whether no failure category exceeds its limit.
func (r *Report) Passed() bool {
	for _, c := range r.Categories {
		if c.failed() {
			return false
		}
	}
	return true
}

// Options tune a verification.
type Options struct {
	// AllowUnpreserved is how many docs may be on the target under a different _id than on the
	// source. Set it to the replayer's SOURCE_RESPONSE_UNAVAILABLE count: without the source
	// response, the replayer can't preserve the _id.
	AllowUnpreserved int
}

// Verify compares source and target against the expectations. Docs are paired across clusters
// by _id, or by sim_doc_seq when the _id differs.
func Verify(ctx context.Context, exp *Expectations, source, target Cluster, opts Options) (*Report, error) {
	index := exp.Index
	srcIDs, err := source.IDs(ctx, index)
	if err != nil {
		return nil, fmt.Errorf("source: %w", err)
	}
	tgtIDs, err := target.IDs(ctx, index)
	if err != nil {
		return nil, fmt.Errorf("target: %w", err)
	}

	r := &Report{Index: index, SourceDocs: len(srcIDs), TargetDocs: len(tgtIDs), Predicted: exp.Predicted}
	newCat := func(c *Category) *Category {
		r.Categories = append(r.Categories, c)
		return c
	}
	matched := newCat(&Category{Name: "Written docs matching on both", Note: "same _id and _source"})
	updatedOK := newCat(&Category{Name: "  of which updated on both"})
	mismatch := newCat(&Category{Name: "Written docs with different _source", Failure: true, Note: "update or write not applied the same on both"})
	updateMissing := newCat(&Category{Name: "Updated docs without the update on source", Failure: true})
	missingSource := newCat(&Category{Name: "Written docs missing on source", Failure: true})
	notPreserved := newCat(&Category{Name: "Docs on target under a different _id", Failure: true, Limit: opts.AllowUnpreserved,
		Note: fmt.Sprintf("_id not preserved (allowed: %d, --allow-unpreserved); compare with the replayer's SOURCE_RESPONSE_UNAVAILABLE count", opts.AllowUnpreserved)})
	notPreservedDiff := newCat(&Category{Name: "  of which with different _source", Note: "a later update or delete by _id could not apply on the target"})
	missingTarget := newCat(&Category{Name: "Written docs missing on target", Failure: true})
	deletedSource := newCat(&Category{Name: "Deleted docs present on source", Failure: true})
	deletedTarget := newCat(&Category{Name: "Deleted docs present on target", Failure: true})
	filtered := newCat(&Category{Name: "filter_path docs with a different _id on target"})
	uncertain := newCat(&Category{Name: "Docs with an unanswered update or delete (not checked)"})
	untracked := newCat(&Category{Name: "Docs on both not written by this run (not checked)", Note: "pre-existing, or written by an unanswered request"})
	onlySource := newCat(&Category{Name: "Unexpected docs only on source", Failure: true})
	onlyTarget := newCat(&Category{Name: "Unexpected docs only on target", Failure: true})
	routingDiff := newCat(&Category{Name: "Docs with different routing on target", Failure: true, Note: "the replay dropped or changed routing"})
	streamDiff := newCat(&Category{Name: "Docs in a data stream on only one side", Failure: true,
		Note: "a data stream on one cluster is a plain index on the other (was the index template migrated?)"})

	// checkLoc compares where a source doc and its target copy live. Neither shows in _source.
	checkLoc := func(srcID, tgtID string) {
		s, t := srcIDs[srcID], tgtIDs[tgtID]
		if s.Routing != t.Routing {
			routingDiff.add(srcID)
		}
		if isBackingIndex(s.Index) != isBackingIndex(t.Index) {
			streamDiff.add(srcID)
		}
	}

	var tracked []string
	for id := range exp.Live {
		if !exp.Uncertain[id] {
			tracked = append(tracked, id)
		}
	}
	sort.Strings(tracked)
	srcOnly, tgtOnly := difference(srcIDs, tgtIDs), difference(tgtIDs, srcIDs)

	srcDocs, err := source.Docs(ctx, present(append(append([]string(nil), tracked...), srcOnly...), srcIDs), srcIDs)
	if err != nil {
		return nil, fmt.Errorf("source: %w", err)
	}
	tgtDocs, err := target.Docs(ctx, present(append(append([]string(nil), tracked...), tgtOnly...), tgtIDs), tgtIDs)
	if err != nil {
		return nil, fmt.Errorf("target: %w", err)
	}

	// Target-only docs by sim_doc_seq, waiting to be paired with a source doc.
	tgtOnlyBySeq := map[int64][]string{}
	for _, id := range tgtOnly {
		if seq := tgtDocs[id].Seq; seq != 0 {
			tgtOnlyBySeq[seq] = append(tgtOnlyBySeq[seq], id)
		}
	}
	claim := func(seq int64) (string, bool) {
		ids := tgtOnlyBySeq[seq]
		if seq == 0 || len(ids) == 0 {
			return "", false
		}
		tgtOnlyBySeq[seq] = ids[1:]
		return ids[0], true
	}
	claimed := map[string]bool{}

	isTracked := map[string]bool{}
	for _, id := range tracked {
		isTracked[id] = true
		_, onSrc := srcIDs[id]
		_, onTgt := tgtIDs[id]
		switch {
		case !onSrc:
			missingSource.add(id)
		case !onTgt:
			if tid, ok := claim(srcDocs[id].Seq); ok {
				claimed[tid] = true
				checkLoc(id, tid)
				notPreserved.add(id)
				if tgtDocs[tid].Hash != srcDocs[id].Hash {
					notPreservedDiff.add(id)
				}
			} else {
				missingTarget.add(id)
			}
		case srcDocs[id].Hash != tgtDocs[id].Hash:
			mismatch.add(id)
		default:
			matched.add(id)
			if want := exp.Live[id].UpdatedCreatedAt; want != "" {
				if srcDocs[id].CreatedAt == want {
					updatedOK.add(id)
				} else {
					updateMissing.add(id)
				}
			}
		}
	}

	for id := range exp.Deleted {
		if exp.Uncertain[id] {
			continue
		}
		if _, ok := srcIDs[id]; ok {
			deletedSource.add(id)
		}
		if _, ok := tgtIDs[id]; ok {
			deletedTarget.add(id)
		}
		// Deleted on the source by _id, but the target copy has another _id, so the replayed delete missed it.
		if tid, ok := claim(exp.SeqOf[id]); ok {
			claimed[tid] = true
			notPreserved.add(id)
			notPreservedDiff.add(id)
		}
	}
	for id := range exp.Uncertain {
		uncertain.add(id)
	}

	// Source-only docs this run didn't track: filter_path writes and writes that got no answer,
	// if the target has the same doc under another _id.
	for _, id := range srcOnly {
		if isTracked[id] || exp.Deleted[id] || exp.Uncertain[id] {
			continue
		}
		seq := srcDocs[id].Seq
		if exp.Filtered[seq] || exp.Unanswered[seq] {
			if tid, ok := claim(seq); ok {
				claimed[tid] = true
				checkLoc(id, tid)
				if exp.Filtered[seq] {
					filtered.add(id)
				} else {
					notPreserved.add(id)
				}
				continue
			}
		}
		onlySource.add(id)
	}
	for _, id := range tgtOnly {
		if !claimed[id] && !exp.Deleted[id] && !exp.Uncertain[id] {
			onlyTarget.add(id)
		}
	}
	for id := range srcIDs {
		if _, ok := tgtIDs[id]; !ok {
			continue
		}
		checkLoc(id, id)
		if !isTracked[id] && !exp.Uncertain[id] {
			untracked.add(id)
		}
	}
	filtered.Note = fmt.Sprintf("expected: the client never learned the _id (%d filter_path docs written; any not listed here kept the same _id)", len(exp.Filtered))

	for _, c := range r.Categories {
		sort.Strings(c.Samples)
	}
	return r, nil
}

// isBackingIndex reports whether index is a data stream's backing index (Elasticsearch and OpenSearch name them .ds-<stream>-<generation>).
func isBackingIndex(index string) bool { return strings.HasPrefix(index, ".ds-") }

// difference returns the ids in a that are not in b, sorted.
func difference(a, b map[string]Loc) []string {
	var out []string
	for id := range a {
		if _, ok := b[id]; !ok {
			out = append(out, id)
		}
	}
	sort.Strings(out)
	return out
}

func present(ids []string, in map[string]Loc) []string {
	var out []string
	for _, id := range ids {
		if _, ok := in[id]; ok {
			out = append(out, id)
		}
	}
	return out
}

// Print writes the report as a per-category summary.
func (r *Report) Print(w io.Writer) {
	line := strings.Repeat("═", 72)
	fmt.Fprintln(w, line)
	fmt.Fprintf(w, "  Verification of %s (source %d docs, target %d docs)\n", r.Index, r.SourceDocs, r.TargetDocs)
	fmt.Fprintln(w, line)
	for _, c := range r.Categories {
		status := "    "
		if c.Failure {
			status = "ok  "
			if c.failed() {
				status = "FAIL"
			}
		}
		fmt.Fprintf(w, "  %s %-58s %8d\n", status, c.Name, c.Count)
		if c.Note != "" && c.Count > 0 {
			fmt.Fprintf(w, "         %s\n", c.Note)
		}
		if c.Failure && c.Count > 0 {
			fmt.Fprintf(w, "         e.g. %s\n", strings.Join(c.Samples, ", "))
		}
	}

	p := r.Predicted
	fmt.Fprintln(w, line)
	fmt.Fprintln(w, "  Predicted replayer counters (compare with the replayer's metrics)")
	fmt.Fprintln(w, "  replaySourceGeneratedIdRequests by sourceGeneratedIdOutcome:")
	printCounts(w, p.Requests, []string{workload.OutcomeRewritten, workload.OutcomeNothingToRewrite, workload.OutcomeSourceStatusNotOK,
		workload.OutcomeNoIDInResponse, workload.OutcomeItemCountMismatch, workload.OutcomeParseError})
	fmt.Fprintf(w, "    %-30s %8s  (not predictable: depends on capture timing)\n", workload.OutcomeResponseUnavailable, "-")
	fmt.Fprintln(w, "  replaySourceGeneratedIdBulkItems by sourceGeneratedIdBulkItemOutcome:")
	printCounts(w, p.Items, []string{workload.ItemIDAdded, workload.ItemHadID, workload.ItemNotIndexOrCreate,
		workload.ItemSourceItemFailed, workload.ItemNoIDInItem})
	fmt.Fprintf(w, "  Selected requests with no response (no outcome predicted): %d\n", p.Unpredicted)
	fmt.Fprintf(w, "  Requests not selected by the replayer: %d\n", p.Unselected)
	var kinds []string
	for k := range p.ByKind {
		kinds = append(kinds, fmt.Sprintf("%s=%d", k, p.ByKind[k]))
	}
	sort.Strings(kinds)
	fmt.Fprintf(w, "  Requests sent: %s (no response: %d)\n", strings.Join(kinds, " "), p.NoResponse)
	fmt.Fprintln(w, line)
	if r.Passed() {
		fmt.Fprintln(w, "  PASS")
	} else {
		fmt.Fprintln(w, "  FAIL: unexpected differences")
	}
	fmt.Fprintln(w, line)
}

func printCounts(w io.Writer, counts map[string]int, order []string) {
	for _, k := range order {
		fmt.Fprintf(w, "    %-30s %8d\n", k, counts[k])
	}
}

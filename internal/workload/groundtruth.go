package workload

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Request kinds in the ground-truth log.
const (
	KindHeader = "header"
	KindSingle = "single"
	KindBulk   = "bulk"
	KindUpdate = "update"
	KindDelete = "delete"
	KindRead   = "read"
)

// Request outcomes of the Migration Assistant replayer's source-generated-ID preparer
// (metric replaySourceGeneratedIdRequests, attribute sourceGeneratedIdOutcome).
// SOURCE_RESPONSE_UNAVAILABLE depends on capture timing, so it is never predicted.
const (
	OutcomeRewritten           = "REWRITTEN"
	OutcomeSourceStatusNotOK   = "SOURCE_STATUS_NOT_OK"
	OutcomeNoIDInResponse      = "NO_ID_IN_RESPONSE"
	OutcomeItemCountMismatch   = "ITEM_COUNT_MISMATCH"
	OutcomeNothingToRewrite    = "NOTHING_TO_REWRITE"
	OutcomeParseError          = "PARSE_ERROR"
	OutcomeResponseUnavailable = "SOURCE_RESPONSE_UNAVAILABLE"
)

// Bulk item outcomes (metric replaySourceGeneratedIdBulkItems, attribute sourceGeneratedIdBulkItemOutcome).
const (
	ItemIDAdded          = "ID_ADDED"
	ItemHadID            = "HAD_ID"
	ItemNotIndexOrCreate = "NOT_INDEX_OR_CREATE"
	ItemSourceItemFailed = "SOURCE_ITEM_FAILED"
	ItemNoIDInItem       = "NO_ID_IN_ITEM"
)

// The replayer reads at most this much of a single-write source response; a longer body fails to parse.
const maxSingleWriteResponseBytes = 1 << 20

// GroundTruthEntry is one line of the ground-truth log: a header, or one HTTP request sent.
type GroundTruthEntry struct {
	Seq    int64  `json:"seq"`
	TS     string `json:"ts"` // Send time
	Kind   string `json:"kind"`
	Method string `json:"method,omitempty"`
	Path   string `json:"path,omitempty"` // With query string
	Status int    `json:"status"`         // 0 when no response was received
	Error  string `json:"error,omitempty"`

	Index           string `json:"index,omitempty"`            // Index or data stream written to; for the header, the write index
	ContentEncoding string `json:"content_encoding,omitempty"` // "gzip" for a compressed request body
	Connection      string `json:"connection,omitempty"`       // "close" when sent on a connection that isn't reused
	TypeConflict    bool   `json:"type_conflict,omitempty"`    // single: the doc has a value that conflicts with the mapping

	ReturnedID string                 `json:"returned_id,omitempty"` // single
	DocSeq     int64                  `json:"doc_seq,omitempty"`     // single: sim_doc_seq of the doc sent
	TargetID   string                 `json:"target_id,omitempty"`   // update, delete
	UpdateDoc  map[string]interface{} `json:"update_doc,omitempty"`  // update

	Lines          []BulkLine     `json:"lines,omitempty"`           // bulk
	PredictedItems map[string]int `json:"predicted_items,omitempty"` // bulk: count per item outcome the replayer will record

	Selected        bool    `json:"selected"`
	ExpectedOutcome *string `json:"expected_outcome"` // Null when not selected, or when no response was received

	// Header only
	StartedAt  string `json:"started_at,omitempty"`
	DataStream string `json:"data_stream,omitempty"`
}

// BulkLine describes one action line of a bulk request and its response item.
type BulkLine struct {
	Op           string                 `json:"op"`
	Index        string                 `json:"index,omitempty"`   // _index in the action line
	ID           string                 `json:"id,omitempty"`      // _id sent in the action line
	Routing      string                 `json:"routing,omitempty"` // routing in the action line
	TypeConflict bool                   `json:"type_conflict,omitempty"`
	HadID        bool                   `json:"had_id"`
	ItemStatus   int                    `json:"item_status"`       // 0 when the item or its status is missing
	ReturnedID   *string                `json:"returned_id"`       // Null when the response has no _id (filter_path)
	DocSeq       int64                  `json:"doc_seq,omitempty"` // index/create lines: sim_doc_seq of the doc sent, to match docs whose _id differs
	UpdateDoc    map[string]interface{} `json:"update_doc,omitempty"`
	Predicted    string                 `json:"predicted,omitempty"` // Item outcome, when the replayer counts items
}

// GroundTruth appends entries to a JSONL file. It is safe for concurrent use; a nil
// *GroundTruth records nothing.
type GroundTruth struct {
	mu  sync.Mutex
	f   *os.File
	w   *bufio.Writer
	seq atomic.Int64
}

// CreateGroundTruth creates the log at path and writes its header line. dataStream is the data
// stream the run also writes to, if any.
func CreateGroundTruth(path, index, dataStream string, start time.Time) (*GroundTruth, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("creating ground-truth log: %w", err)
	}
	g := &GroundTruth{f: f, w: bufio.NewWriter(f)}
	g.write(GroundTruthEntry{Kind: KindHeader, TS: start.UTC().Format(time.RFC3339Nano), Index: index, DataStream: dataStream, StartedAt: start.UTC().Format(time.RFC3339)})
	return g, nil
}

// NextSeq reserves the sequence number of a request about to be sent.
func (g *GroundTruth) NextSeq() int64 {
	if g == nil {
		return 0
	}
	return g.seq.Add(1)
}

// Record appends one entry.
func (g *GroundTruth) Record(e GroundTruthEntry) {
	if g == nil {
		return
	}
	g.write(e)
}

func (g *GroundTruth) write(e GroundTruthEntry) {
	line, _ := json.Marshal(e)
	g.mu.Lock()
	defer g.mu.Unlock()
	g.w.Write(line)
	g.w.WriteByte('\n')
}

// Close flushes and closes the log.
func (g *GroundTruth) Close() error {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.w.Flush(); err != nil {
		g.f.Close()
		return err
	}
	return g.f.Close()
}

// The replayer's selection patterns, applied to the path without its query. Index names can't
// start with '_', which excludes endpoints such as /_bulk from the single-write pattern.
var (
	singleWritePath = regexp.MustCompile(`^/[^/_][^/]*/_doc/?$`)
	bulkPath        = regexp.MustCompile(`^(/[^/_][^/]*)?/_bulk/?$`)
)

// IsSelected reports whether the replayer's source-generated-ID preparer selects the request.
// Matching is case-sensitive, as in the replayer.
func IsSelected(method, pathWithQuery string) bool {
	path, _, _ := strings.Cut(pathWithQuery, "?")
	switch {
	case method == "POST" && singleWritePath.MatchString(path):
		return true
	case (method == "POST" || method == "PUT") && bulkPath.MatchString(path):
		return true
	}
	return false
}

// PredictSingle returns the outcome the replayer records for a single write, and the _id the source returned.
func PredictSingle(status int, body []byte) (outcome, returnedID string) {
	if status != 200 && status != 201 {
		return OutcomeSourceStatusNotOK, ""
	}
	if len(body) > maxSingleWriteResponseBytes {
		return OutcomeParseError, ""
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return OutcomeNoIDInResponse, ""
	}
	var v interface{}
	if err := json.Unmarshal(body, &v); err != nil {
		return OutcomeParseError, ""
	}
	if m, ok := v.(map[string]interface{}); ok {
		if id, ok := m["_id"].(string); ok && id != "" {
			return OutcomeRewritten, id
		}
	}
	return OutcomeNoIDInResponse, ""
}

// PredictBulk fills in each line's item status, returned _id and predicted item outcome from the
// source response, and returns the request outcome. Items are matched to action lines by position.
func PredictBulk(status int, body []byte, lines []BulkLine) string {
	if status != 200 {
		return OutcomeSourceStatusNotOK
	}
	var resp map[string]json.RawMessage
	if err := json.Unmarshal(body, &resp); err != nil {
		return OutcomeParseError
	}
	var items []json.RawMessage
	if raw, ok := resp["items"]; !ok || json.Unmarshal(raw, &items) != nil {
		return OutcomeItemCountMismatch
	}
	if len(items) != len(lines) {
		return OutcomeItemCountMismatch
	}

	added := 0
	for i := range lines {
		l := &lines[i]
		result := itemResult(items[i], l.Op)
		if result != nil {
			l.ItemStatus = statusOf(result)
			if id, ok := result["_id"].(string); ok {
				l.ReturnedID = &id
			}
		}
		l.Predicted = predictItem(*l, result)
		if l.Predicted == ItemIDAdded {
			added++
		}
	}
	if added > 0 {
		return OutcomeRewritten
	}
	return OutcomeNothingToRewrite
}

// predictItem follows the replayer's check order: the op, then an _id already on the line, then the item.
func predictItem(l BulkLine, result map[string]interface{}) string {
	if l.Op != "index" && l.Op != "create" {
		return ItemNotIndexOrCreate
	}
	if l.HadID {
		return ItemHadID
	}
	// A missing status counts as 500.
	if result == nil || l.ItemStatus == 0 || l.ItemStatus >= 300 {
		return ItemSourceItemFailed
	}
	if l.ReturnedID == nil || *l.ReturnedID == "" {
		return ItemNoIDInItem
	}
	return ItemIDAdded
}

func itemResult(raw json.RawMessage, op string) map[string]interface{} {
	var item map[string]map[string]interface{}
	if json.Unmarshal(raw, &item) != nil {
		return nil
	}
	return item[op]
}

func statusOf(result map[string]interface{}) int {
	if s, ok := result["status"].(float64); ok {
		return int(s)
	}
	return 0
}

// CountItems tallies the predicted item outcomes of lines.
func CountItems(lines []BulkLine) map[string]int {
	counts := map[string]int{}
	for _, l := range lines {
		if l.Predicted != "" {
			counts[l.Predicted]++
		}
	}
	return counts
}

// HashSource returns a hash of a JSON document that is independent of key order and whitespace,
// so a document sent by the client and the _source a cluster returns for it hash the same.
func HashSource(doc []byte) (string, error) {
	dec := json.NewDecoder(bytes.NewReader(doc))
	dec.UseNumber()
	var v interface{}
	if err := dec.Decode(&v); err != nil {
		return "", err
	}
	canonical, err := json.Marshal(v) // Sorts map keys; json.Number keeps the original digits
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:]), nil
}

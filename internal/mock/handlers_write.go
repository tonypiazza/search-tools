package mock

import (
	"bufio"
	"math"
	"net/http"
	"strconv"
)

// handleBulk counts items by pairing NDJSON lines as action+document. It
// assumes 2 lines per item (index/create/update); a delete action (1 line,
// no document) would desync this counter. cluster-ingest only emits index
// actions, so this is sufficient for the mock. The model is NOT mutated
// (callers read only .errors and .items[].index.status). HTTP status is
// always 200 — per-item status conveys success/failure.
func (c *Cluster) handleBulk(w http.ResponseWriter, r *http.Request) {
	actionLines := 0
	scanner := bufio.NewScanner(r.Body)
	// Raise the token limit above bufio's 64KB default; a single bulk line can be large.
	scanner.Buffer(make([]byte, 1024*1024), 16*1024*1024)
	isAction := true
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		if isAction {
			actionLines++
			isAction = false // next non-empty line is the doc
		} else {
			isAction = true
		}
	}

	rejectEvery := 0
	if c.BulkRejectionRate > 0 {
		rejectEvery = int(math.Round(1 / c.BulkRejectionRate))
		// round(1/rate) is >=1 for rate in (0,1]; clamp only guards nonsensical
		// rate>1 (e.g. 1.5 -> round(0.67)=1), keeping it at every-item not 0.
		if rejectEvery < 1 {
			rejectEvery = 1
		}
	}

	anyError := false
	items := make([]map[string]interface{}, 0, actionLines)
	for i := 0; i < actionLines; i++ {
		// Deterministic rejection: every Nth item trips the breaker.
		if rejectEvery > 0 && (i+1)%rejectEvery == 0 {
			anyError = true
			items = append(items, map[string]interface{}{
				"index": map[string]interface{}{
					"_index": "mock",
					"status": 429,
					"error": map[string]interface{}{
						"type":         "circuit_breaking_exception",
						"reason":       "[parent] Data too large, data for [<http_request>] would exceed the configured limit",
						"bytes_wanted": 1073741824,
						"bytes_limit":  1000000000,
						"durability":   "TRANSIENT",
					},
				},
			})
			continue
		}
		items = append(items, map[string]interface{}{
			"index": map[string]interface{}{
				"_index":  "mock",
				"status":  201,
				"result":  "created",
				"_id":     strconv.Itoa(i),
				"_shards": map[string]interface{}{"total": 2, "successful": 1, "failed": 0},
			},
		})
	}
	writeJSON(w, map[string]interface{}{"errors": anyError, "took": 1, "items": items})
}

// handleSearch returns a small synthetic hit set sized to the index doc count.
func (c *Cluster) handleSearch(w http.ResponseWriter, r *http.Request) {
	idx, ok := c.resolveIndex(w, r)
	if !ok {
		return
	}
	hits := []map[string]interface{}{
		{
			"_index":  idx.Name,
			"_id":     "sample-1",
			"_source": map[string]interface{}{"@timestamp": "2026-01-01T00:00:00Z", "message": "sample"},
		},
	}
	writeJSON(w, map[string]interface{}{
		"took":      1,
		"timed_out": false,
		"hits": map[string]interface{}{
			"total": map[string]interface{}{"value": idx.Docs, "relation": "eq"},
			"hits":  hits,
		},
	})
}

// handlePutOK accepts PUTs (template/settings) and acknowledges them.
func handlePutOK(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, map[string]interface{}{"acknowledged": true})
}

// handleAllReplicas serves GET /_all/_settings/index.number_of_replicas.
func (c *Cluster) handleAllReplicas(w http.ResponseWriter, r *http.Request) {
	out := map[string]interface{}{}
	for _, idx := range c.Indices {
		out[idx.Name] = map[string]interface{}{
			"settings": map[string]interface{}{
				"index": map[string]interface{}{
					"number_of_replicas": strconv.Itoa(idx.Replicas),
				},
			},
		}
	}
	writeJSON(w, out)
}

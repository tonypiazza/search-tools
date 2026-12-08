// Package fakees is an in-memory document store that speaks enough of the Elasticsearch API for
// tests of cluster-simulate's writes and cluster-verify's reads: bulk (with filter_path), single
// writes, update and delete by ID, refresh, scroll of _ids, and _mget. It models the behaviour
// those tools depend on: data streams with a backing index (create only, no custom routing),
// routing that _mget must match, gzip
// request bodies, and rejection of docs carrying ConflictValue.
package fakees

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
)

// ConflictValue in any top-level field makes a write fail with 400, like a mapping type conflict.
const ConflictValue = "sim-type-conflict"

type doc struct {
	index   string // Concrete index: the backing index for a data stream
	routing string
	source  json.RawMessage
}

// Server is the store. Docs are keyed by _id, which the tests keep unique across indices.
type Server struct {
	mu          sync.Mutex
	docs        map[string]doc
	nextID      int
	dataStreams map[string]bool

	// Requests records "METHOD path?query" for every request, in arrival order.
	Requests []string
	// Headers records each request's headers, in the same order.
	Headers []http.Header
	// Filtered holds the _ids generated for bulk writes whose response hid the _id (filter_path).
	Filtered []string
}

// New returns an empty store.
func New() *Server {
	return &Server{docs: map[string]doc{}, dataStreams: map[string]bool{}}
}

// AddDataStream makes name a data stream: writes must be creates, and docs go to its backing index.
func (s *Server) AddDataStream(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dataStreams[name] = true
}

// BackingIndex is the concrete index of a data stream's docs.
func BackingIndex(dataStream string) string { return ".ds-" + dataStream + "-000001" }

func (s *Server) concrete(index string) string {
	if s.dataStreams[index] {
		return BackingIndex(index)
	}
	return index
}

// Put stores a document directly in index "idx".
func (s *Server) Put(id string, source string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d := s.docs[id]
	if d.index == "" {
		d.index = "idx"
	}
	d.source = json.RawMessage(source)
	s.docs[id] = d
}

// Remove deletes a document directly.
func (s *Server) Remove(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.docs, id)
}

// Rename moves a document to a new _id, as a replay that didn't preserve the source _id would.
func (s *Server) Rename(id, newID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.docs[newID] = s.docs[id]
	delete(s.docs, id)
}

// Clone returns a copy of the store's documents and data streams.
func (s *Server) Clone() *Server {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := New()
	for id, d := range s.docs {
		c.docs[id] = d
	}
	for ds := range s.dataStreams {
		c.dataStreams[ds] = true
	}
	c.nextID = s.nextID
	return c
}

// Doc returns a stored document's _source.
func (s *Server) Doc(id string) (json.RawMessage, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, ok := s.docs[id]
	return d.source, ok
}

// Routing returns the routing a document was stored with.
func (s *Server) Routing(id string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.docs[id].routing
}

func (s *Server) generateID() string {
	s.nextID++
	return fmt.Sprintf("gen%06d", s.nextID)
}

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func conflicts(source []byte) bool {
	var m map[string]interface{}
	json.Unmarshal(source, &m)
	for _, v := range m {
		if v == ConflictValue {
			return true
		}
	}
	return false
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	if r.Header.Get("Content-Encoding") == "gzip" {
		zr, err := gzip.NewReader(bytes.NewReader(body))
		if err != nil {
			writeJSON(w, 400, map[string]interface{}{"error": "bad gzip body"})
			return
		}
		body, _ = io.ReadAll(zr)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	req := r.Method + " " + r.URL.Path
	if r.URL.RawQuery != "" {
		req += "?" + r.URL.RawQuery
	}
	s.Requests = append(s.Requests, req)
	s.Headers = append(s.Headers, r.Header.Clone())

	q := r.URL.Query()
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	switch {
	case r.URL.Path == "/_bulk" && r.Method == http.MethodPost:
		s.bulk(w, body, q.Get("filter_path") != "")
	case r.URL.Path == "/_mget":
		s.mget(w, body)
	case len(parts) == 2 && parts[1] == "_doc" && r.Method == http.MethodPost:
		status, id := s.write(parts[0], "", "create", q.Get("routing"), body, q.Get("op_type"))
		if status >= 300 {
			writeJSON(w, status, map[string]interface{}{"error": map[string]string{"type": "mapper_parsing_exception"}, "status": status})
			return
		}
		writeJSON(w, status, map[string]interface{}{"_index": s.concrete(parts[0]), "_id": id, "result": "created"})
	case len(parts) == 3 && parts[1] == "_update" && r.Method == http.MethodPost:
		status := s.update(parts[0], parts[2], q.Get("routing"), body)
		writeJSON(w, status, map[string]interface{}{"_id": parts[2], "status": status})
	case len(parts) == 3 && parts[1] == "_doc" && r.Method == http.MethodDelete:
		status := s.remove(parts[0], parts[2], q.Get("routing"))
		writeJSON(w, status, map[string]interface{}{"_id": parts[2], "status": status})
	case len(parts) == 2 && parts[1] == "_refresh":
		writeJSON(w, 200, map[string]interface{}{})
	case len(parts) == 2 && parts[1] == "_search" && q.Get("scroll") != "":
		s.scrollFirst(w, parts[0])
	case len(parts) == 2 && parts[1] == "_search":
		writeJSON(w, 200, map[string]interface{}{"hits": map[string]interface{}{"hits": []interface{}{}}})
	case r.URL.Path == "/_search/scroll" && r.Method == http.MethodPost:
		writeJSON(w, 200, map[string]interface{}{"_scroll_id": "s1"})
	case r.URL.Path == "/_search/scroll" && r.Method == http.MethodDelete:
		writeJSON(w, 200, map[string]interface{}{"succeeded": true})
	case len(parts) == 2 && parts[0] == "_data_stream":
		if !s.dataStreams[parts[1]] {
			writeJSON(w, 404, map[string]interface{}{"error": "index_not_found_exception"})
			return
		}
		writeJSON(w, 200, map[string]interface{}{"data_streams": []map[string]string{{"name": parts[1]}}})
	default:
		writeJSON(w, 404, map[string]interface{}{"error": "no handler for " + req})
	}
}

// write stores a doc and returns the status and _id. op is the bulk action, or "create" for a
// single write, whose op_type query parameter is opType.
func (s *Server) write(index, id, op, routing string, source []byte, opType string) (int, string) {
	if s.dataStreams[index] && (op == "index" || opType == "index" || routing != "") {
		return 400, ""
	}
	if conflicts(source) {
		return 400, ""
	}
	if id == "" {
		id = s.generateID()
	} else if _, exists := s.docs[id]; exists && op == "create" {
		return 409, id
	}
	s.docs[id] = doc{index: s.concrete(index), routing: routing, source: source}
	return 201, id
}

// find returns the doc, if routing matches the routing it was stored with.
func (s *Server) find(index, id, routing string) (doc, bool) {
	d, ok := s.docs[id]
	if !ok || s.dataStreams[index] || d.routing != routing {
		return doc{}, false
	}
	return d, true
}

func (s *Server) update(index, id, routing string, body []byte) int {
	cur, ok := s.find(index, id, routing)
	if !ok {
		return 404
	}
	var partial struct {
		Doc map[string]interface{} `json:"doc"`
	}
	var m map[string]interface{}
	json.Unmarshal(body, &partial)
	json.Unmarshal(cur.source, &m)
	for k, v := range partial.Doc {
		m[k] = v
	}
	cur.source, _ = json.Marshal(m)
	s.docs[id] = cur
	return 200
}

func (s *Server) remove(index, id, routing string) int {
	if _, ok := s.find(index, id, routing); !ok {
		return 404
	}
	delete(s.docs, id)
	return 200
}

func (s *Server) bulk(w http.ResponseWriter, body []byte, filtered bool) {
	sc := bufio.NewScanner(bytes.NewReader(body))
	sc.Buffer(make([]byte, 0, 1<<20), 1<<26)
	var items []map[string]map[string]interface{}
	errors := false
	for sc.Scan() {
		if len(bytes.TrimSpace(sc.Bytes())) == 0 {
			continue
		}
		var action map[string]struct {
			Index   string `json:"_index"`
			ID      string `json:"_id"`
			Routing string `json:"routing"`
		}
		json.Unmarshal(sc.Bytes(), &action)
		for op, meta := range action {
			var src []byte
			if op != "delete" && sc.Scan() {
				src = append([]byte(nil), sc.Bytes()...)
			}
			id, status := meta.ID, 0
			switch op {
			case "index", "create":
				generated := id == ""
				status, id = s.write(meta.Index, id, op, meta.Routing, src, "")
				if generated && filtered && status == 201 {
					s.Filtered = append(s.Filtered, id)
				}
			case "update":
				status = s.update(meta.Index, id, meta.Routing, src)
			case "delete":
				status = s.remove(meta.Index, id, meta.Routing)
			}
			if status >= 300 {
				errors = true
			}
			result := map[string]interface{}{"status": status}
			if !filtered && id != "" {
				result["_id"] = id
			}
			items = append(items, map[string]map[string]interface{}{op: result})
		}
	}
	writeJSON(w, 200, map[string]interface{}{"errors": errors, "items": items})
}

// scrollFirst returns every _id in the index or data stream in one page; the next scroll call returns none.
func (s *Server) scrollFirst(w http.ResponseWriter, index string) {
	concrete := s.concrete(index)
	ids := make([]string, 0, len(s.docs))
	for id, d := range s.docs {
		if d.index == concrete {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	hits := make([]map[string]string, len(ids))
	for i, id := range ids {
		hits[i] = map[string]string{"_index": concrete, "_id": id}
		if r := s.docs[id].routing; r != "" {
			hits[i]["_routing"] = r
		}
	}
	writeJSON(w, 200, map[string]interface{}{"_scroll_id": "s1", "hits": map[string]interface{}{"hits": hits}})
}

// mget looks docs up by concrete index, _id and routing. A data stream name is not a concrete
// index, so a doc requested by it is not found.
func (s *Server) mget(w http.ResponseWriter, body []byte) {
	var req struct {
		Docs []struct {
			Index   string `json:"_index"`
			ID      string `json:"_id"`
			Routing string `json:"routing"`
		} `json:"docs"`
	}
	json.Unmarshal(body, &req)
	docs := make([]map[string]interface{}, len(req.Docs))
	for i, r := range req.Docs {
		d, ok := s.docs[r.ID]
		ok = ok && d.index == r.Index && d.routing == r.Routing
		docs[i] = map[string]interface{}{"_index": r.Index, "_id": r.ID, "found": ok}
		if ok {
			docs[i]["_source"] = d.source
		}
	}
	writeJSON(w, 200, map[string]interface{}{"docs": docs})
}

// SetRouting changes the routing a document is stored with, as a replay that dropped ?routing= would.
func (s *Server) SetRouting(id, routing string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d := s.docs[id]
	d.routing = routing
	s.docs[id] = d
}

// ConvertToIndex turns a data stream into a plain index of the same name, as when a replay
// auto-creates an index because the data stream's template is missing.
func (s *Server) ConvertToIndex(dataStream string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.dataStreams, dataStream)
	for id, d := range s.docs {
		if d.index == BackingIndex(dataStream) {
			d.index = dataStream
			s.docs[id] = d
		}
	}
}

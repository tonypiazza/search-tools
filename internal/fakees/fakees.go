// Package fakees is an in-memory document store that speaks enough of the Elasticsearch API for
// tests of cluster-simulate's writes and cluster-verify's reads: bulk (with filter_path), single
// writes, update and delete by ID, refresh, scroll of _ids, and _mget.
package fakees

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
)

// Server is a single-index-agnostic store: documents are keyed by _id only.
type Server struct {
	mu     sync.Mutex
	docs   map[string]json.RawMessage
	nextID int

	// Requests records "METHOD path?query" for every request, in arrival order.
	Requests []string
	// Filtered holds the _ids generated for bulk writes whose response hid the _id (filter_path).
	Filtered []string
}

// New returns an empty store.
func New() *Server {
	return &Server{docs: map[string]json.RawMessage{}}
}

// Put stores a document directly.
func (s *Server) Put(id string, source string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.docs[id] = json.RawMessage(source)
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

// Clone returns a copy of the store's documents.
func (s *Server) Clone() *Server {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := New()
	for id, d := range s.docs {
		c.docs[id] = d
	}
	c.nextID = s.nextID
	return c
}

// Doc returns a stored document.
func (s *Server) Doc(id string) (json.RawMessage, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, ok := s.docs[id]
	return d, ok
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

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	s.mu.Lock()
	defer s.mu.Unlock()
	req := r.Method + " " + r.URL.Path
	if r.URL.RawQuery != "" {
		req += "?" + r.URL.RawQuery
	}
	s.Requests = append(s.Requests, req)

	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	switch {
	case r.URL.Path == "/_bulk" && r.Method == http.MethodPost:
		s.bulk(w, body, r.URL.Query().Get("filter_path") != "")
	case len(parts) == 2 && parts[1] == "_doc" && r.Method == http.MethodPost:
		id := s.generateID()
		s.docs[id] = body
		writeJSON(w, 201, map[string]interface{}{"_index": parts[0], "_id": id, "result": "created"})
	case len(parts) == 3 && parts[1] == "_update" && r.Method == http.MethodPost:
		status := s.update(parts[2], body)
		writeJSON(w, status, map[string]interface{}{"_id": parts[2], "status": status})
	case len(parts) == 3 && parts[1] == "_doc" && r.Method == http.MethodDelete:
		status := s.remove(parts[2])
		writeJSON(w, status, map[string]interface{}{"_id": parts[2], "status": status})
	case len(parts) == 2 && parts[1] == "_refresh":
		writeJSON(w, 200, map[string]interface{}{})
	case len(parts) == 2 && parts[1] == "_search" && r.URL.Query().Get("scroll") != "":
		s.scrollFirst(w)
	case len(parts) == 2 && parts[1] == "_search":
		writeJSON(w, 200, map[string]interface{}{"hits": map[string]interface{}{"hits": []interface{}{}}})
	case r.URL.Path == "/_search/scroll" && r.Method == http.MethodPost:
		writeJSON(w, 200, map[string]interface{}{"_scroll_id": "s1"})
	case r.URL.Path == "/_search/scroll" && r.Method == http.MethodDelete:
		writeJSON(w, 200, map[string]interface{}{"succeeded": true})
	case len(parts) == 2 && parts[1] == "_mget":
		s.mget(w, body)
	default:
		writeJSON(w, 404, map[string]interface{}{"error": "no handler for " + req})
	}
}

func (s *Server) update(id string, body []byte) int {
	cur, ok := s.docs[id]
	if !ok {
		return 404
	}
	var partial struct {
		Doc map[string]interface{} `json:"doc"`
	}
	var doc map[string]interface{}
	json.Unmarshal(body, &partial)
	json.Unmarshal(cur, &doc)
	for k, v := range partial.Doc {
		doc[k] = v
	}
	s.docs[id], _ = json.Marshal(doc)
	return 200
}

func (s *Server) remove(id string) int {
	if _, ok := s.docs[id]; !ok {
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
			ID string `json:"_id"`
		}
		json.Unmarshal(sc.Bytes(), &action)
		for op, meta := range action {
			var doc []byte
			if op != "delete" && sc.Scan() {
				doc = append([]byte(nil), sc.Bytes()...)
			}
			id, status := meta.ID, 0
			switch op {
			case "index", "create":
				if id == "" {
					id = s.generateID()
					if filtered {
						s.Filtered = append(s.Filtered, id)
					}
				}
				if _, exists := s.docs[id]; exists && op == "create" {
					status = 409
				} else {
					s.docs[id], status = doc, 201
				}
			case "update":
				status = s.update(id, doc)
			case "delete":
				status = s.remove(id)
			}
			if status >= 300 {
				errors = true
			}
			result := map[string]interface{}{"status": status}
			if !filtered {
				result["_id"] = id
			}
			items = append(items, map[string]map[string]interface{}{op: result})
		}
	}
	writeJSON(w, 200, map[string]interface{}{"errors": errors, "items": items})
}

// scrollFirst returns every _id in one page; the next scroll call returns none.
func (s *Server) scrollFirst(w http.ResponseWriter) {
	ids := make([]string, 0, len(s.docs))
	for id := range s.docs {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	hits := make([]map[string]string, len(ids))
	for i, id := range ids {
		hits[i] = map[string]string{"_id": id}
	}
	writeJSON(w, 200, map[string]interface{}{"_scroll_id": "s1", "hits": map[string]interface{}{"hits": hits}})
}

func (s *Server) mget(w http.ResponseWriter, body []byte) {
	var req struct {
		IDs []string `json:"ids"`
	}
	json.Unmarshal(body, &req)
	docs := make([]map[string]interface{}, len(req.IDs))
	for i, id := range req.IDs {
		d, ok := s.docs[id]
		docs[i] = map[string]interface{}{"_id": id, "found": ok}
		if ok {
			docs[i]["_source"] = d
		}
	}
	writeJSON(w, 200, map[string]interface{}{"docs": docs})
}

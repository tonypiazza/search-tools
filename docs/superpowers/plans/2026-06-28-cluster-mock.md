# Cluster Mock Binary Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a `cluster-mock` binary that serves a configurable, self-consistent in-memory OpenSearch/Elasticsearch cluster over HTTP so that `cluster-assess`, `cluster-recommend`, `cluster-simulate`, and `cluster-ingest` can run end-to-end against it without a real cluster.

**Architecture:** A new `internal/mock` package holds a `Cluster` model (nodes, indices, settings/mappings) plus a `chi`-free `net/http.ServeMux` router whose handlers serialize that model into the exact JSON shapes the existing `internal/discover` and `internal/workload` structs unmarshal. The model is the single source of truth: `/_cluster/stats`, `/_nodes`, and `/_nodes/stats/*` are all derived from the same node list so they never disagree. `cmd/cluster-mock/main.go` is a thin cobra entry point (matching the other binaries) that loads config, builds a `Cluster`, wraps the handler with latency/error-injection middleware, and serves. Distribution (`opensearch` vs `elasticsearch`) is a model field that gates which endpoint families return data vs `404`.

**Tech Stack:** Go 1.26 stdlib (`net/http`, `net/http/httptest`, `encoding/json`), `github.com/spf13/cobra` (already a dependency, used by `cluster-ingest`). No new third-party deps. Tests use `net/http/httptest` and the existing `discover.Client`/`discover.NewClient` as the test client, matching `internal/discover/cluster_test.go`.

---

## Background & Key Facts (read before starting)

These are established by reading the current codebase. Do not re-derive; do verify a struct still exists before relying on it.

- **The repo already has a record/replay (VCR) layer.** `internal/discover/client.go` defines `Client` with `RecordFile`/`ReplayFile`. `cluster-assess` can replay from `fixtures/es-gke-4node.jsonl.gz`. The mock is the *live-server* counterpart to that replay file: instead of canned per-call bodies, it serves a coherent model. This means we already know every endpoint and the exact response structs (they live in `internal/discover/*.go` and `internal/workload/*.go`).
- **All four binaries talk to the cluster only through `discover.NewClient` / `discover.ClientConfig`** (confirmed: `cmd/cluster-assess/main.go`, `cmd/cluster-simulate/main.go`, `cmd/cluster-ingest/main.go`). So if the mock satisfies the `discover.Client`'s requests, it satisfies all binaries.
- **The client tolerates missing endpoints.** `discover.Client.replayResponse` returns `{}` for unrecorded paths, and callers use `discover.IsNotFound(err)` (a `404` → `*APIError{StatusCode:404}`) to treat optional endpoints as absent. The mock should return `404` (not `{}`) for endpoints that don't belong to the simulated distribution — that is what real clusters do and the callers already handle it.
- **The client treats `>=500` as retryable and `>=400` (non-500) as a hard error** (`client.go` `do`). Error injection must respect this: inject `503`/`500` for "transient" and `404` only where callers expect optional-endpoint semantics.
- **Existing test pattern** (`internal/discover/cluster_test.go`): spin an `httptest.NewServer` with a handler, point `discover.NewClient(ClientConfig{Host: srv.URL, MaxRetries: 0})` at it, call the collector, assert on the parsed struct. We reuse this exact pattern but with our mock's `http.Handler` instead of an inline switch.
- **Response structs to match byte-for-byte** (these are the contract — the mock's JSON must unmarshal into them):
  - `discover.ClusterStats` (`internal/discover/cluster.go:19`) — `cluster_name`, `cluster_uuid`, `status`, `nodes.count.{total,coordinating_only,data,ingest,master,remote_cluster_client}`, `nodes.os.mem.*`, `nodes.jvm.mem.*`, `indices.{count,shards.*,docs.count,store.size_in_bytes}`.
  - `discover.ClusterSettingsResponse` (`cluster.go:63`) — `persistent`, `transient`, `defaults` (all `map[string]interface{}`).
  - The `_cat/indices` row struct (`internal/discover/indices.go:13`) — JSON keys `index,health,status,docs.count,store.size,pri,rep,pri.store.size`, **all string-typed**, with `bytes=b` (raw byte counts as strings).
  - The `_settings`/`_mapping` structs (`indices.go:27`, `indices.go:44`) — `<index>.settings.index.{number_of_shards,number_of_replicas,refresh_interval,codec,lifecycle.name,routing.allocation}` and `<index>.mappings.{_source,properties}`.
- **Distribution detection** keys off `GET /` → `version.number` and `version.distribution` (`internal/discover/detect.go`). `opensearch` distribution sets `version.distribution":"opensearch"`; Elasticsearch omits that field.

---

## File Structure

- `cmd/cluster-mock/main.go` — cobra entry point. Parses flags, builds `mock.Config`, constructs `mock.Cluster`, wraps `mock.NewRouter(cluster)` with `mock.WithLatency` and `mock.WithErrorInjection`, calls `http.ListenAndServe`. Mirrors `cmd/cluster-ingest/main.go` flag style.
- `internal/mock/cluster.go` — the `Cluster` model: `Distribution`, `Version`, `[]Node`, `[]Index`, derived aggregate getters (`ClusterStats()`, `NodeCount()`). Single source of truth.
- `internal/mock/node.go` — `Node` struct (roles, hardware, jvm/os/fs stats) and helpers to build the `/_nodes` and `/_nodes/stats/*` payloads.
- `internal/mock/index.go` — `Index` struct (name, shards, replicas, docs, sizeBytes, settings, mappings) and helpers for `_cat/indices`, `_settings`, `_mapping` payloads.
- `internal/mock/router.go` — `NewRouter(*Cluster) http.Handler`; registers all handlers on a `*http.ServeMux`-based router that supports path patterns (e.g. `/{index}/_settings`). Handles distribution gating and the bulk/search write paths.
- `internal/mock/handlers_discovery.go` — read-only handlers (`/`, `/_cluster/*`, `/_nodes*`, `/_cat/indices*`, `/{index}/_settings`, `/{index}/_mapping`, templates, ILM/ISM, security/auth, ML, knn).
- `internal/mock/handlers_write.go` — `/_bulk`, `/{index}/_search`, `PUT /_index_template/{name}`, `PUT /_all/_settings`, `PUT /{index}/_settings`, `GET /_all/_settings/index.number_of_replicas`.
- `internal/mock/middleware.go` — `WithLatency(h, avg, variance, rng)` and `WithErrorInjection(h, rate, rng)` wrappers; deterministic via an injected `*rand.Rand`.
- `internal/mock/config.go` — `Config` struct + `LoadConfig(path)` (JSON) + `DefaultCluster()` builder for when no `--topology`/`--index-settings` file is given.
- Tests alongside each file: `internal/mock/cluster_test.go`, `router_test.go`, `handlers_discovery_test.go`, `handlers_write_test.go`, `middleware_test.go`, `config_test.go`.
- `cmd/cluster-mock/main_test.go` — integration: start the mock on a random port, run `cluster-assess` (in-process via its discover collectors) against it, assert a profile is produced.
- `Makefile` — add `cluster-mock` to `BINS`.

---

## Routing note (ServeMux path patterns)

Go 1.22+ `http.ServeMux` supports method + wildcard patterns like `mux.HandleFunc("GET /{index}/_settings", ...)` and `r.PathValue("index")`. Go 1.26 is in use (`go.mod`), so this works. **Ordering/specificity:** register specific literal paths (e.g. `GET /_all/_settings/index.number_of_replicas`) and the mux will prefer the more specific pattern over `GET /{index}/_settings`. When two patterns could both match (e.g. `/_cat/indices` vs `/{index}/_settings`), prefer registering the underscore-prefixed system paths as literals; index names in this domain never start with `_`, so guard `{index}` handlers with a check that rejects names beginning with `_` and fall through to `404`.

---

## Task 1: Scaffold the package and the model with cluster stats

**Files:**
- Create: `internal/mock/cluster.go`
- Create: `internal/mock/node.go`
- Test: `internal/mock/cluster_test.go`

- [ ] **Step 1: Write the failing test**

Create `internal/mock/cluster_test.go`:

```go
package mock

import "testing"

func TestDefaultClusterStatsAreSelfConsistent(t *testing.T) {
	c := DefaultCluster()

	if len(c.Nodes) == 0 {
		t.Fatal("default cluster has no nodes")
	}

	stats := c.ClusterStats()

	if stats.Nodes.Count.Total != len(c.Nodes) {
		t.Errorf("stats node total %d != len(Nodes) %d", stats.Nodes.Count.Total, len(c.Nodes))
	}
	if stats.Indices.Count != len(c.Indices) {
		t.Errorf("stats index count %d != len(Indices) %d", stats.Indices.Count, len(c.Indices))
	}

	// Docs and store size must be the sum across indices (single source of truth).
	var wantDocs int64
	var wantBytes int64
	for _, idx := range c.Indices {
		wantDocs += idx.Docs
		wantBytes += idx.SizeBytes
	}
	if stats.Indices.Docs.Count != wantDocs {
		t.Errorf("stats docs %d != summed docs %d", stats.Indices.Docs.Count, wantDocs)
	}
	if stats.Indices.Store.SizeInBytes != wantBytes {
		t.Errorf("stats store %d != summed bytes %d", stats.Indices.Store.SizeInBytes, wantBytes)
	}
	if stats.Status != "green" {
		t.Errorf("expected green status, got %q", stats.Status)
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/mock/ -run TestDefaultClusterStatsAreSelfConsistent -v`
Expected: FAIL — `undefined: DefaultCluster` / package does not compile.

- [ ] **Step 3: Write minimal implementation**

Create `internal/mock/node.go`:

```go
package mock

// Node is one cluster node in the mock model. All node-derived endpoints
// (/_nodes, /_nodes/stats/*, /_cluster/stats node counts) read from this.
type Node struct {
	ID    string
	Name  string
	IP    string
	Roles []string // e.g. "master", "data", "ingest"

	// Hardware / capacity (bytes unless noted).
	Processors  int
	MemTotal    int64
	HeapMax     int64
	HeapUsed    int64
	FSTotal     int64
	FSAvailable int64

	// Live-ish stats used by workload collection.
	CPUPercent     int
	IndexTotal     int64
	IndexTimeMS    int64
	QueryTotal     int64
	QueryTimeMS    int64
	TransportOpen  int
}

func (n Node) hasRole(role string) bool {
	for _, r := range n.Roles {
		if r == role {
			return true
		}
	}
	return false
}
```

Create `internal/mock/cluster.go`:

```go
package mock

// Distribution identifies which product the mock simulates.
type Distribution string

const (
	OpenSearch    Distribution = "opensearch"
	Elasticsearch Distribution = "elasticsearch"
)

// Cluster is the single source of truth for the mock. Every handler derives
// its response from this struct so endpoints never contradict each other.
type Cluster struct {
	Distribution Distribution
	Version      string
	ClusterName  string
	ClusterUUID  string
	Nodes        []Node
	Indices      []Index
	// Persistent/transient cluster settings returned by /_cluster/settings.
	PersistentSettings map[string]interface{}
	TransientSettings  map[string]interface{}
}

// ClusterStatsResponse mirrors the fields discover.ClusterStats unmarshals.
// Defined locally to avoid importing the discover package into the model.
type ClusterStatsResponse struct {
	ClusterName string `json:"cluster_name"`
	ClusterUUID string `json:"cluster_uuid"`
	Status      string `json:"status"`
	Nodes       struct {
		Count struct {
			Total               int `json:"total"`
			CoordinatingOnly    int `json:"coordinating_only"`
			Data                int `json:"data"`
			Ingest              int `json:"ingest"`
			Master              int `json:"master"`
			RemoteClusterClient int `json:"remote_cluster_client"`
		} `json:"count"`
		OS struct {
			Mem struct {
				TotalInBytes int64 `json:"total_in_bytes"`
				FreeInBytes  int64 `json:"free_in_bytes"`
				UsedPercent  int   `json:"used_percent"`
			} `json:"mem"`
		} `json:"os"`
		JVM struct {
			MaxUptimeInMillis int64 `json:"max_uptime_in_millis"`
			Mem               struct {
				HeapMaxInBytes  int64 `json:"heap_max_in_bytes"`
				HeapUsedInBytes int64 `json:"heap_used_in_bytes"`
			} `json:"mem"`
		} `json:"jvm"`
	} `json:"nodes"`
	Indices struct {
		Count  int `json:"count"`
		Shards struct {
			Total     int `json:"total"`
			Primaries int `json:"primaries"`
		} `json:"shards"`
		Docs struct {
			Count int64 `json:"count"`
		} `json:"docs"`
		Store struct {
			SizeInBytes int64 `json:"size_in_bytes"`
		} `json:"store"`
	} `json:"indices"`
}

// ClusterStats derives the /_cluster/stats payload from the model.
func (c *Cluster) ClusterStats() ClusterStatsResponse {
	var s ClusterStatsResponse
	s.ClusterName = c.ClusterName
	s.ClusterUUID = c.ClusterUUID
	s.Status = "green"

	s.Nodes.Count.Total = len(c.Nodes)
	for _, n := range c.Nodes {
		if n.hasRole("data") {
			s.Nodes.Count.Data++
		}
		if n.hasRole("ingest") {
			s.Nodes.Count.Ingest++
		}
		if n.hasRole("master") {
			s.Nodes.Count.Master++
		}
		s.Nodes.OS.Mem.TotalInBytes += n.MemTotal
		s.Nodes.JVM.Mem.HeapMaxInBytes += n.HeapMax
		s.Nodes.JVM.Mem.HeapUsedInBytes += n.HeapUsed
	}
	s.Nodes.OS.Mem.FreeInBytes = s.Nodes.OS.Mem.TotalInBytes / 2
	s.Nodes.OS.Mem.UsedPercent = 50
	s.Nodes.JVM.MaxUptimeInMillis = 3600000

	s.Indices.Count = len(c.Indices)
	for _, idx := range c.Indices {
		s.Indices.Shards.Primaries += idx.Shards
		s.Indices.Shards.Total += idx.Shards * (1 + idx.Replicas)
		s.Indices.Docs.Count += idx.Docs
		s.Indices.Store.SizeInBytes += idx.SizeBytes
	}
	return s
}

// DefaultCluster builds a small, valid 3-node OpenSearch cluster used when no
// --topology / --index-settings files are provided.
func DefaultCluster() *Cluster {
	const gb = int64(1) << 30
	mkNode := func(i int) Node {
		return Node{
			ID:          "node-" + string(rune('0'+i)),
			Name:        "mock-node-" + string(rune('0'+i)),
			IP:          "10.0.0." + string(rune('1'+i)),
			Roles:       []string{"master", "data", "ingest"},
			Processors:  8,
			MemTotal:    32 * gb,
			HeapMax:     16 * gb,
			HeapUsed:    8 * gb,
			FSTotal:     1000 * gb,
			FSAvailable: 700 * gb,
			CPUPercent:  25,
			IndexTotal:  1_000_000,
			IndexTimeMS: 600_000,
			QueryTotal:  500_000,
			QueryTimeMS: 300_000,
		}
	}
	return &Cluster{
		Distribution:       OpenSearch,
		Version:            "2.13.0",
		ClusterName:        "mock-cluster",
		ClusterUUID:        "mock-uuid-0001",
		Nodes:              []Node{mkNode(0), mkNode(1), mkNode(2)},
		Indices:            DefaultIndices(),
		PersistentSettings: map[string]interface{}{},
		TransientSettings:  map[string]interface{}{},
	}
}
```

Create the `Index` type and `DefaultIndices()` in `internal/mock/index.go` (minimal for now; expanded in Task 3):

```go
package mock

// Index is one index in the mock model.
type Index struct {
	Name      string
	Shards    int
	Replicas  int
	Docs      int64
	SizeBytes int64
	// Settings/mappings returned verbatim by the _settings/_mapping handlers.
	RefreshInterval string
	Codec           string
	LifecycleName   string
	Mappings        map[string]interface{} // value of <index>.mappings
}

// DefaultIndices returns a small set of indices for the default cluster.
func DefaultIndices() []Index {
	const gb = int64(1) << 30
	return []Index{
		{
			Name: "logs-000001", Shards: 3, Replicas: 1,
			Docs: 5_000_000, SizeBytes: 20 * gb,
			RefreshInterval: "1s", Codec: "default",
			Mappings: map[string]interface{}{
				"properties": map[string]interface{}{
					"@timestamp": map[string]interface{}{"type": "date"},
					"message":    map[string]interface{}{"type": "text"},
				},
			},
		},
		{
			Name: "metrics-000001", Shards: 1, Replicas: 1,
			Docs: 2_000_000, SizeBytes: 8 * gb,
			RefreshInterval: "5s", Codec: "best_compression",
			Mappings: map[string]interface{}{
				"properties": map[string]interface{}{
					"@timestamp": map[string]interface{}{"type": "date"},
					"value":      map[string]interface{}{"type": "double"},
				},
			},
		},
	}
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/mock/ -run TestDefaultClusterStatsAreSelfConsistent -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/mock/cluster.go internal/mock/node.go internal/mock/index.go internal/mock/cluster_test.go
git commit -m "feat(mock): add cluster model with self-consistent stats"
```

---

## Task 2: Router skeleton with `GET /` and `/_cluster/stats`, verified through the real discover client

**Files:**
- Create: `internal/mock/router.go`
- Create: `internal/mock/handlers_discovery.go`
- Test: `internal/mock/router_test.go`

- [ ] **Step 1: Write the failing test**

This test uses the *real* `discover.Client` against the mock router, proving byte-compatibility. Create `internal/mock/router_test.go`:

```go
package mock

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/aiven/cluster-assess/internal/discover"
)

func TestDiscoverClientParsesClusterInfo(t *testing.T) {
	c := DefaultCluster()
	srv := httptest.NewServer(NewRouter(c))
	defer srv.Close()

	client, err := discover.NewClient(discover.ClientConfig{Host: srv.URL, MaxRetries: 0})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}

	info, err := discover.CollectClusterInfo(context.Background(), client)
	if err != nil {
		t.Fatalf("CollectClusterInfo: %v", err)
	}
	if info.Name != c.ClusterName {
		t.Errorf("name: got %q want %q", info.Name, c.ClusterName)
	}
	if info.Version != c.Version {
		t.Errorf("version: got %q want %q", info.Version, c.Version)
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/mock/ -run TestDiscoverClientParsesClusterInfo -v`
Expected: FAIL — `undefined: NewRouter`.

- [ ] **Step 3: Write minimal implementation**

Create `internal/mock/handlers_discovery.go`:

```go
package mock

import (
	"encoding/json"
	"net/http"
)

func writeJSON(w http.ResponseWriter, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

// handleRoot serves GET / — version & distribution for detection.
func (c *Cluster) handleRoot(w http.ResponseWriter, r *http.Request) {
	version := map[string]interface{}{"number": c.Version}
	if c.Distribution == OpenSearch {
		version["distribution"] = "opensearch"
	}
	writeJSON(w, map[string]interface{}{
		"name":         "mock",
		"cluster_name": c.ClusterName,
		"cluster_uuid": c.ClusterUUID,
		"version":      version,
	})
}

func (c *Cluster) handleClusterStats(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, c.ClusterStats())
}

func (c *Cluster) handleClusterSettings(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, map[string]interface{}{
		"persistent": c.PersistentSettings,
		"transient":  c.TransientSettings,
		"defaults":   map[string]interface{}{},
	})
}
```

Create `internal/mock/router.go`:

```go
package mock

import "net/http"

// NewRouter builds the HTTP handler serving the mock cluster's API surface.
func NewRouter(c *Cluster) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /{$}", c.handleRoot)
	mux.HandleFunc("GET /_cluster/stats", c.handleClusterStats)
	mux.HandleFunc("GET /_cluster/settings", c.handleClusterSettings)

	return mux
}
```

> Note: `discover` collects `/_cluster/settings?include_defaults=true&flat_settings=true`; the query string is not part of the mux pattern, so `GET /_cluster/settings` matches regardless of query params.

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/mock/ -run TestDiscoverClientParsesClusterInfo -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/mock/router.go internal/mock/handlers_discovery.go internal/mock/router_test.go
git commit -m "feat(mock): router serving / and /_cluster endpoints"
```

---

## Task 3: Indices endpoints (`_cat/indices`, `_settings`, `_mapping`)

**Files:**
- Modify: `internal/mock/index.go`
- Modify: `internal/mock/handlers_discovery.go`
- Modify: `internal/mock/router.go`
- Test: `internal/mock/handlers_discovery_test.go`

- [ ] **Step 1: Write the failing test**

Create `internal/mock/handlers_discovery_test.go`:

```go
package mock

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/aiven/cluster-assess/internal/discover"
)

func TestDiscoverCollectsIndices(t *testing.T) {
	c := DefaultCluster()
	srv := httptest.NewServer(NewRouter(c))
	defer srv.Close()

	client, _ := discover.NewClient(discover.ClientConfig{Host: srv.URL, MaxRetries: 0})

	indices, err := discover.CollectIndices(context.Background(), client)
	if err != nil {
		t.Fatalf("CollectIndices: %v", err)
	}
	if len(indices) != len(c.Indices) {
		t.Fatalf("got %d indices, want %d", len(indices), len(c.Indices))
	}
	// Find logs-000001 and verify shard/replica plumbing survived round-trip.
	var found bool
	for _, idx := range indices {
		if idx.Name == "logs-000001" {
			found = true
			if idx.PrimaryShards != 3 {
				t.Errorf("logs-000001 primaries: got %d want 3", idx.PrimaryShards)
			}
		}
	}
	if !found {
		t.Error("logs-000001 not found in collected indices")
	}
}
```

> Before writing, confirm the exact name of the collector function and the field on its result struct by reading `internal/discover/indices.go` (look for the exported `Collect...` function and the index result type). If the field is named differently than `Name`/`PrimaryShards`, adjust the assertions to match the actual struct — the goal is "round-trips through the real collector", not specific field names.

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/mock/ -run TestDiscoverCollectsIndices -v`
Expected: FAIL — `_cat/indices` returns nothing / `undefined` collector name (fix the name per the note above first), then FAIL because the handlers aren't registered.

- [ ] **Step 3: Write minimal implementation**

Add response builders to `internal/mock/index.go`:

```go
import "strconv"

// catRow is one row of the _cat/indices?format=json response. Every value is a
// string and sizes are raw bytes because callers request bytes=b.
type catRow struct {
	Index        string `json:"index"`
	Health       string `json:"health"`
	Status       string `json:"status"`
	DocsCount    string `json:"docs.count"`
	StoreSize    string `json:"store.size"`
	PriShards    string `json:"pri"`
	Replicas     string `json:"rep"`
	PriStoreSize string `json:"pri.store.size"`
}

func (idx Index) catRow() catRow {
	priBytes := idx.SizeBytes
	if idx.Replicas > 0 {
		priBytes = idx.SizeBytes / int64(1+idx.Replicas)
	}
	return catRow{
		Index:        idx.Name,
		Health:       "green",
		Status:       "open",
		DocsCount:    strconv.FormatInt(idx.Docs, 10),
		StoreSize:    strconv.FormatInt(idx.SizeBytes, 10),
		PriShards:    strconv.Itoa(idx.Shards),
		Replicas:     strconv.Itoa(idx.Replicas),
		PriStoreSize: strconv.FormatInt(priBytes, 10),
	}
}

// settingsPayload returns the body for GET /<index>/_settings.
func (idx Index) settingsPayload() map[string]interface{} {
	index := map[string]interface{}{
		"number_of_shards":   strconv.Itoa(idx.Shards),
		"number_of_replicas": strconv.Itoa(idx.Replicas),
		"refresh_interval":   idx.RefreshInterval,
		"codec":              idx.Codec,
	}
	if idx.LifecycleName != "" {
		index["lifecycle"] = map[string]interface{}{"name": idx.LifecycleName}
	}
	return map[string]interface{}{
		idx.Name: map[string]interface{}{
			"settings": map[string]interface{}{"index": index},
		},
	}
}

// mappingPayload returns the body for GET /<index>/_mapping.
func (idx Index) mappingPayload() map[string]interface{} {
	m := idx.Mappings
	if m == nil {
		m = map[string]interface{}{"properties": map[string]interface{}{}}
	}
	return map[string]interface{}{
		idx.Name: map[string]interface{}{"mappings": m},
	}
}

func (c *Cluster) findIndex(name string) (Index, bool) {
	for _, idx := range c.Indices {
		if idx.Name == name {
			return idx, true
		}
	}
	return Index{}, false
}
```

Add handlers to `internal/mock/handlers_discovery.go`:

```go
import "strings"

func (c *Cluster) handleCatIndices(w http.ResponseWriter, r *http.Request) {
	rows := make([]catRow, 0, len(c.Indices))
	for _, idx := range c.Indices {
		rows = append(rows, idx.catRow())
	}
	writeJSON(w, rows)
}

// indexName extracts and validates the {index} path value. Index names never
// start with "_"; reject those so system paths fall through to 404.
func indexName(r *http.Request) (string, bool) {
	name := r.PathValue("index")
	if name == "" || strings.HasPrefix(name, "_") || strings.HasPrefix(name, ".") && name == "_" {
		return "", false
	}
	return name, true
}

func (c *Cluster) handleIndexSettings(w http.ResponseWriter, r *http.Request) {
	name, ok := indexName(r)
	if !ok {
		http.NotFound(w, r)
		return
	}
	idx, found := c.findIndex(name)
	if !found {
		http.NotFound(w, r)
		return
	}
	writeJSON(w, idx.settingsPayload())
}

func (c *Cluster) handleIndexMapping(w http.ResponseWriter, r *http.Request) {
	name, ok := indexName(r)
	if !ok {
		http.NotFound(w, r)
		return
	}
	idx, found := c.findIndex(name)
	if !found {
		http.NotFound(w, r)
		return
	}
	writeJSON(w, idx.mappingPayload())
}
```

Register in `internal/mock/router.go` (add inside `NewRouter`, before `return`):

```go
	mux.HandleFunc("GET /_cat/indices", c.handleCatIndices)
	mux.HandleFunc("GET /_cat/indices/{pattern}", c.handleCatIndices)
	mux.HandleFunc("GET /{index}/_settings", c.handleIndexSettings)
	mux.HandleFunc("GET /{index}/_mapping", c.handleIndexMapping)
```

> Note: `/_cat/indices/.monitoring-*` is requested by `discover.collectMonitoring`. The `{pattern}` route returns the full index list; for monitoring detection an empty list is the safe default (no monitoring indices). If a test shows the monitoring collector mis-parses a full list, narrow `handleCatIndices` to return `[]catRow{}` when `r.PathValue("pattern")` is non-empty.

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/mock/ -run TestDiscoverCollectsIndices -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/mock/index.go internal/mock/handlers_discovery.go internal/mock/router.go internal/mock/handlers_discovery_test.go
git commit -m "feat(mock): serve _cat/indices, _settings, _mapping"
```

---

## Task 4: Nodes endpoints (`/_nodes`, `/_nodes/stats/*`, `/_nodes/plugins`)

**Files:**
- Modify: `internal/mock/node.go`
- Modify: `internal/mock/handlers_discovery.go`
- Modify: `internal/mock/router.go`
- Test: `internal/mock/handlers_discovery_test.go`

- [ ] **Step 1: Write the failing test**

Add to `internal/mock/handlers_discovery_test.go`:

```go
func TestDiscoverCollectsNodes(t *testing.T) {
	c := DefaultCluster()
	srv := httptest.NewServer(NewRouter(c))
	defer srv.Close()

	client, _ := discover.NewClient(discover.ClientConfig{Host: srv.URL, MaxRetries: 0})

	nodes, err := discover.CollectNodes(context.Background(), client)
	if err != nil {
		t.Fatalf("CollectNodes: %v", err)
	}
	if len(nodes) != len(c.Nodes) {
		t.Fatalf("got %d nodes, want %d", len(nodes), len(c.Nodes))
	}
}
```

> Confirm the exact collector name and signature in `internal/discover/nodes.go` before running (it may be `CollectNodes` returning `([]NodeInfo, error)` or similar). Adjust the call and the length-check to the real API; keep the intent: the real node collector parses the mock's `/_nodes` + `/_nodes/stats/fs` output without error and sees all nodes.

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/mock/ -run TestDiscoverCollectsNodes -v`
Expected: FAIL — `/_nodes` not registered, collector errors or returns 0 nodes.

- [ ] **Step 3: Write minimal implementation**

Add payload builders to `internal/mock/node.go`:

```go
// nodesPayload builds the GET /_nodes body.
func (c *Cluster) nodesPayload() map[string]interface{} {
	nodes := map[string]interface{}{}
	for _, n := range c.Nodes {
		nodes[n.ID] = map[string]interface{}{
			"name":              n.Name,
			"transport_address": n.IP + ":9300",
			"host":              n.IP,
			"ip":                n.IP,
			"roles":             n.Roles,
			"attributes":        map[string]string{},
			"os": map[string]interface{}{
				"available_processors": n.Processors,
				"allocated_processors": n.Processors,
				"mem":                  map[string]interface{}{"total_in_bytes": n.MemTotal},
			},
			"jvm": map[string]interface{}{
				"version": "21.0.1",
				"mem":     map[string]interface{}{"heap_max_in_bytes": n.HeapMax},
			},
			"settings": map[string]interface{}{
				"path": map[string]interface{}{"data": []string{"/var/lib/data"}},
			},
		}
	}
	return map[string]interface{}{"nodes": nodes}
}

// nodesStatsFSPayload builds GET /_nodes/stats/fs.
func (c *Cluster) nodesStatsFSPayload() map[string]interface{} {
	nodes := map[string]interface{}{}
	for _, n := range c.Nodes {
		nodes[n.ID] = map[string]interface{}{
			"name": n.Name,
			"fs": map[string]interface{}{
				"total": map[string]interface{}{
					"total_in_bytes":     n.FSTotal,
					"free_in_bytes":      n.FSAvailable,
					"available_in_bytes": n.FSAvailable,
				},
			},
		}
	}
	return map[string]interface{}{"nodes": nodes}
}

// nodesStatsWorkloadPayload builds GET /_nodes/stats/indices,jvm,thread_pool,os.
func (c *Cluster) nodesStatsWorkloadPayload() map[string]interface{} {
	nodes := map[string]interface{}{}
	for _, n := range c.Nodes {
		nodes[n.ID] = map[string]interface{}{
			"name": n.Name,
			"indices": map[string]interface{}{
				"indexing": map[string]interface{}{
					"index_total":          n.IndexTotal,
					"index_time_in_millis": n.IndexTimeMS,
				},
				"search": map[string]interface{}{
					"query_total":          n.QueryTotal,
					"query_time_in_millis": n.QueryTimeMS,
					"fetch_total":          n.QueryTotal,
					"scroll_current":       0,
				},
			},
			"jvm": map[string]interface{}{
				"mem": map[string]interface{}{
					"heap_used_in_bytes": n.HeapUsed,
					"heap_max_in_bytes":  n.HeapMax,
				},
				"gc": map[string]interface{}{
					"collectors": map[string]interface{}{
						"young": map[string]interface{}{
							"collection_count":          100,
							"collection_time_in_millis": 5000,
						},
					},
				},
			},
			"os": map[string]interface{}{
				"cpu": map[string]interface{}{"percent": n.CPUPercent},
				"mem": map[string]interface{}{
					"total_in_bytes": n.MemTotal,
					"free_in_bytes":  n.MemTotal / 2,
				},
			},
			"thread_pool": map[string]interface{}{
				"write":  map[string]interface{}{"rejected": 0},
				"search": map[string]interface{}{"rejected": 0},
			},
		}
	}
	return map[string]interface{}{"nodes": nodes}
}

// nodesStatsTransportPayload builds GET /_nodes/stats/transport.
func (c *Cluster) nodesStatsTransportPayload() map[string]interface{} {
	nodes := map[string]interface{}{}
	for _, n := range c.Nodes {
		nodes[n.ID] = map[string]interface{}{
			"transport": map[string]interface{}{"server_open": n.TransportOpen},
		}
	}
	return map[string]interface{}{"nodes": nodes}
}

// nodesPluginsPayload builds GET /_nodes/plugins.
func (c *Cluster) nodesPluginsPayload() map[string]interface{} {
	nodes := map[string]interface{}{}
	for _, n := range c.Nodes {
		nodes[n.ID] = map[string]interface{}{"plugins": []interface{}{}}
	}
	return map[string]interface{}{"nodes": nodes}
}
```

Add handlers to `internal/mock/handlers_discovery.go`:

```go
func (c *Cluster) handleNodes(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, c.nodesPayload())
}

func (c *Cluster) handleNodesStats(w http.ResponseWriter, r *http.Request) {
	switch r.PathValue("metric") {
	case "fs":
		writeJSON(w, c.nodesStatsFSPayload())
	case "transport":
		writeJSON(w, c.nodesStatsTransportPayload())
	default: // "indices,jvm,thread_pool,os" and any other combo
		writeJSON(w, c.nodesStatsWorkloadPayload())
	}
}

func (c *Cluster) handleNodesPlugins(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, c.nodesPluginsPayload())
}
```

Register in `internal/mock/router.go`:

```go
	mux.HandleFunc("GET /_nodes", c.handleNodes)
	mux.HandleFunc("GET /_nodes/plugins", c.handleNodesPlugins)
	mux.HandleFunc("GET /_nodes/stats/{metric}", c.handleNodesStats)
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/mock/ -run TestDiscoverCollectsNodes -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/mock/node.go internal/mock/handlers_discovery.go internal/mock/router.go internal/mock/handlers_discovery_test.go
git commit -m "feat(mock): serve _nodes and _nodes/stats endpoints"
```

---

## Task 5: Distribution gating + optional discovery endpoints return 404/empty

**Files:**
- Modify: `internal/mock/router.go`
- Modify: `internal/mock/handlers_discovery.go`
- Test: `internal/mock/handlers_discovery_test.go`

- [ ] **Step 1: Write the failing test**

Add to `internal/mock/handlers_discovery_test.go`:

```go
import "net/http"

func TestDistributionGating(t *testing.T) {
	get := func(c *Cluster, path string) int {
		srv := httptest.NewServer(NewRouter(c))
		defer srv.Close()
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}

	os := DefaultCluster() // OpenSearch
	es := DefaultCluster()
	es.Distribution = Elasticsearch

	// ES-only endpoints: 404 on OpenSearch, present on ES.
	if code := get(os, "/_ilm/policy"); code != http.StatusNotFound {
		t.Errorf("/_ilm/policy on OpenSearch: got %d want 404", code)
	}
	if code := get(es, "/_ilm/policy"); code != http.StatusOK {
		t.Errorf("/_ilm/policy on Elasticsearch: got %d want 200", code)
	}

	// OpenSearch-only endpoints: present on OpenSearch, 404 on ES.
	if code := get(os, "/_plugins/_ism/policies"); code != http.StatusOK {
		t.Errorf("/_plugins/_ism/policies on OpenSearch: got %d want 200", code)
	}
	if code := get(es, "/_plugins/_ism/policies"); code != http.StatusNotFound {
		t.Errorf("/_plugins/_ism/policies on Elasticsearch: got %d want 404", code)
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/mock/ -run TestDistributionGating -v`
Expected: FAIL — endpoints unregistered (404 for all), so the ES/OS "present" assertions fail.

- [ ] **Step 3: Write minimal implementation**

Add to `internal/mock/handlers_discovery.go` — a small helper plus the optional endpoint handlers. These return empty-but-valid bodies (the collectors treat "no policies/pipelines/models" as a normal empty result), gated by distribution:

```go
// esOnly wraps a handler so it 404s unless the cluster is Elasticsearch.
func (c *Cluster) esOnly(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if c.Distribution != Elasticsearch {
			http.NotFound(w, r)
			return
		}
		h(w, r)
	}
}

// osOnly wraps a handler so it 404s unless the cluster is OpenSearch.
func (c *Cluster) osOnly(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if c.Distribution != OpenSearch {
			http.NotFound(w, r)
			return
		}
		h(w, r)
	}
}

func emptyObject(w http.ResponseWriter, r *http.Request)  { writeJSON(w, map[string]interface{}{}) }
func emptyILM(w http.ResponseWriter, r *http.Request)     { writeJSON(w, map[string]interface{}{}) }
func emptyISM(w http.ResponseWriter, r *http.Request)     { writeJSON(w, map[string]interface{}{"policies": []interface{}{}}) }
func emptyTemplates(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, map[string]interface{}{"index_templates": []interface{}{}})
}
func emptyComponentTemplates(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, map[string]interface{}{"component_templates": []interface{}{}})
}
```

Register in `internal/mock/router.go`:

```go
	// Templates & pipelines (both distributions).
	mux.HandleFunc("GET /_index_template", emptyTemplates)
	mux.HandleFunc("GET /_component_template", emptyComponentTemplates)
	mux.HandleFunc("GET /_ingest/pipeline", emptyObject)

	// Lifecycle: ES uses ILM, OpenSearch uses ISM.
	mux.HandleFunc("GET /_ilm/policy", c.esOnly(emptyILM))
	mux.HandleFunc("GET /_plugins/_ism/policies", c.osOnly(emptyISM))

	// Security/auth & license (best-effort; collectors tolerate 404).
	mux.HandleFunc("GET /_xpack", c.esOnly(emptyObject))
	mux.HandleFunc("GET /_license", c.esOnly(emptyObject))
	mux.HandleFunc("GET /_security/_authenticate", c.esOnly(emptyObject))
	mux.HandleFunc("GET /_plugins/_security/authinfo", c.osOnly(emptyObject))
	mux.HandleFunc("GET /_plugins/_security/api/securityconfig", c.osOnly(emptyObject))

	// ML — ES variants.
	mux.HandleFunc("GET /_ml/anomaly_detectors", c.esOnly(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]interface{}{"count": 0, "jobs": []interface{}{}})
	}))
	mux.HandleFunc("GET /_ml/trained_models", c.esOnly(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]interface{}{"count": 0, "trained_model_configs": []interface{}{}})
	}))
	mux.HandleFunc("GET /_ml/data_frame/analytics", c.esOnly(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]interface{}{"count": 0, "data_frame_analytics": []interface{}{}})
	}))

	// ML & knn — OpenSearch variants (search-shaped responses, empty hits).
	emptyHits := func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]interface{}{
			"hits": map[string]interface{}{
				"total": map[string]interface{}{"value": 0},
				"hits":  []interface{}{},
			},
		})
	}
	mux.HandleFunc("POST /_plugins/_ml/models/_search", c.osOnly(emptyHits))
	mux.HandleFunc("POST /_plugins/_anomaly_detection/detectors/_search", c.osOnly(emptyHits))
	mux.HandleFunc("POST /_plugins/_ml/connectors/_search", c.osOnly(emptyHits))
	mux.HandleFunc("GET /_plugins/_knn/stats", c.osOnly(emptyObject))
	mux.HandleFunc("GET /_plugins/_knn/models/_search", c.osOnly(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]interface{}{"models": []interface{}{}})
	}))
```

> Verify the exact empty-shape each collector expects by skimming `internal/discover/templates.go`, `ml.go`, `vectorsearch.go`, `auth.go`. If a collector dereferences a nested field on empty, adjust the empty body to include that field as an empty array/object. The principle: an empty-but-well-formed body, not `{}`, wherever the collector indexes into a sub-field.

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/mock/ -run TestDistributionGating -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/mock/router.go internal/mock/handlers_discovery.go internal/mock/handlers_discovery_test.go
git commit -m "feat(mock): distribution-gated optional discovery endpoints"
```

---

## Task 6: Write paths — `_bulk`, `_search`, settings/template PUTs

**Files:**
- Create: `internal/mock/handlers_write.go`
- Modify: `internal/mock/router.go`
- Test: `internal/mock/handlers_write_test.go`

- [ ] **Step 1: Write the failing test**

Create `internal/mock/handlers_write_test.go`:

```go
package mock

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aiven/cluster-assess/internal/discover"
)

func TestBulkReportsPerItemSuccess(t *testing.T) {
	c := DefaultCluster()
	srv := httptest.NewServer(NewRouter(c))
	defer srv.Close()

	client, _ := discover.NewClient(discover.ClientConfig{Host: srv.URL, MaxRetries: 0})

	// Two documents → NDJSON with action+doc lines.
	body := strings.Join([]string{
		`{"index":{"_index":"logs-000001"}}`,
		`{"message":"a"}`,
		`{"index":{"_index":"logs-000001"}}`,
		`{"message":"b"}`,
		"",
	}, "\n")

	raw, err := client.Post(context.Background(), "/_bulk", strings.NewReader(body))
	if err != nil {
		t.Fatalf("bulk: %v", err)
	}

	var resp struct {
		Errors bool `json:"errors"`
		Items  []struct {
			Index struct {
				Status int `json:"status"`
			} `json:"index"`
		} `json:"items"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatalf("unmarshal bulk resp: %v", err)
	}
	if resp.Errors {
		t.Error("expected errors=false")
	}
	if len(resp.Items) != 2 {
		t.Fatalf("expected 2 items, got %d", len(resp.Items))
	}
	for i, it := range resp.Items {
		if it.Index.Status != 201 {
			t.Errorf("item %d status: got %d want 201", i, it.Index.Status)
		}
	}
}

func TestSearchReturnsHits(t *testing.T) {
	c := DefaultCluster()
	srv := httptest.NewServer(NewRouter(c))
	defer srv.Close()

	client, _ := discover.NewClient(discover.ClientConfig{Host: srv.URL, MaxRetries: 0})
	raw, err := client.Post(context.Background(), "/logs-000001/_search",
		strings.NewReader(`{"size":1,"query":{"match_all":{}}}`))
	if err != nil {
		t.Fatalf("search: %v", err)
	}
	var resp struct {
		Hits struct {
			Total struct {
				Value int `json:"value"`
			} `json:"total"`
			Hits []struct {
				Source map[string]interface{} `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatalf("unmarshal search resp: %v", err)
	}
	if resp.Hits.Total.Value == 0 {
		t.Error("expected non-zero total hits")
	}
	if len(resp.Hits.Hits) == 0 {
		t.Error("expected at least one sample hit")
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/mock/ -run 'TestBulkReportsPerItemSuccess|TestSearchReturnsHits' -v`
Expected: FAIL — `_bulk` / `_search` unregistered.

- [ ] **Step 3: Write minimal implementation**

Create `internal/mock/handlers_write.go`:

```go
package mock

import (
	"bufio"
	"net/http"
	"strconv"
)

// handleBulk parses NDJSON action/doc lines and returns one success item per
// action line. The model is not mutated (the mock is stateless for ingest;
// callers only read .errors and .items[].index.status).
func (c *Cluster) handleBulk(w http.ResponseWriter, r *http.Request) {
	actionLines := 0
	scanner := bufio.NewScanner(r.Body)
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

	items := make([]map[string]interface{}, 0, actionLines)
	for i := 0; i < actionLines; i++ {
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
	writeJSON(w, map[string]interface{}{"errors": false, "took": 1, "items": items})
}

// handleSearch returns a small synthetic hit set sized to the index doc count.
func (c *Cluster) handleSearch(w http.ResponseWriter, r *http.Request) {
	name, ok := indexName(r)
	if !ok {
		http.NotFound(w, r)
		return
	}
	idx, found := c.findIndex(name)
	if !found {
		http.NotFound(w, r)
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
```

Register in `internal/mock/router.go`:

```go
	// Write & query paths.
	mux.HandleFunc("POST /_bulk", c.handleBulk)
	mux.HandleFunc("POST /{index}/_search", c.handleSearch)
	mux.HandleFunc("GET /{index}/_search", c.handleSearch)
	mux.HandleFunc("GET /_all/_settings/index.number_of_replicas", c.handleAllReplicas)
	mux.HandleFunc("PUT /_all/_settings", handlePutOK)
	mux.HandleFunc("PUT /{index}/_settings", handlePutOK)
	mux.HandleFunc("PUT /_index_template/{name}", handlePutOK)
```

> Note: `GET /_all/_settings/index.number_of_replicas` is a literal path more specific than `GET /{index}/_settings`, so ServeMux routes it correctly. The `/{index}/_search` and `/{index}/_settings` patterns don't collide because the trailing segment differs.

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/mock/ -run 'TestBulkReportsPerItemSuccess|TestSearchReturnsHits' -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/mock/handlers_write.go internal/mock/router.go internal/mock/handlers_write_test.go
git commit -m "feat(mock): bulk, search, and settings/template write paths"
```

---

## Task 7: Latency & error-injection middleware (deterministic)

**Files:**
- Create: `internal/mock/middleware.go`
- Test: `internal/mock/middleware_test.go`

- [ ] **Step 1: Write the failing test**

Create `internal/mock/middleware_test.go`:

```go
package mock

import (
	"math/rand"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestErrorInjectionIsDeterministicAndRetryable(t *testing.T) {
	base := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	// rate 1.0 → always inject. Must use a 5xx so the discover client retries.
	h := WithErrorInjection(base, 1.0, rand.New(rand.NewSource(1)))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/_cluster/stats", nil))
	if rec.Code < 500 {
		t.Errorf("rate=1.0 should inject a 5xx, got %d", rec.Code)
	}
}

func TestErrorInjectionZeroRatePassesThrough() {
}

func TestErrorInjectionZeroRate(t *testing.T) {
	base := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTeapot)
	})
	h := WithErrorInjection(base, 0.0, rand.New(rand.NewSource(1)))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/", nil))
	if rec.Code != http.StatusTeapot {
		t.Errorf("rate=0 should pass through, got %d", rec.Code)
	}
}
```

> Remove the stray empty `TestErrorInjectionZeroRatePassesThrough` stub before committing — it is shown only to flag the naming; keep `TestErrorInjectionZeroRate`.

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/mock/ -run TestErrorInjection -v`
Expected: FAIL — `undefined: WithErrorInjection`.

- [ ] **Step 3: Write minimal implementation**

Create `internal/mock/middleware.go`:

```go
package mock

import (
	"math/rand"
	"net/http"
	"time"
)

// WithErrorInjection wraps h and, with probability rate, responds 503 instead
// of calling h. 503 (not 4xx) so the discover client's retry path is exercised.
// rng makes behavior deterministic when seeded.
func WithErrorInjection(h http.Handler, rate float64, rng *rand.Rand) http.Handler {
	if rate <= 0 {
		return h
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if rng.Float64() < rate {
			http.Error(w, `{"error":"injected transient failure"}`, http.StatusServiceUnavailable)
			return
		}
		h.ServeHTTP(w, r)
	})
}

// WithLatency wraps h and sleeps avg ± up-to-variance before serving. rng makes
// the jitter deterministic when seeded.
func WithLatency(h http.Handler, avg, variance time.Duration, rng *rand.Rand) http.Handler {
	if avg <= 0 && variance <= 0 {
		return h
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		delay := avg
		if variance > 0 {
			jitter := time.Duration(rng.Int63n(int64(2*variance))) - variance
			delay += jitter
		}
		if delay > 0 {
			time.Sleep(delay)
		}
		h.ServeHTTP(w, r)
	})
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/mock/ -run TestErrorInjection -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/mock/middleware.go internal/mock/middleware_test.go
git commit -m "feat(mock): deterministic latency and error-injection middleware"
```

---

## Task 8: Config loading (`--topology`, `--index-settings`)

**Files:**
- Create: `internal/mock/config.go`
- Test: `internal/mock/config_test.go`

- [ ] **Step 1: Write the failing test**

Create `internal/mock/config_test.go`:

```go
package mock

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadConfigBuildsCluster(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cluster.json")
	content := `{
		"distribution": "elasticsearch",
		"version": "8.13.0",
		"cluster_name": "from-file",
		"nodes": [
			{"id":"n1","name":"n1","ip":"10.0.0.1","roles":["master","data"],"mem_total":17179869184,"heap_max":8589934592,"heap_used":4294967296,"fs_total":1000000000000,"fs_available":700000000000,"processors":8}
		],
		"indices": [
			{"name":"my-index","shards":2,"replicas":1,"docs":1000,"size_bytes":1048576,"refresh_interval":"1s","codec":"default"}
		]
	}`
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}

	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	c := cfg.BuildCluster()

	if c.Distribution != Elasticsearch {
		t.Errorf("distribution: got %q want elasticsearch", c.Distribution)
	}
	if c.ClusterName != "from-file" {
		t.Errorf("name: got %q", c.ClusterName)
	}
	if len(c.Nodes) != 1 || c.Nodes[0].Name != "n1" {
		t.Errorf("nodes not loaded: %+v", c.Nodes)
	}
	if len(c.Indices) != 1 || c.Indices[0].Name != "my-index" {
		t.Errorf("indices not loaded: %+v", c.Indices)
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/mock/ -run TestLoadConfigBuildsCluster -v`
Expected: FAIL — `undefined: LoadConfig`.

- [ ] **Step 3: Write minimal implementation**

Create `internal/mock/config.go`:

```go
package mock

import (
	"encoding/json"
	"fmt"
	"os"
)

// Config is the on-disk JSON shape for --topology / --index-settings (a single
// file may contain both nodes and indices).
type Config struct {
	Distribution string        `json:"distribution"`
	Version      string        `json:"version"`
	ClusterName  string        `json:"cluster_name"`
	ClusterUUID  string        `json:"cluster_uuid"`
	Nodes        []nodeConfig  `json:"nodes"`
	Indices      []indexConfig `json:"indices"`
}

type nodeConfig struct {
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	IP          string   `json:"ip"`
	Roles       []string `json:"roles"`
	Processors  int      `json:"processors"`
	MemTotal    int64    `json:"mem_total"`
	HeapMax     int64    `json:"heap_max"`
	HeapUsed    int64    `json:"heap_used"`
	FSTotal     int64    `json:"fs_total"`
	FSAvailable int64    `json:"fs_available"`
	CPUPercent  int      `json:"cpu_percent"`
}

type indexConfig struct {
	Name            string                 `json:"name"`
	Shards          int                    `json:"shards"`
	Replicas        int                    `json:"replicas"`
	Docs            int64                  `json:"docs"`
	SizeBytes       int64                  `json:"size_bytes"`
	RefreshInterval string                 `json:"refresh_interval"`
	Codec           string                 `json:"codec"`
	LifecycleName   string                 `json:"lifecycle_name"`
	Mappings        map[string]interface{} `json:"mappings"`
}

// LoadConfig reads and parses a mock cluster config file.
func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading config %s: %w", path, err)
	}
	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parsing config %s: %w", path, err)
	}
	return &cfg, nil
}

// BuildCluster converts a parsed Config into a live Cluster model, applying
// defaults for any unset fields.
func (cfg *Config) BuildCluster() *Cluster {
	c := DefaultCluster() // start from defaults, then override
	if cfg.Distribution != "" {
		c.Distribution = Distribution(cfg.Distribution)
	}
	if cfg.Version != "" {
		c.Version = cfg.Version
	}
	if cfg.ClusterName != "" {
		c.ClusterName = cfg.ClusterName
	}
	if cfg.ClusterUUID != "" {
		c.ClusterUUID = cfg.ClusterUUID
	}
	if len(cfg.Nodes) > 0 {
		c.Nodes = make([]Node, 0, len(cfg.Nodes))
		for _, n := range cfg.Nodes {
			c.Nodes = append(c.Nodes, Node{
				ID: n.ID, Name: n.Name, IP: n.IP, Roles: n.Roles,
				Processors: n.Processors, MemTotal: n.MemTotal,
				HeapMax: n.HeapMax, HeapUsed: n.HeapUsed,
				FSTotal: n.FSTotal, FSAvailable: n.FSAvailable,
				CPUPercent: n.CPUPercent,
			})
		}
	}
	if len(cfg.Indices) > 0 {
		c.Indices = make([]Index, 0, len(cfg.Indices))
		for _, i := range cfg.Indices {
			c.Indices = append(c.Indices, Index{
				Name: i.Name, Shards: i.Shards, Replicas: i.Replicas,
				Docs: i.Docs, SizeBytes: i.SizeBytes,
				RefreshInterval: i.RefreshInterval, Codec: i.Codec,
				LifecycleName: i.LifecycleName, Mappings: i.Mappings,
			})
		}
	}
	return c
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/mock/ -run TestLoadConfigBuildsCluster -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/mock/config.go internal/mock/config_test.go
git commit -m "feat(mock): JSON config loading and cluster builder"
```

---

## Task 9: CLI entry point `cmd/cluster-mock/main.go`

**Files:**
- Create: `cmd/cluster-mock/main.go`
- Modify: `Makefile`
- Test: `cmd/cluster-mock/main_test.go`

- [ ] **Step 1: Write the failing test**

Create `cmd/cluster-mock/main_test.go`. This is the integration test that proves the binary's wiring serves a usable cluster — it runs the **real** `cluster-assess` discovery against the mock router:

```go
package main

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/aiven/cluster-assess/internal/discover"
	"github.com/aiven/cluster-assess/internal/mock"
)

// End-to-end: the discover layer (used by all four binaries) runs cleanly
// against the mock and sees the configured topology.
func TestAssessRunsAgainstMock(t *testing.T) {
	c := mock.DefaultCluster()
	srv := httptest.NewServer(mock.NewRouter(c))
	defer srv.Close()

	client, err := discover.NewClient(discover.ClientConfig{Host: srv.URL, MaxRetries: 0})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}

	ctx := context.Background()

	info, err := discover.CollectClusterInfo(ctx, client)
	if err != nil {
		t.Fatalf("CollectClusterInfo: %v", err)
	}
	if info.Version != c.Version {
		t.Errorf("version: got %q want %q", info.Version, c.Version)
	}

	nodes, err := discover.CollectNodes(ctx, client)
	if err != nil {
		t.Fatalf("CollectNodes: %v", err)
	}
	if len(nodes) != len(c.Nodes) {
		t.Errorf("nodes: got %d want %d", len(nodes), len(c.Nodes))
	}

	indices, err := discover.CollectIndices(ctx, client)
	if err != nil {
		t.Fatalf("CollectIndices: %v", err)
	}
	if len(indices) != len(c.Indices) {
		t.Errorf("indices: got %d want %d", len(indices), len(c.Indices))
	}
}
```

> Confirm `CollectNodes`/`CollectIndices` names/signatures against `internal/discover/nodes.go` and `indices.go` (same caveat as Tasks 3–4). The test must compile against the real exported API.

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./cmd/cluster-mock/ -run TestAssessRunsAgainstMock -v`
Expected: FAIL — package `main` doesn't exist yet (no `main.go`), build error.

- [ ] **Step 3: Write minimal implementation**

Create `cmd/cluster-mock/main.go` (cobra style matching `cmd/cluster-ingest/main.go`):

```go
package main

import (
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"time"

	"github.com/aiven/cluster-assess/internal/mock"
	"github.com/spf13/cobra"
)

func main() {
	cmd := &cobra.Command{
		Use:   "cluster-mock",
		Short: "Serve a configurable mock OpenSearch/Elasticsearch cluster",
		RunE:  run,
	}

	cmd.Flags().String("listen", ":9200", "Address to listen on")
	cmd.Flags().String("config", "", "Path to a JSON cluster config (topology + indices). If empty, a default 3-node cluster is served.")
	cmd.Flags().String("distribution", "", "Override distribution: opensearch|elasticsearch")
	cmd.Flags().String("version", "", "Override reported version string")
	cmd.Flags().Float64("error-rate", 0, "Probability [0,1] of injecting a 503 on each request")
	cmd.Flags().Duration("avg-latency", 0, "Average artificial latency per request")
	cmd.Flags().Duration("latency-variance", 0, "+/- jitter applied to avg-latency")
	cmd.Flags().Int64("seed", 1, "RNG seed for deterministic latency/error injection")

	if err := cmd.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(cmd *cobra.Command, _ []string) error {
	listen, _ := cmd.Flags().GetString("listen")
	configPath, _ := cmd.Flags().GetString("config")
	distribution, _ := cmd.Flags().GetString("distribution")
	version, _ := cmd.Flags().GetString("version")
	errorRate, _ := cmd.Flags().GetFloat64("error-rate")
	avgLatency, _ := cmd.Flags().GetDuration("avg-latency")
	latencyVar, _ := cmd.Flags().GetDuration("latency-variance")
	seed, _ := cmd.Flags().GetInt64("seed")

	var cluster *mock.Cluster
	if configPath != "" {
		cfg, err := mock.LoadConfig(configPath)
		if err != nil {
			return err
		}
		cluster = cfg.BuildCluster()
	} else {
		cluster = mock.DefaultCluster()
	}
	if distribution != "" {
		cluster.Distribution = mock.Distribution(distribution)
	}
	if version != "" {
		cluster.Version = version
	}

	var handler http.Handler = mock.NewRouter(cluster)
	rng := rand.New(rand.NewSource(seed))
	handler = mock.WithErrorInjection(handler, errorRate, rng)
	handler = mock.WithLatency(handler, avgLatency, latencyVar, rng)

	fmt.Printf("cluster-mock: %s %s, %d nodes, %d indices, listening on %s\n",
		cluster.Distribution, cluster.Version, len(cluster.Nodes), len(cluster.Indices), listen)

	return http.ListenAndServe(listen, handler)
}
```

Modify `Makefile` — add `cluster-mock` to the `BINS` line:

```makefile
BINS := cluster-assess cluster-recommend cluster-simulate cluster-ingest cluster-mock
```

- [ ] **Step 4: Run test + build to verify they pass**

Run: `go test ./cmd/cluster-mock/ -run TestAssessRunsAgainstMock -v`
Expected: PASS.

Run: `go build -o bin/cluster-mock ./cmd/cluster-mock/`
Expected: builds with no error; `bin/cluster-mock` exists.

- [ ] **Step 5: Commit**

```bash
git add cmd/cluster-mock/main.go cmd/cluster-mock/main_test.go Makefile
git commit -m "feat(mock): add cluster-mock CLI entry point and Makefile target"
```

---

## Task 10: Circuit breaker simulation (k-NN state + bulk rejections)

Two distinct concerns, both already cared about by the codebase:
1. **k-NN circuit breaker state** — `/_plugins/_knn/stats` returns `knn_circuit_breaker_triggered` (bool), parsed at `internal/discover/vectorsearch.go:181` and turned into a recommendation at `internal/recommend/recommend.go:992`. Task 5 stubs this as `{}`, so the field is always false. Make it configurable.
2. **Bulk circuit-breaking errors** — when a breaker trips during indexing, OpenSearch returns HTTP **200** with per-item `status:429` and a `circuit_breaking_exception` body (top-level `errors:true`), NOT a transport-level error. This is what `sendBulk` accounts for at `internal/ingest/ingest.go:306-314`. Note: the `discover.Client` does NOT retry 429 (`client.go:305-311` retries only `>=500`), so a per-item 429 is the faithful, useful representation — a top-level 429 would fail the whole batch with no retry.

**Files:**
- Modify: `internal/mock/cluster.go` (add config fields)
- Modify: `internal/mock/handlers_discovery.go` (real `/_plugins/_knn/stats` handler)
- Modify: `internal/mock/handlers_write.go` (bulk rejection)
- Modify: `internal/mock/router.go` (register knn stats handler)
- Modify: `internal/mock/handlers_write_test.go`
- Modify: `internal/mock/handlers_discovery_test.go`

- [ ] **Step 1: Write the failing tests**

Add to `internal/mock/handlers_write_test.go`:

```go
func TestBulkCircuitBreakerRejectsItems(t *testing.T) {
	c := DefaultCluster()
	c.BulkRejectionRate = 1.0 // reject every item with a circuit_breaking_exception
	srv := httptest.NewServer(NewRouter(c))
	defer srv.Close()

	client, _ := discover.NewClient(discover.ClientConfig{Host: srv.URL, MaxRetries: 0})

	body := strings.Join([]string{
		`{"index":{"_index":"logs-000001"}}`,
		`{"message":"a"}`,
		"",
	}, "\n")

	raw, err := client.Post(context.Background(), "/_bulk", strings.NewReader(body))
	if err != nil {
		t.Fatalf("bulk should return HTTP 200 even when items are rejected: %v", err)
	}

	var resp struct {
		Errors bool `json:"errors"`
		Items  []struct {
			Index struct {
				Status int `json:"status"`
				Error  struct {
					Type string `json:"type"`
				} `json:"error"`
			} `json:"index"`
		} `json:"items"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !resp.Errors {
		t.Error("expected errors=true when items rejected")
	}
	if len(resp.Items) != 1 {
		t.Fatalf("expected 1 item, got %d", len(resp.Items))
	}
	if resp.Items[0].Index.Status != 429 {
		t.Errorf("status: got %d want 429", resp.Items[0].Index.Status)
	}
	if resp.Items[0].Index.Error.Type != "circuit_breaking_exception" {
		t.Errorf("error type: got %q want circuit_breaking_exception", resp.Items[0].Index.Error.Type)
	}
}
```

Add to `internal/mock/handlers_discovery_test.go`:

```go
func TestKNNCircuitBreakerStateIsConfigurable(t *testing.T) {
	c := DefaultCluster()
	c.KNNCircuitBreakerTriggered = true
	srv := httptest.NewServer(NewRouter(c))
	defer srv.Close()

	client, _ := discover.NewClient(discover.ClientConfig{Host: srv.URL, MaxRetries: 0})

	var resp map[string]interface{}
	if err := client.GetJSON(context.Background(), "/_plugins/_knn/stats", &resp); err != nil {
		t.Fatalf("knn stats: %v", err)
	}
	if got, _ := resp["knn_circuit_breaker_triggered"].(bool); !got {
		t.Errorf("knn_circuit_breaker_triggered: got %v want true", resp["knn_circuit_breaker_triggered"])
	}
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./internal/mock/ -run 'TestBulkCircuitBreaker|TestKNNCircuitBreaker' -v`
Expected: FAIL — `BulkRejectionRate`/`KNNCircuitBreakerTriggered` undefined; knn stats returns `{}`.

- [ ] **Step 3: Write minimal implementation**

Add fields to the `Cluster` struct in `internal/mock/cluster.go`:

```go
	// Circuit breaker simulation.
	KNNCircuitBreakerTriggered bool    // surfaced in /_plugins/_knn/stats
	BulkRejectionRate          float64 // [0,1]; fraction of bulk items rejected with 429 circuit_breaking_exception
```

Replace the `/_plugins/_knn/stats` registration in `internal/mock/router.go` (from Task 5) with a real handler:

```go
	mux.HandleFunc("GET /_plugins/_knn/stats", c.osOnly(c.handleKNNStats))
```

Add the handler to `internal/mock/handlers_discovery.go`:

```go
func (c *Cluster) handleKNNStats(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, map[string]interface{}{
		"knn_total_graph_memory":        0,
		"knn_total_graph_count":         0,
		"knn_circuit_breaker_triggered": c.KNNCircuitBreakerTriggered,
		"knn_cache_capacity_reached":    false,
	})
}
```

Update `handleBulk` in `internal/mock/handlers_write.go` to reject a deterministic fraction of items. Replace the item-building loop:

```go
import "math" // add to the import block

// ... inside handleBulk, replace the items-building loop:

	rejectEvery := 0
	if c.BulkRejectionRate > 0 {
		rejectEvery = int(math.Round(1 / c.BulkRejectionRate))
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
						"type":        "circuit_breaking_exception",
						"reason":      "[parent] Data too large, data for [<http_request>] would exceed the configured limit",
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
```

> The bulk HTTP response stays 200 — circuit-breaker rejection lives in the per-item `status`/`error`, matching real OpenSearch and the `sendBulk` accounting path. Do not return a top-level 429: the client wouldn't retry it and the whole batch would be miscounted as failed.

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./internal/mock/ -run 'TestBulkCircuitBreaker|TestKNNCircuitBreaker' -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/mock/cluster.go internal/mock/handlers_discovery.go internal/mock/handlers_write.go internal/mock/router.go internal/mock/handlers_write_test.go internal/mock/handlers_discovery_test.go
git commit -m "feat(mock): simulate k-NN circuit breaker state and bulk rejections"
```

---

## Task 11: Wire circuit breaker flags into the CLI

**Files:**
- Modify: `cmd/cluster-mock/main.go`
- Modify: `internal/mock/config.go` (add fields to `Config` + `BuildCluster`)
- Test: `internal/mock/config_test.go`

- [ ] **Step 1: Write the failing test**

Add to `internal/mock/config_test.go`:

```go
func TestLoadConfigCarriesCircuitBreakerFields(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cb.json")
	content := `{"knn_circuit_breaker_triggered": true, "bulk_rejection_rate": 0.25}`
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	c := cfg.BuildCluster()
	if !c.KNNCircuitBreakerTriggered {
		t.Error("KNNCircuitBreakerTriggered not carried from config")
	}
	if c.BulkRejectionRate != 0.25 {
		t.Errorf("BulkRejectionRate: got %v want 0.25", c.BulkRejectionRate)
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/mock/ -run TestLoadConfigCarriesCircuitBreakerFields -v`
Expected: FAIL — `Config` has no such fields, so they're never carried.

- [ ] **Step 3: Write minimal implementation**

Add fields to the `Config` struct in `internal/mock/config.go`:

```go
	KNNCircuitBreakerTriggered bool    `json:"knn_circuit_breaker_triggered"`
	BulkRejectionRate          float64 `json:"bulk_rejection_rate"`
```

In `BuildCluster()`, before `return c`, carry them over:

```go
	c.KNNCircuitBreakerTriggered = cfg.KNNCircuitBreakerTriggered
	c.BulkRejectionRate = cfg.BulkRejectionRate
```

Add flags to `cmd/cluster-mock/main.go` (in `main`, with the other `cmd.Flags()` calls):

```go
	cmd.Flags().Bool("knn-circuit-breaker", false, "Report the k-NN circuit breaker as triggered in /_plugins/_knn/stats")
	cmd.Flags().Float64("bulk-rejection-rate", 0, "Fraction [0,1] of bulk items rejected with a circuit_breaking_exception (HTTP 200, per-item 429)")
```

In `run`, after the `--distribution`/`--version` overrides and before building the handler:

```go
	if cmd.Flags().Changed("knn-circuit-breaker") {
		v, _ := cmd.Flags().GetBool("knn-circuit-breaker")
		cluster.KNNCircuitBreakerTriggered = v
	}
	if cmd.Flags().Changed("bulk-rejection-rate") {
		v, _ := cmd.Flags().GetFloat64("bulk-rejection-rate")
		cluster.BulkRejectionRate = v
	}
```

> Use `cmd.Flags().Changed(...)` so an unset flag doesn't clobber a value already loaded from `--config`.

- [ ] **Step 4: Run test + build to verify they pass**

Run: `go test ./internal/mock/ -run TestLoadConfigCarriesCircuitBreakerFields -v`
Expected: PASS.

Run: `go build -o bin/cluster-mock ./cmd/cluster-mock/`
Expected: builds with no error.

- [ ] **Step 5: Commit**

```bash
git add internal/mock/config.go cmd/cluster-mock/main.go internal/mock/config_test.go
git commit -m "feat(mock): expose circuit breaker controls via config and CLI flags"
```

---

## Task 12: Full-suite verification and manual smoke test

**Files:**
- No new files; this task is verification only.

- [ ] **Step 1: Run the entire unit suite**

Run: `go test ./... -count=1`
Expected: PASS (all packages, including the new `internal/mock` and `cmd/cluster-mock`).

- [ ] **Step 2: Vet and build all binaries**

Run: `go vet ./... && make build`
Expected: no vet errors; all five binaries (including `cluster-mock`) build into `bin/`.

- [ ] **Step 3: Manual smoke test — start the mock and run cluster-assess against it**

Start the mock in the background:

```bash
./bin/cluster-mock --listen 127.0.0.1:19200 &
MOCK_PID=$!
sleep 1
```

Run a real assessment against it (no upload), then stop the mock:

```bash
./bin/cluster-assess --host http://127.0.0.1:19200 --auth none --no-upload -o /tmp/mock-profile.json
kill $MOCK_PID
```

Expected: `cluster-assess` exits 0 and writes `/tmp/mock-profile.json`.

- [ ] **Step 4: Inspect the produced profile**

Run: `jq -r '(if (.profile|type)=="string" then (.profile|fromjson) else .profile end) | "distribution=\(.source.distribution) nodes=\(.nodes.total) indices=\(.indices.total_count)"' /tmp/mock-profile.json`
Expected: prints `distribution=opensearch nodes=3 indices=2` (matching `DefaultCluster`). If the jq path differs from the project's profile schema, fall back to `jq '.' /tmp/mock-profile.json` and confirm distribution/nodes/indices are populated and non-zero.

> If `cluster-assess` errors on a specific endpoint, the error names the path. Add/repair that handler (it will be one of the optional discovery endpoints from Task 5 whose empty-shape needs a nested field) and re-run. This is the loop that closes any gap between the inventory and what the collectors actually dereference.

- [ ] **Step 5: Commit any fixes from the smoke test**

```bash
git add -A
git commit -m "fix(mock): align optional endpoint payloads with assess collectors"
```

(If the smoke test passed with no changes, skip this commit.)

---

## Self-Review Notes

- **Spec coverage:** Every endpoint from the API Inventory in `docs/cluster-mock-plan.md` maps to a task — discovery core (Tasks 2–4), distribution-gated optional endpoints (Task 5), write/query paths (Task 6). Config flags map to Tasks 7–9 (`--config`/`--topology`/`--index-settings` → Task 8; `--avg-latency`/`--simulate-errors`/`--seed` → Tasks 7 & 9; `--distribution`/`--version` → Task 9).
- **Known soft spots flagged inline, not hidden:** the exact empty-body shapes for optional collectors (Task 5) and the exact discover collector function names (Tasks 3, 4, 9) must be confirmed against current source while implementing — the plan says so at each point and Task 12's smoke test is the backstop that forces real-binary compatibility.
- **Type consistency:** `Cluster`, `Node`, `Index`, `Distribution`, `NewRouter`, `DefaultCluster`, `LoadConfig`/`BuildCluster`, `WithErrorInjection`/`WithLatency` are used identically across all tasks.
- **Deferred (YAGNI):** stateful bulk (mutating doc counts), per-shard sampling (`preference=_shards`), deprecation `_search`, and monitoring `_search` aggregations are *not* implemented as live features — they return empty/200 and are only added if Task 12's smoke test against a specific binary demands them. `cluster-simulate`/`cluster-ingest` smoke tests can be added as a follow-up plan once `cluster-assess` round-trips cleanly.

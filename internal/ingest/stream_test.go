package ingest

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/aiven/cluster-assess/internal/discover"
)

func TestParseGoogHashes(t *testing.T) {
	cases := []struct {
		name   string
		values []string
		want   map[string]string
	}{
		{"multi value", []string{"crc32c=+eA3qw==", "md5=t/Pfcq4SBbvd9UQHayKGOA=="},
			map[string]string{"crc32c": "+eA3qw==", "md5": "t/Pfcq4SBbvd9UQHayKGOA=="}},
		{"comma joined", []string{"crc32c=+eA3qw==,md5=t/Pfcq4SBbvd9UQHayKGOA=="},
			map[string]string{"crc32c": "+eA3qw==", "md5": "t/Pfcq4SBbvd9UQHayKGOA=="}},
		{"split on first equals", []string{"md5=YQ=="},
			map[string]string{"md5": "YQ=="}},
		{"empty", nil, map[string]string{}},
		{"junk skipped", []string{"garbage-no-equals", "md5=AAAA"},
			map[string]string{"md5": "AAAA"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := parseGoogHashes(tc.values)
			if len(got) != len(tc.want) {
				t.Fatalf("len: got %v want %v", got, tc.want)
			}
			for k, v := range tc.want {
				if got[k] != v {
					t.Errorf("%s: got %q want %q", k, got[k], v)
				}
			}
		})
	}
}

func TestNewHasher(t *testing.T) {
	data := []byte("hello world")

	h, err := newHasher("md5")
	if err != nil {
		t.Fatalf("md5: %v", err)
	}
	h.Write(data)
	wantMD5 := md5.Sum(data)
	if got := base64.StdEncoding.EncodeToString(h.Sum(nil)); got != base64.StdEncoding.EncodeToString(wantMD5[:]) {
		t.Errorf("md5 digest mismatch: %s", got)
	}

	c, err := newHasher("crc32c")
	if err != nil {
		t.Fatalf("crc32c: %v", err)
	}
	c.Write(data)
	wantCRC := crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli))
	wantBytes := []byte{byte(wantCRC >> 24), byte(wantCRC >> 16), byte(wantCRC >> 8), byte(wantCRC)}
	if got := base64.StdEncoding.EncodeToString(c.Sum(nil)); got != base64.StdEncoding.EncodeToString(wantBytes) {
		t.Errorf("crc32c digest mismatch: %s", got)
	}

	if _, err := newHasher("sha1"); err == nil {
		t.Error("expected error for unknown algo")
	}
}

func TestFetchHeadHashes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/a.json.gz":
			w.Header().Add("x-goog-hash", "crc32c=+eA3qw==")
			w.Header().Add("x-goog-hash", "md5=AAA=")
		case "/b.json.gz":
			w.Header().Add("x-goog-hash", "md5=BBB=")
		default:
			// c: no hash header
		}
	}))
	defer srv.Close()

	urls := []string{srv.URL + "/a.json.gz", srv.URL + "/b.json.gz", srv.URL + "/c.json.gz"}
	present, missing := fetchHeadHashes(context.Background(), srv.Client(), urls, 4, "md5")

	if present[srv.URL+"/a.json.gz"] != "AAA=" {
		t.Errorf("a: got %q", present[srv.URL+"/a.json.gz"])
	}
	if present[srv.URL+"/b.json.gz"] != "BBB=" {
		t.Errorf("b: got %q", present[srv.URL+"/b.json.gz"])
	}
	sort.Strings(missing)
	if len(missing) != 1 || missing[0] != srv.URL+"/c.json.gz" {
		t.Errorf("missing: got %v want [.../c.json.gz]", missing)
	}

	// Requiring crc32c → only 'a' has it; b and c missing.
	presentC, missingC := fetchHeadHashes(context.Background(), srv.Client(), urls, 4, "crc32c")
	if presentC[srv.URL+"/a.json.gz"] != "+eA3qw==" {
		t.Errorf("a crc32c: got %q", presentC[srv.URL+"/a.json.gz"])
	}
	if len(missingC) != 2 {
		t.Errorf("crc32c missing: got %v want 2", missingC)
	}
}

// gzNDJSON builds a gzipped NDJSON body and returns the compressed bytes plus
// their base64 md5 (the value an x-goog-hash md5 entry would carry).
func gzNDJSON(t *testing.T, lines ...string) ([]byte, string) {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	for _, ln := range lines {
		if _, err := gz.Write([]byte(ln + "\n")); err != nil {
			t.Fatal(err)
		}
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	sum := md5.Sum(buf.Bytes())
	return buf.Bytes(), base64.StdEncoding.EncodeToString(sum[:])
}

func minimalIngestConfig() *IngestConfig {
	return &IngestConfig{
		IndexPattern: "events",
		IncludeTypes: []string{"PushEvent"},
		RouteField:   "type",
		Mappings: map[string]TypeMapping{
			"PushEvent": {Include: []string{"id", "type"}},
		},
	}
}

func TestProcessURLBuffersAndHashes(t *testing.T) {
	gzBody, wantMD5 := gzNDJSON(t,
		`{"type":"PushEvent","id":"1"}`,
		`{"type":"PushEvent","id":"2"}`,
		`{"type":"IssuesEvent","id":"3"}`, // excluded by IncludeTypes
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("x-goog-hash", "md5="+wantMD5)
		w.Write(gzBody)
	}))
	defer srv.Close()

	cfg := StreamConfig{BatchSize: 5000, Workers: 1, Ingest: minimalIngestConfig()}
	res, err := processURL(context.Background(), srv.Client(), srv.URL+"/x.json.gz", cfg, "md5")
	if err != nil {
		t.Fatalf("processURL: %v", err)
	}
	if res.digest != wantMD5 {
		t.Errorf("digest: got %q want %q", res.digest, wantMD5)
	}
	if res.hashes["md5"] != wantMD5 {
		t.Errorf("response x-goog-hash md5: got %q want %q", res.hashes["md5"], wantMD5)
	}
	if res.docCount != 2 {
		t.Errorf("docCount: got %d want 2", res.docCount)
	}
	if res.skipped != 1 {
		t.Errorf("skipped: got %d want 1", res.skipped)
	}
	if len(res.batches) != 1 {
		t.Fatalf("batches: got %d want 1", len(res.batches))
	}
	body := string(res.batches[0].body)
	if !strings.Contains(body, `"id":"1"`) || !strings.Contains(body, `"id":"2"`) {
		t.Errorf("batch missing included docs: %s", body)
	}
	if strings.Contains(body, `"id":"3"`) {
		t.Errorf("batch contains excluded doc: %s", body)
	}
}

func TestProcessURLPlainNDJSON(t *testing.T) {
	body := "{\"type\":\"PushEvent\",\"id\":\"1\"}\n{\"type\":\"PushEvent\",\"id\":\"2\"}\n"
	sum := md5.Sum([]byte(body))
	wantMD5 := base64.StdEncoding.EncodeToString(sum[:])
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("x-goog-hash", "md5="+wantMD5)
		w.Write([]byte(body))
	}))
	defer srv.Close()

	cfg := StreamConfig{BatchSize: 5000, Workers: 1, Ingest: minimalIngestConfig()}
	res, err := processURL(context.Background(), srv.Client(), srv.URL+"/x.json", cfg, "md5")
	if err != nil {
		t.Fatalf("processURL: %v", err)
	}
	if res.digest != wantMD5 {
		t.Errorf("digest over raw bytes: got %q want %q", res.digest, wantMD5)
	}
	if res.docCount != 2 {
		t.Errorf("docCount: got %d want 2", res.docCount)
	}
}

func TestProcessURLMultipleBatches(t *testing.T) {
	gzBody, _ := gzNDJSON(t,
		`{"type":"PushEvent","id":"1"}`,
		`{"type":"PushEvent","id":"2"}`,
		`{"type":"PushEvent","id":"3"}`,
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(gzBody)
	}))
	defer srv.Close()

	cfg := StreamConfig{BatchSize: 1, Workers: 1, Ingest: minimalIngestConfig()}
	res, err := processURL(context.Background(), srv.Client(), srv.URL+"/x.json.gz", cfg, "md5")
	if err != nil {
		t.Fatalf("processURL: %v", err)
	}
	if len(res.batches) != 3 {
		t.Errorf("batches: got %d want 3 (BatchSize 1, 3 docs)", len(res.batches))
	}
	if res.docCount != 3 {
		t.Errorf("docCount: got %d want 3", res.docCount)
	}
}

type mockHost struct {
	srv             *httptest.Server
	mu              sync.Mutex
	indexedIDs      map[string]bool
	omitHashHour    int // this hour's x-goog-hash omits the algo entirely (-1 none)
	corruptHashHour int // this hour's x-goog-hash carries a wrong digest (-1 none)
}

func newMockHost(t *testing.T) *mockHost {
	t.Helper()
	m := &mockHost{indexedIDs: map[string]bool{}, omitHashHour: -1, corruptHashHour: -1}
	gzForHour := func(h int) ([]byte, string, string) {
		body, b64md5 := gzNDJSON(t, fmt.Sprintf(`{"type":"PushEvent","id":"h%d"}`, h))
		crc := crc32.Checksum(body, crc32.MakeTable(crc32.Castagnoli))
		crcBytes := []byte{byte(crc >> 24), byte(crc >> 16), byte(crc >> 8), byte(crc)}
		return body, b64md5, base64.StdEncoding.EncodeToString(crcBytes)
	}
	hourOf := func(path string) int {
		base := strings.TrimSuffix(strings.TrimPrefix(path, "/data/"), ".json.gz")
		parts := strings.Split(base, "-")
		h := 0
		fmt.Sscanf(parts[len(parts)-1], "%d", &h)
		return h
	}
	setHash := func(w http.ResponseWriter, h int, b64md5, b64crc string) {
		m.mu.Lock()
		omit, corrupt := m.omitHashHour, m.corruptHashHour
		m.mu.Unlock()
		if h == omit {
			return
		}
		md5v, crcv := b64md5, b64crc
		if h == corrupt {
			md5v, crcv = "AAAAAAAAAAAAAAAAAAAAAA==", "AAAAAA=="
		}
		w.Header().Add("x-goog-hash", "crc32c="+crcv)
		w.Header().Add("x-goog-hash", "md5="+md5v)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/data/", func(w http.ResponseWriter, r *http.Request) {
		h := hourOf(r.URL.Path)
		body, b64md5, b64crc := gzForHour(h)
		setHash(w, h, b64md5, b64crc)
		if r.Method == http.MethodHead {
			return
		}
		w.Write(body)
	})
	mux.HandleFunc("/_bulk", func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		lines := strings.Split(strings.TrimRight(string(raw), "\n"), "\n")
		n := 0
		m.mu.Lock()
		for i := 1; i < len(lines); i += 2 {
			var doc map[string]interface{}
			if json.Unmarshal([]byte(lines[i]), &doc) == nil {
				if id, ok := doc["id"].(string); ok {
					m.indexedIDs[id] = true
				}
			}
			n++
		}
		m.mu.Unlock()
		items := make([]map[string]interface{}, n)
		for i := range items {
			items[i] = map[string]interface{}{"index": map[string]interface{}{"status": 201}}
		}
		json.NewEncoder(w).Encode(map[string]interface{}{"errors": false, "items": items})
	})
	m.srv = httptest.NewServer(mux)
	t.Cleanup(m.srv.Close)
	return m
}

func (m *mockHost) indexed(id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.indexedIDs[id]
}

func (m *mockHost) run(t *testing.T, requireValidation string) (*Stats, error) {
	t.Helper()
	client, err := discover.NewClient(discover.ClientConfig{Host: m.srv.URL, Auth: discover.AuthNone, MaxRetries: 0})
	if err != nil {
		t.Fatal(err)
	}
	cfg := StreamConfig{
		URLPattern:        m.srv.URL + "/data/{date}-{hour}.json.gz",
		StartDate:         "2024-01-01",
		EndDate:           "2024-01-01",
		BatchSize:         5000,
		Workers:           4,
		Ingest:            minimalIngestConfig(),
		RequireValidation: requireValidation,
	}
	return RunStream(context.Background(), client, cfg)
}

func TestRunStreamStrictMissingAborts(t *testing.T) {
	m := newMockHost(t)
	m.omitHashHour = 5
	_, err := m.run(t, "md5")
	if err == nil || !strings.Contains(err.Error(), "missing") {
		t.Fatalf("expected missing-checksum abort, got %v", err)
	}
	for h := 0; h < 24; h++ {
		if m.indexed(fmt.Sprintf("h%d", h)) {
			t.Errorf("hour %d ingested despite strict missing abort", h)
		}
	}
}

func TestRunStreamStrictMismatchAborts(t *testing.T) {
	m := newMockHost(t)
	m.corruptHashHour = 7
	_, err := m.run(t, "md5")
	if err == nil || !strings.Contains(err.Error(), "mismatch") {
		t.Fatalf("expected mismatch abort, got %v", err)
	}
	if m.indexed("h7") {
		t.Error("corrupt hour 7 ingested despite strict mismatch")
	}
}

func TestRunStreamStrictMismatchCRC32C(t *testing.T) {
	m := newMockHost(t)
	m.corruptHashHour = 7
	_, err := m.run(t, "crc32c")
	if err == nil || !strings.Contains(err.Error(), "mismatch") {
		t.Fatalf("expected crc32c mismatch abort, got %v", err)
	}
	if m.indexed("h7") {
		t.Error("corrupt hour 7 ingested despite strict crc32c mismatch")
	}
}

func TestRunStreamStrictAllValidMD5(t *testing.T) {
	m := newMockHost(t)
	stats, err := m.run(t, "md5")
	if err != nil {
		t.Fatalf("strict md5 all-valid should succeed: %v", err)
	}
	for h := 0; h < 24; h++ {
		if !m.indexed(fmt.Sprintf("h%d", h)) {
			t.Errorf("hour %d not ingested", h)
		}
	}
	if stats.DocsIndexed != 24 {
		t.Errorf("DocsIndexed: got %d want 24", stats.DocsIndexed)
	}
}

func TestRunStreamStrictAllValidCRC32C(t *testing.T) {
	m := newMockHost(t)
	_, err := m.run(t, "crc32c")
	if err != nil {
		t.Fatalf("strict crc32c all-valid should succeed: %v", err)
	}
	if !m.indexed("h0") || !m.indexed("h23") {
		t.Error("crc32c valid files should be ingested")
	}
}

func TestRunStreamLenientMissingIngests(t *testing.T) {
	m := newMockHost(t)
	m.omitHashHour = 5
	_, err := m.run(t, "")
	if err != nil {
		t.Fatalf("lenient should not abort on missing: %v", err)
	}
	if !m.indexed("h5") {
		t.Error("hour 5 should be ingested unvalidated in lenient mode")
	}
}

func TestRunStreamLenientMismatchSkips(t *testing.T) {
	m := newMockHost(t)
	m.corruptHashHour = 7
	_, err := m.run(t, "")
	if err != nil {
		t.Fatalf("lenient should not abort on mismatch: %v", err)
	}
	if m.indexed("h7") {
		t.Error("corrupt hour 7 should be skipped in lenient mode")
	}
	if !m.indexed("h8") {
		t.Error("valid hour 8 should still ingest after a lenient skip")
	}
}

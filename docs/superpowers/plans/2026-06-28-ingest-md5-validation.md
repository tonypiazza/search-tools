# Checksum Validation for Remote Ingest — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add checksum validation to `cluster-ingest`'s remote (`--url-pattern`) ingest using the GCS `x-goog-hash` response header, so corrupt or missing-checksum downloads never reach the cluster; gated strict by `--require-validation md5|crc32c`.

**Architecture:** Validation always runs in stream mode (best-effort md5 by default). In strict mode, Phase 1 HEADs every URL first and aborts if any lacks the required hash. Phase 2 keeps downloads sequential, hashes each file's raw bytes while streaming (a `hash.Hash` tees `resp.Body` before gzip), reads the expected digest from that GET's own `x-goog-hash`, and **buffers the file's bulk batches** — releasing to the parallel sender workers only after the digest verifies. At most one file is buffered at a time.

**Tech Stack:** Go stdlib (`crypto/md5`, `hash`, `hash/crc32` Castagnoli, `encoding/base64`, `io`, `net/http`, `sync`), `net/http/httptest`. Spec: `docs/superpowers/specs/2026-06-28-ingest-md5-validation-design.md`.

---

## Background & key facts (read before starting)

- All work is in `internal/ingest/stream.go` (+ new `internal/ingest/stream_test.go`) and CLI wiring in `cmd/cluster-ingest/main.go`. Do NOT touch `internal/ingest/ingest.go` (local mode) or `sendBulk`.
- **Checksums come from the `x-goog-hash` response header, NOT sibling `.md5` files** (verified: `<url>.md5` 404s on GH Archive). Header form, present on both HEAD and GET:
  - Go exposes it as `resp.Header["X-Goog-Hash"]` → `[]string`, typically `["crc32c=+eA3qw==", "md5=t/Pfcq4SBbvd9UQHayKGOA=="]`. Some servers send one comma-joined value; handle both.
  - Each entry is `<algo>=<base64>`; base64 of the **raw digest bytes** (md5=16 bytes, crc32c=4 bytes), NOT hex. base64 contains `=` padding → split each entry on the **first** `=`.
  - crc32c is **Castagnoli** (`crc32.MakeTable(crc32.Castagnoli)`).
- Current `stream.go` shape (verify by reading it):
  - `StreamConfig{URLPattern, StartDate, EndDate string; BatchSize, Workers int; Ingest *IngestConfig; ErrorLog *os.File}`.
  - `RunStream(ctx, client *discover.Client, cfg StreamConfig) (*Stats, error)` — generates URLs, starts `cfg.Workers` sender goroutines reading `chan bulkBatch`, then a sequential loop calls `processURL(ctx, httpClient, url, cfg, batchCh)`.
  - `processURL(ctx, httpClient *http.Client, url string, cfg StreamConfig, out chan<- bulkBatch) (skipped int, err error)` — GETs url, gzip-decodes if `.gz`, scans NDJSON, routes/filters/transforms via `cfg.Ingest`, sends `bulkBatch{body, count}` as batches fill.
  - `bulkBatch{body []byte; count int}` (in ingest.go). `Stats{Duration; FilesRead, DocsIndexed, DocsErrored, DocsSkipped, BytesSent int64; Rate float64}`.
  - Helpers present: `expandDateHourPattern`, `generateURLs`, `isTerminal`, `getNestedField`; on `cfg.Ingest`: `ShouldInclude(string) bool`, `ResolveIndex(doc) string`, `TransformDoc(doc, string) map[string]interface{}`.
- The MD5/crc32c is over the **raw downloaded bytes** (the compressed `.json.gz`): tee on `resp.Body` BEFORE gzip.
- cobra/pflag accepts `--flag value` and `--flag=value`; docs/tests use the space form.

## File structure

- `internal/ingest/stream.go` — add `RequireValidation` to `StreamConfig`; add `parseGoogHashes`, `newHasher`, `fetchHeadHashes`; refactor `processURL` to return a `fileResult` (buffered batches + the GET's parsed hashes); rewrite `RunStream` into algo-selection + optional Phase 1 HEAD + Phase 2 verify loop.
- `internal/ingest/stream_test.go` — new: unit tests for `parseGoogHashes`, `newHasher`, `fetchHeadHashes`, `processURL`; `RunStream` integration tests for strict/lenient × missing/mismatch/valid (md5 + crc32c), asserting the guarantee via a mock `_bulk` doc recorder.
- `cmd/cluster-ingest/main.go` — register `--require-validation`, validate (remote-only, value in {md5,crc32c}), pass into `StreamConfig`.
- `README.md` — document the flag.

---

## Task 1: `parseGoogHashes` + `newHasher`

**Files:**
- Modify: `internal/ingest/stream.go`
- Test: create `internal/ingest/stream_test.go`

- [ ] **Step 1: Write the failing test**

Create `internal/ingest/stream_test.go`:

```go
package ingest

import (
	"crypto/md5"
	"encoding/base64"
	"hash/crc32"
	"testing"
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
		{"split on first equals", []string{"md5=YQ=="}, // base64 with padding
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
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/ingest/ -run 'TestParseGoogHashes|TestNewHasher' -v`
Expected: FAIL — `undefined: parseGoogHashes` / `newHasher`.

- [ ] **Step 3: Write minimal implementation**

Add to `internal/ingest/stream.go`. Add imports `"crypto/md5"`, `"hash"`, `"hash/crc32"` (the file already imports `strings`, `fmt`). 

```go
// parseGoogHashes parses GCS x-goog-hash header values into {algo: base64digest}.
// Accepts both the multi-value form (["crc32c=..","md5=.."]) and a single
// comma-joined value ("crc32c=..,md5=.."). Each entry is "<algo>=<base64>";
// the base64 may contain '=' padding, so split on the FIRST '=' only.
func parseGoogHashes(values []string) map[string]string {
	out := make(map[string]string)
	for _, v := range values {
		for _, entry := range strings.Split(v, ",") {
			entry = strings.TrimSpace(entry)
			eq := strings.IndexByte(entry, '=')
			if eq <= 0 {
				continue
			}
			algo := entry[:eq]
			digest := entry[eq+1:]
			if algo != "" && digest != "" {
				out[algo] = digest
			}
		}
	}
	return out
}

// newHasher returns a hash.Hash for the named algorithm. The caller compares
// base64.StdEncoding.EncodeToString(h.Sum(nil)) against the x-goog-hash value.
func newHasher(algo string) (hash.Hash, error) {
	switch algo {
	case "md5":
		return md5.New(), nil
	case "crc32c":
		return crc32.New(crc32.MakeTable(crc32.Castagnoli)), nil
	default:
		return nil, fmt.Errorf("unsupported checksum algorithm %q", algo)
	}
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/ingest/ -run 'TestParseGoogHashes|TestNewHasher' -v`
Expected: PASS.
`go vet ./internal/ingest/`; `gofmt -l internal/ingest/stream.go internal/ingest/stream_test.go` (must print nothing; ignore pre-existing config.go/replicas.go).

- [ ] **Step 5: (do NOT commit — external)**

---

## Task 2: `fetchHeadHashes` — Phase 1 concurrent HEAD pass

**Files:**
- Modify: `internal/ingest/stream.go`
- Test: append to `internal/ingest/stream_test.go`

- [ ] **Step 1: Write the failing test**

Append to `internal/ingest/stream_test.go` (expand imports to add `context`, `net/http`, `net/http/httptest`, `sort`):

```go
func TestFetchHeadHashes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// HEAD: set x-goog-hash for a and b, none for c.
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

	// Same URLs, but requiring crc32c → only 'a' has it; b and c missing.
	presentC, missingC := fetchHeadHashes(context.Background(), srv.Client(), urls, 4, "crc32c")
	if presentC[srv.URL+"/a.json.gz"] != "+eA3qw==" {
		t.Errorf("a crc32c: got %q", presentC[srv.URL+"/a.json.gz"])
	}
	if len(missingC) != 2 {
		t.Errorf("crc32c missing: got %v want 2", missingC)
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/ingest/ -run TestFetchHeadHashes -v`
Expected: FAIL — `undefined: fetchHeadHashes`.

- [ ] **Step 3: Write minimal implementation**

Add to `internal/ingest/stream.go` (`io`, `net/http`, `sync` already imported):

```go
// fetchOneHeadHash HEADs the URL and returns the requested algo's base64 digest
// from x-goog-hash. ok=false on transport error, non-200, or algo absent.
func fetchOneHeadHash(ctx context.Context, httpClient *http.Client, url, algo string) (string, bool) {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, url, nil)
	if err != nil {
		return "", false
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return "", false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", false
	}
	hashes := parseGoogHashes(resp.Header["X-Goog-Hash"])
	digest, ok := hashes[algo]
	return digest, ok
}

// fetchHeadHashes HEADs every URL concurrently (bounded by workers) and extracts
// the required algo's digest. Returns present (url -> base64 digest) and missing
// (urls whose HEAD lacked the algo / errored / non-200).
func fetchHeadHashes(ctx context.Context, httpClient *http.Client, urls []string, workers int, algo string) (map[string]string, []string) {
	if workers <= 0 {
		workers = 4
	}
	type result struct {
		url    string
		digest string
		ok     bool
	}
	in := make(chan string)
	out := make(chan result)

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for u := range in {
				digest, ok := fetchOneHeadHash(ctx, httpClient, u, algo)
				out <- result{url: u, digest: digest, ok: ok}
			}
		}()
	}
	go func() {
		for _, u := range urls {
			in <- u
		}
		close(in)
	}()
	go func() {
		wg.Wait()
		close(out)
	}()

	present := make(map[string]string)
	var missing []string
	for r := range out {
		if r.ok {
			present[r.url] = r.digest
		} else {
			missing = append(missing, r.url)
		}
	}
	return present, missing
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/ingest/ -run TestFetchHeadHashes -v`
Then race: `go test -race ./internal/ingest/ -run 'TestFetchHeadHashes|TestParseGoogHashes|TestNewHasher' -v`
Expected: PASS, no race. `go vet` + gofmt clean on your files.

- [ ] **Step 5: (do NOT commit — external)**

---

## Task 3: Refactor `processURL` to buffer batches + compute digest

Behavior-preserving refactor: `processURL` stops sending to a channel and returns the file's batches + the GET's parsed `x-goog-hash` map + the computed digest for a given algo. `RunStream` flushes the returned batches (no validation yet — Task 4).

**Files:**
- Modify: `internal/ingest/stream.go`
- Test: append to `internal/ingest/stream_test.go`

- [ ] **Step 1: Write the failing test**

Append to `internal/ingest/stream_test.go` (add imports `bytes`, `compress/gzip`, `encoding/base64`, `strings`):

```go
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
		`{"type":"IssuesEvent","id":"3"}`, // excluded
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
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./internal/ingest/ -run TestProcessURLBuffersAndHashes -v`
Expected: FAIL — `processURL` has the old signature; `res.digest`/`res.hashes`/`res.batches` undefined.

- [ ] **Step 3: Write minimal implementation**

In `internal/ingest/stream.go` add imports `"encoding/base64"` (md5/hash/crc32 added in Task 1). Add the result type:

```go
// fileResult is the outcome of downloading and parsing one source file. Batches
// are buffered (not yet sent) so the caller can validate the digest first.
// digest is base64 of the requested algo over the raw downloaded bytes; hashes
// is the GET response's parsed x-goog-hash map (the expected values).
type fileResult struct {
	batches  []bulkBatch
	docCount int
	skipped  int
	digest   string
	hashes   map[string]string
}
```

Replace the entire existing `processURL` with this version — new signature `(ctx, httpClient, url, cfg, algo)`, no channel, returns `fileResult`; tees `resp.Body` through `newHasher(algo)` BEFORE gzip:

```go
func processURL(ctx context.Context, httpClient *http.Client, url string, cfg StreamConfig, algo string) (fileResult, error) {
	var res fileResult

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return res, err
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return res, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return res, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	res.hashes = parseGoogHashes(resp.Header["X-Goog-Hash"])

	hasher, err := newHasher(algo)
	if err != nil {
		return res, err
	}
	tee := io.TeeReader(resp.Body, hasher)

	var reader io.Reader = tee
	if strings.HasSuffix(url, ".gz") {
		gz, err := gzip.NewReader(tee)
		if err != nil {
			return res, fmt.Errorf("gzip: %w", err)
		}
		defer gz.Close()
		reader = gz
	}

	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 2*1024*1024), 2*1024*1024)

	var lines []string
	count := 0
	for scanner.Scan() {
		if ctx.Err() != nil {
			return res, ctx.Err()
		}
		line := scanner.Text()
		if line == "" {
			continue
		}
		var doc map[string]interface{}
		if err := json.Unmarshal([]byte(line), &doc); err != nil {
			res.skipped++
			continue
		}
		routeValue := ""
		if cfg.Ingest.RouteField != "" {
			if v := getNestedField(doc, cfg.Ingest.RouteField); v != nil {
				routeValue = fmt.Sprintf("%v", v)
			}
		}
		if !cfg.Ingest.ShouldInclude(routeValue) {
			res.skipped++
			continue
		}
		targetIndex := cfg.Ingest.ResolveIndex(doc)
		doc = cfg.Ingest.TransformDoc(doc, routeValue)
		docJSON, err := json.Marshal(doc)
		if err != nil {
			res.skipped++
			continue
		}
		action := fmt.Sprintf(`{"index":{"_index":"%s"}}`, targetIndex)
		lines = append(lines, action, string(docJSON))
		count++
		res.docCount++
		if count >= cfg.BatchSize {
			body := []byte(strings.Join(lines, "\n") + "\n")
			res.batches = append(res.batches, bulkBatch{body: body, count: count})
			lines = lines[:0]
			count = 0
		}
	}
	if err := scanner.Err(); err != nil {
		return res, err
	}
	if count > 0 {
		body := []byte(strings.Join(lines, "\n") + "\n")
		res.batches = append(res.batches, bulkBatch{body: body, count: count})
	}

	// Drain any remaining raw bytes so the digest covers the full file.
	_, _ = io.Copy(io.Discard, tee)

	res.digest = base64.StdEncoding.EncodeToString(hasher.Sum(nil))
	return res, nil
}
```

Update `RunStream`'s sequential loop (behavior-preserving for now: always flush, hardcode `"md5"` as the algo — Task 4 makes it conditional). Replace the loop body that calls the old `processURL(ctx, httpClient, url, cfg, batchCh)` with:

```go
	for _, url := range urls {
		if ctx.Err() != nil {
			break
		}
		res, err := processURL(ctx, httpClient, url, cfg, "md5")
		docsSkipped.Add(int64(res.skipped))
		if err != nil {
			if tty {
				fmt.Fprintf(os.Stderr, "\n  Warning: %s: %v\n", url, err)
			} else {
				fmt.Fprintf(os.Stderr, "  Warning: %s: %v\n", url, err)
			}
			filesRead.Add(1)
			continue
		}
		for _, b := range res.batches {
			select {
			case batchCh <- b:
			case <-ctx.Done():
			}
		}
		filesRead.Add(1)
		if !tty {
			elapsed := time.Since(start).Seconds()
			fmt.Fprintf(os.Stderr, "  [%5.0fs] urls: %d/%d | indexed: %d (%.0f/s) | skipped: %d | errors: %d\n",
				elapsed, filesRead.Load(), len(urls),
				docsIndexed.Load(), float64(docsIndexed.Load())/elapsed,
				docsSkipped.Load(), docsErrored.Load())
		}
	}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./internal/ingest/ -run TestProcessURLBuffersAndHashes -v`
Then whole package + build: `go test ./internal/ingest/ -count=1 && go build ./...`
Expected: PASS, builds (no other caller uses the old `processURL` signature).

- [ ] **Step 5: (do NOT commit — external)**

---

## Task 4: Validation orchestration in `RunStream`

Add `RequireValidation` field; algo selection; strict Phase 1 HEAD abort; Phase 2 verify → flush / discard+skip / abort.

**Files:**
- Modify: `internal/ingest/stream.go`
- Test: append to `internal/ingest/stream_test.go`

- [ ] **Step 1: Write the failing tests**

Append to `internal/ingest/stream_test.go`. Add imports `sync` and `github.com/aiven/cluster-assess/internal/discover`. Add a mock host that serves per-hour gz files with controllable `x-goog-hash` on HEAD and GET, plus a `_bulk` recorder:

```go
type mockHost struct {
	srv             *httptest.Server
	mu              sync.Mutex
	indexedIDs      map[string]bool
	omitHashHour    int // this hour's x-goog-hash omits the algo entirely (-1 none)
	corruptHashHour int // this hour's x-goog-hash carries a wrong md5/crc32c (-1 none)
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
	setHashHeader := func(w http.ResponseWriter, h int, b64md5, b64crc string) {
		m.mu.Lock()
		omit, corrupt := m.omitHashHour, m.corruptHashHour
		m.mu.Unlock()
		if h == omit {
			return // no x-goog-hash at all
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
		setHashHeader(w, h, b64md5, b64crc)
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
```

Then the scenarios:

```go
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
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./internal/ingest/ -run TestRunStream -v`
Expected: FAIL — `StreamConfig` has no `RequireValidation` (compile error), then strict tests fail (no validation logic).

- [ ] **Step 3: Write minimal implementation**

Add the field to `StreamConfig`:

```go
	RequireValidation string // "" = lenient md5 (warn/skip), "md5"/"crc32c" = strict (abort)
```

In `RunStream`, after the `len(urls) == 0` check and before the sender workers, add algo selection + Phase 1. The `httpClient` currently created just above the Phase 2 loop must be moved up here (exactly one declaration):

```go
	strict := cfg.RequireValidation != ""
	algo := "md5"
	if strict {
		algo = cfg.RequireValidation
	}
	httpClient := &http.Client{Timeout: 60 * time.Second}

	// Strict mode Phase 1: HEAD all URLs first; abort if any lacks the required hash.
	expectedByURL := map[string]string{}
	if strict {
		present, missing := fetchHeadHashes(ctx, httpClient, urls, cfg.Workers, algo)
		if len(missing) > 0 {
			sample := missing
			if len(sample) > 3 {
				sample = sample[:3]
			}
			return nil, fmt.Errorf("aborting: %d source file(s) missing %s checksum in x-goog-hash (e.g. %s); remove --require-validation to ingest without strict validation",
				len(missing), algo, strings.Join(sample, ", "))
		}
		expectedByURL = present
	}
```

Delete the now-duplicate `httpClient := &http.Client{Timeout: 60 * time.Second}` that sat above the old loop.

Replace the Phase 2 loop (from Task 3) with the verifying version. Note: it reads the expected digest from the GET's own `res.hashes[algo]`; the Phase-1 `expectedByURL` is used only as the strict early-abort signal (it must agree, but the authoritative compare is against the bytes actually received):

```go
	var abortErr error
	for _, url := range urls {
		if ctx.Err() != nil {
			break
		}
		res, err := processURL(ctx, httpClient, url, cfg, algo)
		docsSkipped.Add(int64(res.skipped))
		if err != nil {
			if tty {
				fmt.Fprintf(os.Stderr, "\n  Warning: %s: %v\n", url, err)
			} else {
				fmt.Fprintf(os.Stderr, "  Warning: %s: %v\n", url, err)
			}
			filesRead.Add(1)
			continue
		}

		expected, hasExpected := res.hashes[algo]
		switch {
		case !hasExpected:
			if strict {
				// Phase 1 confirmed it on HEAD; absence on GET is anomalous.
				abortErr = fmt.Errorf("aborting: %s checksum absent from GET response for %s", algo, url)
				break
			}
			fmt.Fprintf(os.Stderr, "  Warning: no %s in x-goog-hash for %s, ingesting unvalidated\n", algo, url)
		case res.digest != expected:
			if strict {
				abortErr = fmt.Errorf("aborting: %s checksum mismatch for %s (expected %s, got %s)", algo, url, expected, res.digest)
				break
			}
			fmt.Fprintf(os.Stderr, "  Warning: %s mismatch for %s (expected %s, got %s), skipping file\n", algo, url, expected, res.digest)
			docsSkipped.Add(int64(res.docCount))
			filesRead.Add(1)
			continue
		}
		if abortErr != nil {
			break
		}

		for _, b := range res.batches {
			select {
			case batchCh <- b:
			case <-ctx.Done():
			}
		}
		filesRead.Add(1)
		if !tty {
			elapsed := time.Since(start).Seconds()
			fmt.Fprintf(os.Stderr, "  [%5.0fs] urls: %d/%d | indexed: %d (%.0f/s) | skipped: %d | errors: %d\n",
				elapsed, filesRead.Load(), len(urls),
				docsIndexed.Load(), float64(docsIndexed.Load())/elapsed,
				docsSkipped.Load(), docsErrored.Load())
		}
	}

	close(batchCh)
	senderWg.Wait()
	close(done)

	if abortErr != nil {
		return nil, abortErr
	}
```

> IMPORTANT (channel-close safety): the original post-loop `close(batchCh); senderWg.Wait(); close(done)` block must now exist EXACTLY ONCE — it is the block shown above, before the `abortErr` check. Remove the old one. A second close panics. Also note the inner `break` inside `switch` only breaks the switch — the code uses an explicit `if abortErr != nil { break }` right after the switch to break the for-loop. Verify both abort paths set `abortErr` and then break the loop, leaving `res.batches` unsent.

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./internal/ingest/ -run TestRunStream -v`  (all 6 scenarios)
Then: `go test -race ./internal/ingest/ -count=1`
Expected: PASS, no race.

- [ ] **Step 5: (do NOT commit — external)**

---

## Task 5: CLI flag wiring + README

**Files:**
- Modify: `cmd/cluster-ingest/main.go`
- Test: create `cmd/cluster-ingest/main_test.go`
- Modify: `README.md`

- [ ] **Step 1: Write the failing test**

Create `cmd/cluster-ingest/main_test.go`:

```go
package main

import "testing"

func TestValidateValidationFlag(t *testing.T) {
	cases := []struct {
		name       string
		value      string
		streamMode bool
		wantErr    bool
	}{
		{"empty ok local", "", false, false},
		{"empty ok stream", "", true, false},
		{"md5 ok stream", "md5", true, false},
		{"crc32c ok stream", "crc32c", true, false},
		{"md5 rejected local", "md5", false, true},
		{"unknown value", "sha1", true, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateValidationFlag(tc.value, tc.streamMode)
			if tc.wantErr && err == nil {
				t.Error("expected error, got nil")
			}
			if !tc.wantErr && err != nil {
				t.Errorf("unexpected error: %v", err)
			}
		})
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./cmd/cluster-ingest/ -run TestValidateValidationFlag -v`
Expected: FAIL — `undefined: validateValidationFlag`.

- [ ] **Step 3: Write minimal implementation**

In `cmd/cluster-ingest/main.go`, register the flag (after the `--end` flag, ~line 37):

```go
	cmd.Flags().String("require-validation", "", "Require checksum validation of remote files: 'md5' or 'crc32c' (aborts on any missing checksum or mismatch). Only valid with --url-pattern.")
```

Add the helper (package-level):

```go
// validateValidationFlag checks the --require-validation value and that it is
// only used in remote (stream) mode.
func validateValidationFlag(value string, streamMode bool) error {
	if value == "" {
		return nil
	}
	if value != "md5" && value != "crc32c" {
		return fmt.Errorf("invalid --require-validation %q: only 'md5' or 'crc32c' is supported", value)
	}
	if !streamMode {
		return fmt.Errorf("--require-validation only applies to --url-pattern (remote) ingestion")
	}
	return nil
}
```

Read the flag with the others (~line 68):

```go
	requireValidation, _ := cmd.Flags().GetString("require-validation")
```

Call the validator after the existing `--start/--end` paired check (~line 90):

```go
	if err := validateValidationFlag(requireValidation, streamMode); err != nil {
		return err
	}
```

Add to the `streamCfg := ingest.StreamConfig{...}` literal (~line 177):

```go
			RequireValidation: requireValidation,
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./cmd/cluster-ingest/ -run TestValidateValidationFlag -v`
Then `go build ./...`.
Expected: PASS, builds.

- [ ] **Step 5: Update README**

In `README.md`, in the cluster-ingest stream-mode section (near the `--url-pattern` examples), add:

```markdown
Add `--require-validation md5` (or `crc32c`) to abort the run if any remote
source file is missing its checksum or fails verification. Checksums come from
the GCS `x-goog-hash` response header; in strict mode all files are HEAD-checked
before any data is downloaded. Applies to `--url-pattern` mode only. Without the
flag, files are still validated against their md5 best-effort (mismatches are
warned and skipped).
```

- [ ] **Step 6: (do NOT commit — external)**

---

## Task 6: Full verification

- [ ] **Step 1:** `go test -race ./... -count=1` — all packages PASS.
- [ ] **Step 2:** `go vet ./... && make build` — vet clean; binaries build.
- [ ] **Step 3:** `gofmt -l internal/ingest/stream.go internal/ingest/stream_test.go cmd/cluster-ingest/main.go cmd/cluster-ingest/main_test.go` — prints nothing.
- [ ] **Step 4: CLI smoke (flag rejection):**
  - `./bin/cluster-ingest --url-pattern 'http://x/{date}-{hour}.json.gz' --start 2024-01-01 --end 2024-01-01 --config /dev/null --require-validation sha1 2>&1 | head -3` → errors `invalid --require-validation "sha1"`.
  - The local-mode rejection is covered deterministically by the Task 5 unit test (a real run needs a valid config); rely on the unit test.

---

## Self-review notes

- **Spec coverage:** header-based checksums via `parseGoogHashes` (T1); algo hashers md5+crc32c via `newHasher` (T1); strict Phase-1 HEAD-all-first + abort-on-missing via `fetchHeadHashes` (T2, T4); hash-while-streaming over raw bytes via TeeReader before gzip + buffer-then-release (T3); verify/flush/discard/abort + lenient warn/skip (T4); flag md5|crc32c, remote-only (T5); guarantee asserted via mock `_bulk` doc recorder (T4).
- **Type consistency:** `parseGoogHashes([]string) map[string]string`, `newHasher(string)(hash.Hash,error)`, `fetchHeadHashes(ctx,*http.Client,[]string,int,string)(map[string]string,[]string)`, `fileResult{batches []bulkBatch; docCount,skipped int; digest string; hashes map[string]string}`, `processURL(ctx,*http.Client,string,StreamConfig,string)(fileResult,error)`, `StreamConfig.RequireValidation string`, `validateValidationFlag(string,bool) error` — consistent across tasks.
- **Channel-close safety (T4):** post-loop close block must appear exactly once; the switch's `break` only exits the switch, so an explicit `if abortErr != nil { break }` exits the loop. Flag in review.
- **Deferred (YAGNI):** local-mode validation, algos beyond md5/crc32c, caching, parallel downloads.

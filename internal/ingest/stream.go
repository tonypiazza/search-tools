package ingest

import (
	"bufio"
	"compress/gzip"
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aiven/cluster-assess/internal/discover"
)

// StreamConfig controls URL-based streaming ingestion.
type StreamConfig struct {
	URLPattern        string // URL with {date} and {hour} placeholders
	StartDate         string // YYYY-MM-DD
	EndDate           string // YYYY-MM-DD
	BatchSize         int
	Workers           int
	Ingest            *IngestConfig
	ErrorLog          *os.File
	RequireValidation string // "" = lenient md5 (warn/skip), "md5"/"crc32c" = strict (abort)
}

// RunStream performs bulk ingestion by downloading files from URLs.
func RunStream(ctx context.Context, client *discover.Client, cfg StreamConfig) (*Stats, error) {
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 5000
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 4
	}

	// Generate URL list
	urls, err := generateURLs(cfg.URLPattern, cfg.StartDate, cfg.EndDate)
	if err != nil {
		return nil, fmt.Errorf("generating URLs: %w", err)
	}

	if len(urls) == 0 {
		return nil, fmt.Errorf("no URLs generated for date range %s to %s", cfg.StartDate, cfg.EndDate)
	}

	strict := cfg.RequireValidation != ""
	algo := "md5"
	if strict {
		algo = cfg.RequireValidation
	}
	httpClient := &http.Client{Timeout: 60 * time.Second}

	// Strict mode Phase 1: HEAD all URLs first; abort if any lacks the required hash.
	// This makes strict mode hit each URL twice — the HEAD sweep here (to abort
	// before any ingest if a checksum is missing), then the GET in Phase 2 whose
	// own x-goog-hash is the authoritative compare.
	if strict {
		_, missing := fetchHeadHashes(ctx, httpClient, urls, cfg.Workers, algo)
		if len(missing) > 0 {
			sample := missing
			if len(sample) > 3 {
				sample = sample[:3]
			}
			return nil, fmt.Errorf("aborting: %d source file(s) missing %s checksum in x-goog-hash (e.g. %s); remove --require-validation to ingest without strict validation",
				len(missing), algo, strings.Join(sample, ", "))
		}
	}

	var (
		docsIndexed atomic.Int64
		docsErrored atomic.Int64
		docsSkipped atomic.Int64
		bytesSent   atomic.Int64
		filesRead   atomic.Int64
	)

	start := time.Now()

	// Sender workers
	batchCh := make(chan bulkBatch, cfg.Workers*2)
	var senderWg sync.WaitGroup
	for i := 0; i < cfg.Workers; i++ {
		senderWg.Add(1)
		go func() {
			defer senderWg.Done()
			for b := range batchCh {
				if ctx.Err() != nil {
					return
				}
				indexed, errored := sendBulk(ctx, client, b.body, cfg.ErrorLog)
				docsIndexed.Add(int64(indexed))
				docsErrored.Add(int64(errored))
				bytesSent.Add(int64(len(b.body)))
			}
		}()
	}

	// Progress reporter (terminal only — file mode logs per URL completion)
	done := make(chan struct{})
	tty := isTerminal()
	if tty {
		go func() {
			ticker := time.NewTicker(5 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-done:
					return
				case <-ticker.C:
					elapsed := time.Since(start).Seconds()
					fmt.Fprintf(os.Stderr, "\r  [%5.0fs] urls: %d/%d | indexed: %d (%.0f/s) | skipped: %d | errors: %d",
						elapsed, filesRead.Load(), len(urls),
						docsIndexed.Load(), float64(docsIndexed.Load())/elapsed,
						docsSkipped.Load(), docsErrored.Load())
				}
			}
		}()
	}

	// Download and process each URL sequentially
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

		// Validate against the GET response's own x-goog-hash.
		expected, hasExpected := res.hashes[algo]
		if !hasExpected {
			if strict {
				abortErr = fmt.Errorf("aborting: %s checksum absent from GET response for %s", algo, url)
				break
			}
			fmt.Fprintf(os.Stderr, "  Warning: no %s in x-goog-hash for %s, ingesting unvalidated\n", algo, url)
		} else if res.digest != expected {
			if strict {
				abortErr = fmt.Errorf("aborting: %s checksum mismatch for %s (expected %s, got %s)", algo, url, expected, res.digest)
				break
			}
			fmt.Fprintf(os.Stderr, "  Warning: %s mismatch for %s (expected %s, got %s), skipping file\n", algo, url, expected, res.digest)
			docsSkipped.Add(int64(res.docCount))
			filesRead.Add(1)
			continue
		}

		flushed := true
		for _, b := range res.batches {
			select {
			case batchCh <- b:
			case <-ctx.Done():
				flushed = false
			}
			if !flushed {
				break
			}
		}
		if !flushed {
			break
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

	duration := time.Since(start)
	total := docsIndexed.Load()

	if tty {
		fmt.Fprintf(os.Stderr, "\r%s\r", strings.Repeat(" ", 120))
	}

	return &Stats{
		Duration:    duration,
		FilesRead:   filesRead.Load(),
		DocsIndexed: total,
		DocsErrored: docsErrored.Load(),
		DocsSkipped: docsSkipped.Load(),
		BytesSent:   bytesSent.Load(),
		Rate:        float64(total) / duration.Seconds(),
	}, nil
}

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

func generateURLs(pattern, startDate, endDate string) ([]string, error) {
	return expandDateHourPattern(pattern, startDate, endDate)
}

// expandDateHourPattern expands {date}, {hour}, and {hh} placeholders across the
// inclusive date range. {date} → YYYY-MM-DD, {hour} → 0..23 (unpadded),
// {hh} → 00..23 (zero-padded).
func expandDateHourPattern(pattern, startDate, endDate string) ([]string, error) {
	if startDate == "" || endDate == "" {
		return nil, fmt.Errorf("--start and --end are required when using {date}/{hour}/{hh} placeholders")
	}
	start, err := time.Parse("2006-01-02", startDate)
	if err != nil {
		return nil, fmt.Errorf("invalid start date %q: use YYYY-MM-DD", startDate)
	}
	end, err := time.Parse("2006-01-02", endDate)
	if err != nil {
		return nil, fmt.Errorf("invalid end date %q: use YYYY-MM-DD", endDate)
	}
	if end.Before(start) {
		return nil, fmt.Errorf("end date must be on or after start date")
	}

	var out []string
	for d := start; !d.After(end); d = d.AddDate(0, 0, 1) {
		dateStr := d.Format("2006-01-02")
		for hour := 0; hour < 24; hour++ {
			s := strings.ReplaceAll(pattern, "{date}", dateStr)
			s = strings.ReplaceAll(s, "{hour}", fmt.Sprintf("%d", hour))
			s = strings.ReplaceAll(s, "{hh}", fmt.Sprintf("%02d", hour))
			out = append(out, s)
		}
	}
	return out, nil
}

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

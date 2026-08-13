// Package ingest provides high-performance bulk data loading into Elasticsearch/OpenSearch clusters.
package ingest

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aiven/cluster-assess/internal/discover"
)

// isTerminal returns true if stderr is connected to a terminal.
func isTerminal() bool {
	fi, err := os.Stderr.Stat()
	if err != nil {
		return false
	}
	return fi.Mode()&os.ModeCharDevice != 0
}

// bulkBatch represents a ready-to-send bulk request payload.
type bulkBatch struct {
	body  []byte
	count int
}

// Config controls bulk ingestion behavior.
type Config struct {
	SourcePattern string // Glob pattern for local files, or template with {date}/{hour}/{hh} when StartDate/EndDate are set
	StartDate     string // YYYY-MM-DD; when set with EndDate, SourcePattern is treated as a date/hour template
	EndDate       string // YYYY-MM-DD
	BatchSize     int
	Workers       int
	Ingest        *IngestConfig
	ErrorLog      *os.File
}

// Stats holds ingestion statistics.
type Stats struct {
	Duration    time.Duration
	FilesRead   int64
	DocsIndexed int64
	DocsErrored int64
	DocsSkipped int64
	BytesSent   int64
	Rate        float64
}

// Run performs bulk ingestion from source files into the cluster.
func Run(ctx context.Context, client *discover.Client, cfg Config) (*Stats, error) {
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 5000
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 4
	}

	// Resolve files: either expand {date}/{hour}/{hh} across a date range, or treat as a glob.
	var files []string
	if cfg.StartDate != "" || cfg.EndDate != "" {
		expanded, err := expandDateHourPattern(cfg.SourcePattern, cfg.StartDate, cfg.EndDate)
		if err != nil {
			return nil, err
		}
		for _, p := range expanded {
			if _, err := os.Stat(p); err == nil {
				files = append(files, p)
			}
		}
		if len(files) == 0 {
			return nil, fmt.Errorf("no files found expanding %s over %s..%s", cfg.SourcePattern, cfg.StartDate, cfg.EndDate)
		}
	} else {
		matched, err := filepath.Glob(cfg.SourcePattern)
		if err != nil {
			return nil, fmt.Errorf("globbing source files: %w", err)
		}
		if len(matched) == 0 {
			return nil, fmt.Errorf("no files matching %s", cfg.SourcePattern)
		}
		files = matched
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

	// Progress reporter (terminal only — file mode logs per file completion)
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
					fmt.Fprintf(os.Stderr, "\r  [%5.0fs] files: %d/%d | indexed: %d (%.0f/s) | skipped: %d | errors: %d",
						elapsed, filesRead.Load(), len(files),
						docsIndexed.Load(), float64(docsIndexed.Load())/elapsed,
						docsSkipped.Load(), docsErrored.Load())
				}
			}
		}()
	}

	// Read files and produce batches
	for _, file := range files {
		if ctx.Err() != nil {
			break
		}
		skipped, err := processFile(ctx, file, cfg, batchCh)
		docsSkipped.Add(int64(skipped))
		if err != nil {
			if tty {
				fmt.Fprintf(os.Stderr, "\n  Warning: %s: %v\n", filepath.Base(file), err)
			} else {
				fmt.Fprintf(os.Stderr, "  Warning: %s: %v\n", filepath.Base(file), err)
			}
		}
		filesRead.Add(1)
		if !tty {
			elapsed := time.Since(start).Seconds()
			fmt.Fprintf(os.Stderr, "  [%5.0fs] files: %d/%d | indexed: %d (%.0f/s) | skipped: %d | errors: %d\n",
				elapsed, filesRead.Load(), len(files),
				docsIndexed.Load(), float64(docsIndexed.Load())/elapsed,
				docsSkipped.Load(), docsErrored.Load())
		}
	}

	close(batchCh)
	senderWg.Wait()
	close(done)

	duration := time.Since(start)
	total := docsIndexed.Load()

	if tty {
		fmt.Fprintf(os.Stderr, "\r%s\r", strings.Repeat(" ", 100)) // clear progress line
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

func processFile(ctx context.Context, path string, cfg Config, out chan<- bulkBatch) (skipped int, err error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	var reader io.Reader = f
	if strings.HasSuffix(path, ".gz") {
		gz, err := gzip.NewReader(f)
		if err != nil {
			return 0, fmt.Errorf("gzip open: %w", err)
		}
		defer gz.Close()
		reader = gz
	}

	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 2*1024*1024), 2*1024*1024) // 2MB line buffer

	var lines []string
	count := 0

	for scanner.Scan() {
		if ctx.Err() != nil {
			return skipped, ctx.Err()
		}

		line := scanner.Text()
		if line == "" {
			continue
		}

		var doc map[string]interface{}
		if err := json.Unmarshal([]byte(line), &doc); err != nil {
			skipped++
			continue
		}

		// Get event type for routing
		routeValue := ""
		if cfg.Ingest.RouteField != "" {
			if v := getNestedField(doc, cfg.Ingest.RouteField); v != nil {
				routeValue = fmt.Sprintf("%v", v)
			}
		}

		// Check if this type should be included
		if !cfg.Ingest.ShouldInclude(routeValue) {
			skipped++
			continue
		}

		// Resolve index name from pattern
		targetIndex := cfg.Ingest.ResolveIndex(doc)

		// Transform the document
		doc = cfg.Ingest.TransformDoc(doc, routeValue)

		docJSON, err := json.Marshal(doc)
		if err != nil {
			skipped++
			continue
		}

		action := fmt.Sprintf(`{"index":{"_index":"%s"}}`, targetIndex)
		lines = append(lines, action, string(docJSON))
		count++

		if count >= cfg.BatchSize {
			body := []byte(strings.Join(lines, "\n") + "\n")
			select {
			case out <- bulkBatch{body: body, count: count}:
			case <-ctx.Done():
				return skipped, ctx.Err()
			}
			lines = lines[:0]
			count = 0
		}
	}

	// Flush remaining
	if count > 0 {
		body := []byte(strings.Join(lines, "\n") + "\n")
		select {
		case out <- bulkBatch{body: body, count: count}:
		case <-ctx.Done():
			return skipped, ctx.Err()
		}
	}

	return skipped, scanner.Err()
}

func sendBulk(ctx context.Context, client *discover.Client, body []byte, errorLog *os.File) (indexed, errored int) {
	respBody, err := client.Post(ctx, "/_bulk", strings.NewReader(string(body)))
	if err != nil {
		lineCount := strings.Count(string(body), "\n")
		return 0, lineCount / 2
	}

	var resp struct {
		Errors bool `json:"errors"`
		Items  []struct {
			Index struct {
				Status int             `json:"status"`
				Error  json.RawMessage `json:"error,omitempty"`
			} `json:"index"`
		} `json:"items"`
	}

	if err := json.Unmarshal(respBody, &resp); err != nil {
		lineCount := strings.Count(string(body), "\n")
		return lineCount / 2, 0
	}

	for _, item := range resp.Items {
		if item.Index.Status >= 200 && item.Index.Status < 300 {
			indexed++
		} else {
			errored++
			if errorLog != nil && item.Index.Error != nil {
				fmt.Fprintf(errorLog, "{\"status\":%d,\"error\":%s}\n", item.Index.Status, item.Index.Error)
			}
		}
	}
	return indexed, errored
}

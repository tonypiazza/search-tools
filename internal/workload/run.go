package workload

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aiven/cluster-assess/internal/discover"
)

// Config controls workload generation.
type Config struct {
	WriteRate       int  // Target docs/sec
	ReadRate        int  // Target queries/sec
	Workers         int  // Concurrent workers
	BurstMultiplier int  // Burst rate multiplier (0 = no bursting)
	IDPrefix        string // Written docs get id and _id <IDPrefix>-<n>; empty lets the cluster auto-generate _id
	Plan            *Plan
}

// Stats holds workload execution statistics.
type Stats struct {
	Duration         time.Duration
	DocsIndexed      int64
	LastID           string // Highest ID assigned to a written doc (assigned even if the write failed); empty with auto IDs
	QueriesExecuted  int64
	WriteErrors      int64
	ReadErrors       int64
	ActualWriteRate  float64
	ActualReadRate   float64
	AvgWriteLatency  time.Duration
	AvgReadLatency   time.Duration
}

// Run executes the workload until the context is cancelled or duration expires.
func Run(ctx context.Context, client *discover.Client, config Config) (*Stats, error) {
	if config.Workers < 1 {
		config.Workers = 1
	}

	var (
		docsIndexed     atomic.Int64
		queriesExecuted atomic.Int64
		writeErrors     atomic.Int64
		readErrors      atomic.Int64
		writeLatencySum atomic.Int64 // nanoseconds
		readLatencySum  atomic.Int64
		nextID          atomic.Int64
	)

	start := time.Now()
	var wg sync.WaitGroup

	// Writer workers
	writeWorkers := config.Workers / 2
	if writeWorkers < 1 {
		writeWorkers = 1
	}
	if config.WriteRate == 0 {
		writeWorkers = 0
	}

	// Reader workers
	readWorkers := config.Workers - writeWorkers
	if config.ReadRate == 0 {
		readWorkers = 0
		writeWorkers = config.Workers
	}

	// Write rate per worker
	writeRatePerWorker := config.WriteRate / max(writeWorkers, 1)
	readRatePerWorker := config.ReadRate / max(readWorkers, 1)

	// Start write workers
	for i := 0; i < writeWorkers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			runWriter(ctx, client, config.Plan, writeRatePerWorker, config.BurstMultiplier, config.IDPrefix, &nextID, &docsIndexed, &writeErrors, &writeLatencySum)
		}(i)
	}

	// Start read workers
	for i := 0; i < readWorkers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			runReader(ctx, client, config.Plan, readRatePerWorker, config.BurstMultiplier, &queriesExecuted, &readErrors, &readLatencySum)
		}(i)
	}

	// Progress reporter
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				elapsed := time.Since(start).Seconds()
				fmt.Printf("\r  [%5.0fs] indexed: %d (%.0f/s) | queries: %d (%.0f/s) | errors: w=%d r=%d",
					elapsed,
					docsIndexed.Load(), float64(docsIndexed.Load())/elapsed,
					queriesExecuted.Load(), float64(queriesExecuted.Load())/elapsed,
					writeErrors.Load(), readErrors.Load())
			}
		}
	}()

	wg.Wait()

	duration := time.Since(start)
	totalDocs := docsIndexed.Load()
	totalQueries := queriesExecuted.Load()

	var avgWriteLat, avgReadLat time.Duration
	if totalDocs > 0 {
		avgWriteLat = time.Duration(writeLatencySum.Load() / totalDocs)
	}
	if totalQueries > 0 {
		avgReadLat = time.Duration(readLatencySum.Load() / totalQueries)
	}

	return &Stats{
		Duration:         duration,
		DocsIndexed:      totalDocs,
		LastID:           lastID(config.IDPrefix, nextID.Load()),
		QueriesExecuted:  totalQueries,
		WriteErrors:      writeErrors.Load(),
		ReadErrors:       readErrors.Load(),
		ActualWriteRate:  float64(totalDocs) / duration.Seconds(),
		ActualReadRate:   float64(totalQueries) / duration.Seconds(),
		AvgWriteLatency:  avgWriteLat,
		AvgReadLatency:   avgReadLat,
	}, nil
}

func runWriter(ctx context.Context, client *discover.Client, plan *Plan, targetRate int, burstMultiplier int, idPrefix string, nextID *atomic.Int64, docs *atomic.Int64, errors *atomic.Int64, latencySum *atomic.Int64) {
	if targetRate <= 0 {
		return
	}

	batchSize := 50
	baseInterval := time.Duration(float64(time.Second) * float64(batchSize) / float64(targetRate))

	ticker := time.NewTicker(baseInterval)
	defer ticker.Stop()

	// Burst state
	bursting := false
	var burstUntil time.Time
	var nextBurstCheck time.Time

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// Check burst transitions
			now := time.Now()
			if burstMultiplier > 0 {
				if bursting && now.After(burstUntil) {
					// End burst
					bursting = false
					ticker.Reset(baseInterval)
					nextBurstCheck = now.Add(time.Duration(10+rand.Intn(30)) * time.Second)
				} else if !bursting && now.After(nextBurstCheck) {
					// Randomly decide to burst (20% chance each check)
					if rand.Intn(5) == 0 {
						bursting = true
						burstDuration := time.Duration(5+rand.Intn(15)) * time.Second
						burstUntil = now.Add(burstDuration)
						burstInterval := baseInterval / time.Duration(burstMultiplier)
						ticker.Reset(burstInterval)
					}
					nextBurstCheck = now.Add(time.Duration(5+rand.Intn(10)) * time.Second)
				}
			}

			if ctx.Err() != nil {
				return
			}

			start := time.Now()
			// Finish a batch already sent when the run ends: aborting it loses its count while the cluster may still apply it.
			n, err := indexBatch(context.WithoutCancel(ctx), client, plan, batchSize, idPrefix, nextID)
			latency := time.Since(start)

			docs.Add(int64(n))
			latencySum.Add(int64(latency) * int64(n) / int64(max(n, 1)))
			if err != nil {
				errors.Add(1)
			}
		}
	}
}

func runReader(ctx context.Context, client *discover.Client, plan *Plan, targetRate int, burstMultiplier int, queries *atomic.Int64, errors *atomic.Int64, latencySum *atomic.Int64) {
	if targetRate <= 0 {
		return
	}

	baseInterval := time.Duration(float64(time.Second) / float64(targetRate))
	ticker := time.NewTicker(baseInterval)
	defer ticker.Stop()

	// Burst state
	bursting := false
	var burstUntil time.Time
	var nextBurstCheck time.Time

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// Check burst transitions
			now := time.Now()
			if burstMultiplier > 0 {
				if bursting && now.After(burstUntil) {
					bursting = false
					ticker.Reset(baseInterval)
					nextBurstCheck = now.Add(time.Duration(10+rand.Intn(30)) * time.Second)
				} else if !bursting && now.After(nextBurstCheck) {
					if rand.Intn(5) == 0 {
						bursting = true
						burstDuration := time.Duration(5+rand.Intn(15)) * time.Second
						burstUntil = now.Add(burstDuration)
						burstInterval := baseInterval / time.Duration(burstMultiplier)
						ticker.Reset(burstInterval)
					}
					nextBurstCheck = now.Add(time.Duration(5+rand.Intn(10)) * time.Second)
				}
			}

			start := time.Now()
			err := executeQuery(ctx, client, plan)
			latency := time.Since(start)

			queries.Add(1)
			latencySum.Add(int64(latency))
			if err != nil {
				errors.Add(1)
			}
		}
	}
}

func indexBatch(ctx context.Context, client *discover.Client, plan *Plan, batchSize int, idPrefix string, nextID *atomic.Int64) (int, error) {
	if len(plan.SampleDocs) == 0 {
		return 0, fmt.Errorf("no sample docs available")
	}

	body := buildBulkBody(plan, batchSize, idPrefix, nextID)

	var resp struct {
		Errors bool `json:"errors"`
		Items  []struct {
			Index struct {
				Status int `json:"status"`
			} `json:"index"`
		} `json:"items"`
	}

	err := client.PostJSON(ctx, "/_bulk", bytes.NewReader([]byte(body)), &resp)
	if err != nil {
		return 0, err
	}

	indexed := 0
	for _, item := range resp.Items {
		if item.Index.Status >= 200 && item.Index.Status < 300 {
			indexed++
		}
	}
	return indexed, nil
}

func executeQuery(ctx context.Context, client *discover.Client, plan *Plan) error {
	if len(plan.IndexGroups) == 0 {
		return fmt.Errorf("no index groups available")
	}

	// Pick a random index group
	group := plan.IndexGroups[rand.Intn(len(plan.IndexGroups))]

	if len(group.SearchableFields) == 0 || len(group.Indices) == 0 {
		return fmt.Errorf("no searchable fields in group %s", group.Prefix)
	}

	// Pick a random index within the group and a field from that group's mapping
	index := group.Indices[rand.Intn(len(group.Indices))]
	field := group.SearchableFields[rand.Intn(len(group.SearchableFields))]

	// Generate a query using sample docs from this group
	query := buildQuery(field, group.SampleDocs)

	body, _ := json.Marshal(map[string]interface{}{
		"size":  10,
		"query": query,
	})

	var resp struct {
		Hits struct {
			Total struct {
				Value int `json:"value"`
			} `json:"total"`
		} `json:"hits"`
	}

	return client.PostJSON(ctx, "/"+index+"/_search", bytes.NewReader(body), &resp)
}

func buildQuery(field Field, sampleDocs []map[string]interface{}) map[string]interface{} {
	// Try to extract a real value from sample docs
	var sampleValue interface{}
	for _, doc := range sampleDocs {
		if v := getNestedValue(doc, field.Path); v != nil {
			sampleValue = v
			break
		}
	}

	switch field.Type {
	case "keyword":
		if sampleValue != nil {
			return map[string]interface{}{
				"term": map[string]interface{}{field.Path: sampleValue},
			}
		}
		return map[string]interface{}{"match_all": map[string]interface{}{}}

	case "text":
		if s, ok := sampleValue.(string); ok && len(s) > 0 {
			words := strings.Fields(s)
			if len(words) > 2 {
				words = words[:2]
			}
			return map[string]interface{}{
				"match": map[string]interface{}{field.Path: strings.Join(words, " ")},
			}
		}
		return map[string]interface{}{"match_all": map[string]interface{}{}}

	case "date":
		return map[string]interface{}{
			"range": map[string]interface{}{
				field.Path: map[string]interface{}{
					"gte": "now-7d",
					"lte": "now",
				},
			},
		}

	case "long", "integer", "float", "double":
		return map[string]interface{}{
			"range": map[string]interface{}{
				field.Path: map[string]interface{}{
					"gte": 0,
					"lte": 1000,
				},
			},
		}

	case "boolean":
		return map[string]interface{}{
			"term": map[string]interface{}{field.Path: rand.Intn(2) == 0},
		}

	default:
		return map[string]interface{}{"match_all": map[string]interface{}{}}
	}
}

// buildBulkBody returns batchSize index actions for mutated sample docs. Each doc gets a new
// id that is also its _id, so a replay of the same write overwrites rather than duplicates.
// With an empty idPrefix the action omits _id and the cluster auto-generates it, matching
// sources that index without explicit IDs (append-only, no per-doc version lookup).
func buildBulkBody(plan *Plan, batchSize int, idPrefix string, nextID *atomic.Int64) string {
	var lines []string
	for i := 0; i < batchSize; i++ {
		doc := mutateDoc(plan.SampleDocs[rand.Intn(len(plan.SampleDocs))])
		meta := map[string]string{"_index": plan.WriteIndex}
		if idPrefix != "" {
			id := docID(idPrefix, nextID.Add(1))
			doc["id"] = id
			meta["_id"] = id
		}
		action, _ := json.Marshal(map[string]map[string]string{"index": meta})
		docJSON, _ := json.Marshal(doc)
		lines = append(lines, string(action), string(docJSON))
	}
	return strings.Join(lines, "\n") + "\n"
}

func docID(prefix string, n int64) string {
	return fmt.Sprintf("%s-%d", prefix, n)
}

func lastID(prefix string, n int64) string {
	if prefix == "" {
		return ""
	}
	return docID(prefix, n)
}

func mutateDoc(original map[string]interface{}) map[string]interface{} {
	doc := make(map[string]interface{})
	for k, v := range original {
		doc[k] = v
	}
	// Update timestamp to now
	doc["created_at"] = time.Now().UTC().Format(time.RFC3339)
	// The copied id belongs to the sample doc; buildBulkBody assigns a new one unless IDs are auto-generated.
	delete(doc, "id")
	return doc
}

func getNestedValue(doc map[string]interface{}, path string) interface{} {
	parts := strings.Split(path, ".")
	var current interface{} = doc
	for _, part := range parts {
		m, ok := current.(map[string]interface{})
		if !ok {
			return nil
		}
		current = m[part]
	}
	return current
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

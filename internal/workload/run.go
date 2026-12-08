package workload

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aiven/cluster-assess/internal/discover"
)

// Config controls workload generation.
type Config struct {
	WriteRate       int    // Target docs/sec
	ReadRate        int    // Target queries/sec
	Workers         int    // Concurrent workers
	BurstMultiplier int    // Burst rate multiplier (0 = no bursting)
	IDPrefix        string // Written docs get id and _id <IDPrefix>-<n>; empty lets the cluster auto-generate _id
	Plan            *Plan

	// Source-generated-ID scenarios. All zero gives the plain bulk workload.
	SingleWriteRatio float64       // Fraction of docs written with single POST /<index>/_doc requests, without an ID
	BeatsBulkRatio   float64       // Fraction of bulk requests sent like Beats: create lines without _id, filter_path hiding _id
	MixedBulkRatio   float64       // Fraction of bulk requests mixing index/create with and without _id, plus update/delete lines
	MixedIDPrefix    string        // Prefix for the _id of mixed-bulk lines that set one
	UpdateRatio      float64       // Fraction of source-generated _ids that get an update
	DeleteRatio      float64       // Fraction of source-generated _ids that get a delete
	FollowupDelay    time.Duration // Minimum time between a write and its update or delete
	GroundTruth      *GroundTruth  // Log of every request sent; nil for none

	FailureRatio          float64 // Fraction of docs written with a value that conflicts with the mapping
	FailureField          string  // Mapped numeric, date or boolean field of the write index to put that value in
	SingleWriteQueryRatio float64 // Fraction of single writes with refresh, routing, op_type or pipeline parameters
	Pipeline              string  // Ingest pipeline single writes may name; must exist on source and target
	GzipBulkRatio         float64 // Fraction of bulk requests with a gzip-compressed body
	NewConnectionRatio    float64 // Fraction of requests sent with Connection: close
	DataStream            string  // Existing data stream to also write to; never gets updates or deletes
	DataStreamRatio       float64 // Fraction of write requests sent to DataStream instead of the write index
}

// Stats holds workload execution statistics.
type Stats struct {
	Duration          time.Duration
	DocsIndexed       int64
	LastID            string // Highest ID assigned to a written doc (assigned even if the write failed); empty with auto IDs
	QueriesExecuted   int64
	WriteErrors       int64
	ReadErrors        int64
	ActualWriteRate   float64
	ActualReadRate    float64
	AvgWriteLatency   time.Duration
	AvgReadLatency    time.Duration
	SingleWrites      int64 // Single write requests that got a response below 400
	Updates           int64 // Updates applied, by request or bulk line
	Deletes           int64 // Deletes applied, by request or bulk line
	FollowupErrors    int64
	FollowupsPending  int64 // Scheduled updates and deletes not sent when the run ended
	ConflictsSent     int64 // Docs written with a deliberate type conflict
	ConflictsRejected int64 // Of those, docs the source rejected with 400
}

// workers holds what the writer, reader and follow-up goroutines share.
type workers struct {
	client    *discover.Client
	plan      *Plan
	cfg       Config
	gt        *GroundTruth
	followups *followupQueue
	nextID    *atomic.Int64

	docsIndexed, queriesExecuted, writeErrors, readErrors atomic.Int64
	writeLatencySum, readLatencySum                       atomic.Int64 // nanoseconds
	singles, updates, deletes, followupErrors             atomic.Int64
	docSeq, conflictsSent, conflictsRejected              atomic.Int64
}

func newWorkers(client *discover.Client, config Config, nextID *atomic.Int64) *workers {
	return &workers{
		client:    client,
		plan:      config.Plan,
		cfg:       config,
		gt:        config.GroundTruth,
		followups: newFollowupQueue(config.UpdateRatio, config.DeleteRatio, config.FollowupDelay),
		nextID:    nextID,
	}
}

// Run executes the workload until the context is cancelled or duration expires.
func Run(ctx context.Context, client *discover.Client, config Config) (*Stats, error) {
	if config.Workers < 1 {
		config.Workers = 1
	}

	var nextID atomic.Int64
	w := newWorkers(client, config, &nextID)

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
			w.runWriter(ctx, writeRatePerWorker, config.BurstMultiplier)
		}(i)
	}

	// Follow-up workers, one per writer
	if w.followups != nil {
		for i := 0; i < writeWorkers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				w.runFollowups(ctx)
			}()
		}
	}

	// Start read workers
	for i := 0; i < readWorkers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			w.runReader(ctx, readRatePerWorker, config.BurstMultiplier)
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
					w.docsIndexed.Load(), float64(w.docsIndexed.Load())/elapsed,
					w.queriesExecuted.Load(), float64(w.queriesExecuted.Load())/elapsed,
					w.writeErrors.Load(), w.readErrors.Load())
			}
		}
	}()

	wg.Wait()

	duration := time.Since(start)
	totalDocs := w.docsIndexed.Load()
	totalQueries := w.queriesExecuted.Load()

	var avgWriteLat, avgReadLat time.Duration
	if totalDocs > 0 {
		avgWriteLat = time.Duration(w.writeLatencySum.Load() / totalDocs)
	}
	if totalQueries > 0 {
		avgReadLat = time.Duration(w.readLatencySum.Load() / totalQueries)
	}

	return &Stats{
		Duration:          duration,
		DocsIndexed:       totalDocs,
		LastID:            lastID(config.IDPrefix, nextID.Load()),
		QueriesExecuted:   totalQueries,
		WriteErrors:       w.writeErrors.Load(),
		ReadErrors:        w.readErrors.Load(),
		ActualWriteRate:   float64(totalDocs) / duration.Seconds(),
		ActualReadRate:    float64(totalQueries) / duration.Seconds(),
		AvgWriteLatency:   avgWriteLat,
		AvgReadLatency:    avgReadLat,
		SingleWrites:      w.singles.Load(),
		Updates:           w.updates.Load(),
		Deletes:           w.deletes.Load(),
		FollowupErrors:    w.followupErrors.Load(),
		FollowupsPending:  int64(w.followups.pending()),
		ConflictsSent:     w.conflictsSent.Load(),
		ConflictsRejected: w.conflictsRejected.Load(),
	}, nil
}

func (w *workers) runWriter(ctx context.Context, targetRate int, burstMultiplier int) {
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
			n, errs := w.writeTick(context.WithoutCancel(ctx), batchSize)
			latency := time.Since(start)

			w.docsIndexed.Add(int64(n))
			w.writeLatencySum.Add(int64(latency) * int64(n) / int64(max(n, 1)))
			w.writeErrors.Add(int64(errs))
		}
	}
}

func (w *workers) runReader(ctx context.Context, targetRate int, burstMultiplier int) {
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
			err := w.executeQuery(ctx)
			latency := time.Since(start)

			w.queriesExecuted.Add(1)
			w.readLatencySum.Add(int64(latency))
			if err != nil {
				w.readErrors.Add(1)
			}
		}
	}
}

// writeTick writes batchSize docs: each goes out as a single write with probability
// SingleWriteRatio, the rest in one bulk request. It returns the docs indexed and the requests that failed.
func (w *workers) writeTick(ctx context.Context, batchSize int) (indexed, errs int) {
	if len(w.plan.SampleDocs) == 0 {
		return 0, 1
	}
	singles := 0
	if w.cfg.SingleWriteRatio > 0 {
		for i := 0; i < batchSize; i++ {
			if rand.Float64() < w.cfg.SingleWriteRatio {
				singles++
			}
		}
	}
	for i := 0; i < singles; i++ {
		ok, err := w.writeSingle(ctx)
		if err != nil {
			errs++
		} else if ok {
			indexed++
		}
	}
	if batchSize > singles {
		n, err := w.writeBulk(ctx, batchSize-singles)
		indexed += n
		if err != nil {
			errs++
		}
	}
	return indexed, errs
}

func (w *workers) executeQuery(ctx context.Context) error {
	plan := w.plan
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

	_, err := w.send(ctx, GroundTruthEntry{Kind: KindRead}, discover.Request{Method: http.MethodPost, Path: "/" + index + "/_search", Body: body}, nil)
	return err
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

// buildBulkActions returns batchSize index actions for mutated sample docs. Each doc gets a new
// id that is also its _id, so a replay of the same write overwrites rather than duplicates.
// With an empty idPrefix the action omits _id and the cluster auto-generates it, matching
// sources that index without explicit IDs (append-only, no per-doc version lookup).
func buildBulkActions(plan *Plan, batchSize int, idPrefix string, nextID *atomic.Int64) []bulkAction {
	actions := make([]bulkAction, batchSize)
	for i := range actions {
		doc := mutateDoc(plan.SampleDocs[rand.Intn(len(plan.SampleDocs))])
		actions[i] = bulkAction{Op: "index", Doc: doc}
		if idPrefix != "" {
			id := docID(idPrefix, nextID.Add(1))
			doc["id"] = id
			actions[i].ID = id
		}
	}
	return actions
}

func buildBulkBody(plan *Plan, batchSize int, idPrefix string, nextID *atomic.Int64) string {
	body := encodeBulk(plan.WriteIndex, buildBulkActions(plan, batchSize, idPrefix, nextID))
	return string(body)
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

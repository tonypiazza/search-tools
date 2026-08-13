package discover

import (
	"context"
	"fmt"
	"time"

	"github.com/aiven/cluster-assess/internal/profile"
)

// CollectWorkload gathers point-in-time workload metrics from node stats.
// It takes two snapshots separated by a brief interval to compute rates.
func CollectWorkload(ctx context.Context, client *Client) (*profile.Workload, error) {
	// First snapshot
	snap1, err := getNodeStats(ctx, client)
	if err != nil {
		return nil, fmt.Errorf("collecting workload snapshot 1: %w", err)
	}

	// Wait for rate calculation
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(5 * time.Second):
	}

	// Second snapshot
	snap2, err := getNodeStats(ctx, client)
	if err != nil {
		return nil, fmt.Errorf("collecting workload snapshot 2: %w", err)
	}

	intervalSec := 5.0

	// Aggregate across all nodes
	var totalIndexDocs1, totalIndexDocs2 int64
	var totalSearchQuery1, totalSearchQuery2 int64
	var totalFetch1, totalFetch2 int64
	var totalScrollOpen int
	rejections := make(map[string]int64)
	var heapUsedTotal, heapMaxTotal int64
	var maxHeapPercent float64

	for nodeID, ns2 := range snap2.Nodes {
		ns1, ok := snap1.Nodes[nodeID]
		if !ok {
			continue
		}

		totalIndexDocs1 += ns1.Indices.Indexing.IndexTotal
		totalIndexDocs2 += ns2.Indices.Indexing.IndexTotal
		totalSearchQuery1 += ns1.Indices.Search.QueryTotal
		totalSearchQuery2 += ns2.Indices.Search.QueryTotal
		totalFetch1 += ns1.Indices.Search.FetchTotal
		totalFetch2 += ns2.Indices.Search.FetchTotal
		totalScrollOpen += ns2.Indices.Search.ScrollCurrent

		for pool, stats := range ns2.ThreadPool {
			if prev, ok := ns1.ThreadPool[pool]; ok {
				rejections[pool] += stats.Rejected - prev.Rejected
			}
		}

		heapUsedTotal += ns2.JVM.Mem.HeapUsedInBytes
		heapMaxTotal += ns2.JVM.Mem.HeapMaxInBytes

		if ns2.JVM.Mem.HeapMaxInBytes > 0 {
			pct := float64(ns2.JVM.Mem.HeapUsedInBytes) / float64(ns2.JVM.Mem.HeapMaxInBytes) * 100
			if pct > maxHeapPercent {
				maxHeapPercent = pct
			}
		}
	}

	docsPerSec := float64(totalIndexDocs2-totalIndexDocs1) / intervalSec
	queriesPerSec := float64(totalSearchQuery2-totalSearchQuery1) / intervalSec
	fetchPerSec := float64(totalFetch2-totalFetch1) / intervalSec

	avgHeapPercent := 0.0
	if heapMaxTotal > 0 {
		avgHeapPercent = float64(heapUsedTotal) / float64(heapMaxTotal) * 100
	}

	workload := &profile.Workload{
		SnapshotTimestamp: time.Now().UTC().Format(time.RFC3339),
		Indexing: profile.WorkloadIndexing{
			DocsPerSec: docsPerSec,
		},
		Search: profile.WorkloadSearch{
			QueriesPerSec: queriesPerSec,
			FetchPerSec:   fetchPerSec,
			ScrollOpen:    totalScrollOpen,
		},
		ThreadPoolRejections: rejections,
		MemoryPressure: profile.WorkloadMemory{
			AvgHeapUsedPercent: avgHeapPercent,
			MaxHeapUsedPercent: maxHeapPercent,
		},
	}

	return workload, nil
}

func getNodeStats(ctx context.Context, client *Client) (*NodesStatsResponse, error) {
	var resp NodesStatsResponse
	if err := client.GetJSON(ctx, "/_nodes/stats/indices,jvm,thread_pool,os", &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

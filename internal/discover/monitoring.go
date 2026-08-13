package discover

import (
	"bytes"
	"context"
	"encoding/json"

	"github.com/aiven/cluster-assess/internal/profile"
)

// CollectMonitoring gathers historical metrics from .monitoring-* indices.
func CollectMonitoring(ctx context.Context, client *Client) (*profile.Monitoring, error) {
	// Check if monitoring indices exist
	var catResp []CatIndex
	err := client.GetJSON(ctx, "/_cat/indices/.monitoring-*?format=json&h=index", &catResp)
	if err != nil || len(catResp) == 0 {
		return &profile.Monitoring{Available: false}, nil
	}

	monitoring := &profile.Monitoring{Available: true}

	// Get time range of monitoring data
	rangeQuery := map[string]interface{}{
		"size": 0,
		"aggs": map[string]interface{}{
			"min_ts": map[string]interface{}{"min": map[string]string{"field": "timestamp"}},
			"max_ts": map[string]interface{}{"max": map[string]string{"field": "timestamp"}},
		},
	}
	body, _ := json.Marshal(rangeQuery)

	var rangeResp struct {
		Aggregations struct {
			MinTS struct{ Value float64 } `json:"min_ts"`
			MaxTS struct{ Value float64 } `json:"max_ts"`
		} `json:"aggregations"`
	}
	if err := client.PostJSON(ctx, "/.monitoring-*/_search", bytes.NewReader(body), &rangeResp); err == nil {
		if rangeResp.Aggregations.MaxTS.Value > 0 && rangeResp.Aggregations.MinTS.Value > 0 {
			rangeMsec := rangeResp.Aggregations.MaxTS.Value - rangeResp.Aggregations.MinTS.Value
			monitoring.RangeDays = int(rangeMsec / (1000 * 60 * 60 * 24))
		}
	}

	// Collect peak indexing rate
	indexingQuery := map[string]interface{}{
		"size": 0,
		"query": map[string]interface{}{
			"term": map[string]string{"type": "node_stats"},
		},
		"aggs": map[string]interface{}{
			"peak_indexing": map[string]interface{}{
				"max": map[string]string{"field": "node_stats.indices.indexing.index_total"},
			},
			"peak_search": map[string]interface{}{
				"max": map[string]string{"field": "node_stats.indices.search.query_total"},
			},
			"avg_cpu": map[string]interface{}{
				"avg": map[string]string{"field": "node_stats.os.cpu.percent"},
			},
			"peak_cpu": map[string]interface{}{
				"max": map[string]string{"field": "node_stats.os.cpu.percent"},
			},
		},
	}
	body, _ = json.Marshal(indexingQuery)

	var metricsResp struct {
		Aggregations struct {
			PeakIndexing struct{ Value float64 } `json:"peak_indexing"`
			PeakSearch   struct{ Value float64 } `json:"peak_search"`
			AvgCPU       struct{ Value float64 } `json:"avg_cpu"`
			PeakCPU      struct{ Value float64 } `json:"peak_cpu"`
		} `json:"aggregations"`
	}
	if err := client.PostJSON(ctx, "/.monitoring-*/_search", bytes.NewReader(body), &metricsResp); err == nil {
		monitoring.PeakIndexingDocsPerSec = metricsResp.Aggregations.PeakIndexing.Value
		monitoring.PeakSearchQueriesPerSec = metricsResp.Aggregations.PeakSearch.Value
		monitoring.AvgCPUPercent = metricsResp.Aggregations.AvgCPU.Value
		monitoring.PeakCPUPercent = metricsResp.Aggregations.PeakCPU.Value
	}

	// Collect disk usage
	diskQuery := map[string]interface{}{
		"size": 0,
		"query": map[string]interface{}{
			"term": map[string]string{"type": "node_stats"},
		},
		"aggs": map[string]interface{}{
			"avg_disk": map[string]interface{}{
				"avg": map[string]interface{}{
					"script": "doc['node_stats.fs.total.total_in_bytes'].value > 0 ? (1.0 - (double)doc['node_stats.fs.total.available_in_bytes'].value / doc['node_stats.fs.total.total_in_bytes'].value) * 100 : 0",
				},
			},
			"peak_disk": map[string]interface{}{
				"max": map[string]interface{}{
					"script": "doc['node_stats.fs.total.total_in_bytes'].value > 0 ? (1.0 - (double)doc['node_stats.fs.total.available_in_bytes'].value / doc['node_stats.fs.total.total_in_bytes'].value) * 100 : 0",
				},
			},
		},
	}
	body, _ = json.Marshal(diskQuery)

	var diskResp struct {
		Aggregations struct {
			AvgDisk  struct{ Value float64 } `json:"avg_disk"`
			PeakDisk struct{ Value float64 } `json:"peak_disk"`
		} `json:"aggregations"`
	}
	if err := client.PostJSON(ctx, "/.monitoring-*/_search", bytes.NewReader(body), &diskResp); err == nil {
		monitoring.AvgDiskUsedPercent = diskResp.Aggregations.AvgDisk.Value
		monitoring.PeakDiskUsedPercent = diskResp.Aggregations.PeakDisk.Value
	}

	return monitoring, nil
}


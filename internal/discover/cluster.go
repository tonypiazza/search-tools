package discover

import (
	"context"
	"fmt"
)

// ClusterInfo holds the information gathered from cluster-level APIs.
type ClusterInfo struct {
	Name         string
	UUID         string
	Version      string
	Distribution Distribution // "elasticsearch" or "opensearch"
	Stats        ClusterStats
	Settings     ClusterSettingsResponse
}

// ClusterStats holds parsed _cluster/stats response fields.
type ClusterStats struct {
	ClusterName string `json:"cluster_name"`
	ClusterUUID string `json:"cluster_uuid"`
	Status      string `json:"status"`
	Nodes       struct {
		Count struct {
			Total              int `json:"total"`
			CoordinatingOnly   int `json:"coordinating_only"`
			Data               int `json:"data"`
			Ingest             int `json:"ingest"`
			Master             int `json:"master"`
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
			Mem struct {
				HeapMaxInBytes  int64 `json:"heap_max_in_bytes"`
				HeapUsedInBytes int64 `json:"heap_used_in_bytes"`
			} `json:"mem"`
		} `json:"jvm"`
	} `json:"nodes"`
	Indices struct {
		Count   int `json:"count"`
		Shards  struct {
			Total      int `json:"total"`
			Primaries  int `json:"primaries"`
		} `json:"shards"`
		Docs struct {
			Count int64 `json:"count"`
		} `json:"docs"`
		Store struct {
			SizeInBytes int64 `json:"size_in_bytes"`
		} `json:"store"`
	} `json:"indices"`
}

// ClusterSettingsResponse holds the _cluster/settings response.
type ClusterSettingsResponse struct {
	Persistent map[string]interface{} `json:"persistent"`
	Transient  map[string]interface{} `json:"transient"`
	Defaults   map[string]interface{} `json:"defaults"`
}

// CollectClusterInfo gathers cluster-level metadata from the Elasticsearch cluster.
func CollectClusterInfo(ctx context.Context, client *Client) (*ClusterInfo, error) {
	var stats ClusterStats
	if err := client.GetJSON(ctx, "/_cluster/stats", &stats); err != nil {
		return nil, fmt.Errorf("collecting cluster stats: %w", err)
	}

	var settings ClusterSettingsResponse
	if err := client.GetJSON(ctx, "/_cluster/settings?include_defaults=true&flat_settings=true", &settings); err != nil {
		return nil, fmt.Errorf("collecting cluster settings: %w", err)
	}

	// Get version and distribution from root endpoint
	var root RootResponse
	if err := client.GetJSON(ctx, "/", &root); err != nil {
		return nil, fmt.Errorf("collecting cluster version: %w", err)
	}

	dist := DistributionElasticsearch
	if root.Version.Distribution == "opensearch" {
		dist = DistributionOpenSearch
	}

	return &ClusterInfo{
		Name:         stats.ClusterName,
		UUID:         stats.ClusterUUID,
		Version:      root.Version.Number,
		Distribution: dist,
		Stats:        stats,
		Settings:     settings,
	}, nil
}

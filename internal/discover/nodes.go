package discover

import (
	"context"
	"fmt"
	"math"
	"strings"

	"github.com/aiven/cluster-assess/internal/profile"
)

// NodesInfoResponse represents the _nodes/info API response.
type NodesInfoResponse struct {
	Nodes map[string]NodeInfo `json:"nodes"`
}

// NodeInfo represents info about a single node.
type NodeInfo struct {
	Name             string   `json:"name"`
	TransportAddress string   `json:"transport_address"`
	Host             string   `json:"host"`
	IP               string   `json:"ip"`
	Roles            []string `json:"roles"`
	Attributes       map[string]string `json:"attributes"`
	OS               struct {
		Name              string `json:"name"`
		PrettyName        string `json:"pretty_name"`
		AvailableProcessors int  `json:"available_processors"`
		AllocatedProcessors int  `json:"allocated_processors"`
		Mem               struct {
			TotalInBytes int64 `json:"total_in_bytes"`
		} `json:"mem"`
	} `json:"os"`
	JVM struct {
		Version string `json:"version"`
		Mem     struct {
			HeapMaxInBytes int64 `json:"heap_max_in_bytes"`
		} `json:"mem"`
	} `json:"jvm"`
	Settings struct {
		Path struct {
			Data interface{} `json:"data"` // string in ES 8.x, []string in older versions
		} `json:"path"`
	} `json:"settings"`
}

// NodesStatsResponse represents the _nodes/stats API response.
type NodesStatsResponse struct {
	Nodes map[string]NodeStats `json:"nodes"`
}

// NodeStats represents stats for a single node.
type NodeStats struct {
	Name string `json:"name"`
	FS   struct {
		Total struct {
			TotalInBytes     int64 `json:"total_in_bytes"`
			FreeInBytes      int64 `json:"free_in_bytes"`
			AvailableInBytes int64 `json:"available_in_bytes"`
		} `json:"total"`
	} `json:"fs"`
	JVM struct {
		Mem struct {
			HeapUsedInBytes int64 `json:"heap_used_in_bytes"`
			HeapMaxInBytes  int64 `json:"heap_max_in_bytes"`
		} `json:"mem"`
		GC struct {
			Collectors map[string]struct {
				CollectionCount int64 `json:"collection_count"`
				CollectionTime  int64 `json:"collection_time_in_millis"`
			} `json:"collectors"`
		} `json:"gc"`
	} `json:"jvm"`
	OS struct {
		CPU struct {
			Percent int `json:"percent"`
		} `json:"cpu"`
		Mem struct {
			TotalInBytes int64 `json:"total_in_bytes"`
			FreeInBytes  int64 `json:"free_in_bytes"`
		} `json:"mem"`
	} `json:"os"`
	Indices struct {
		Indexing struct {
			IndexTotal        int64 `json:"index_total"`
			IndexTimeInMillis int64 `json:"index_time_in_millis"`
		} `json:"indexing"`
		Search struct {
			QueryTotal        int64 `json:"query_total"`
			QueryTimeInMillis int64 `json:"query_time_in_millis"`
			FetchTotal        int64 `json:"fetch_total"`
			ScrollCurrent     int   `json:"scroll_current"`
		} `json:"search"`
	} `json:"indices"`
	ThreadPool map[string]struct {
		Rejected int64 `json:"rejected"`
	} `json:"thread_pool"`
}

// CollectNodes gathers node information and stats from the cluster.
func CollectNodes(ctx context.Context, client *Client) (*profile.Nodes, []NodeInfo, error) {
	var infoResp NodesInfoResponse
	if err := client.GetJSON(ctx, "/_nodes", &infoResp); err != nil {
		return nil, nil, fmt.Errorf("collecting node info: %w", err)
	}

	// Group nodes by topology (roles + hardware)
	type topoKey struct {
		roles   string
		heapGB  float64
		cpuCores int
		ramGB   float64
	}

	topoMap := make(map[topoKey]*profile.NodeTopology)
	byRole := make(map[string]int)
	var allNodes []NodeInfo

	for _, node := range infoResp.Nodes {
		allNodes = append(allNodes, node)

		for _, role := range node.Roles {
			byRole[role]++
		}

		rolesKey := strings.Join(sortedStrings(node.Roles), ",")
		heapGB := math.Round(float64(node.JVM.Mem.HeapMaxInBytes)/(1024*1024*1024)*10) / 10
		cpuCores := node.OS.AvailableProcessors
		if node.OS.AllocatedProcessors > 0 {
			cpuCores = node.OS.AllocatedProcessors
		}
		ramGB := math.Round(float64(node.OS.Mem.TotalInBytes)/(1024*1024*1024)*10) / 10
		// If RAM not reported (common in managed services), infer from heap (heap ≈ 50% of RAM)
		if ramGB == 0 && heapGB > 0 {
			ramGB = heapGB * 2
		}

		key := topoKey{roles: rolesKey, heapGB: heapGB, cpuCores: cpuCores, ramGB: ramGB}
		if topo, exists := topoMap[key]; exists {
			topo.Count++
		} else {
			topoMap[key] = &profile.NodeTopology{
				Roles:      node.Roles,
				Count:      1,
				HeapGB:     heapGB,
				CPUCores:   cpuCores,
				RAMGB:      ramGB,
				OS:         node.OS.PrettyName,
				JVMVersion: node.JVM.Version,
			}
		}
	}

	// Collect disk info from node stats
	var statsResp NodesStatsResponse
	if err := client.GetJSON(ctx, "/_nodes/stats/fs", &statsResp); err == nil {
		// Best-effort: augment topologies with disk info
		for _, ns := range statsResp.Nodes {
			diskGB := math.Round(float64(ns.FS.Total.TotalInBytes)/(1024*1024*1024)*10) / 10
			// Find matching node in info and rebuild its topo key
			for _, info := range infoResp.Nodes {
				if info.Name == ns.Name {
					rolesKey := strings.Join(sortedStrings(info.Roles), ",")
					heapGB := math.Round(float64(info.JVM.Mem.HeapMaxInBytes)/(1024*1024*1024)*10) / 10
					cpuCores := info.OS.AvailableProcessors
					if info.OS.AllocatedProcessors > 0 {
						cpuCores = info.OS.AllocatedProcessors
					}
					ramGB := math.Round(float64(info.OS.Mem.TotalInBytes)/(1024*1024*1024)*10) / 10
					// Apply same RAM inference as during topology creation
					if ramGB == 0 && heapGB > 0 {
						ramGB = heapGB * 2
					}
					key := topoKey{roles: rolesKey, heapGB: heapGB, cpuCores: cpuCores, ramGB: ramGB}
					if topo, exists := topoMap[key]; exists && topo.DiskGB == 0 {
						topo.DiskGB = diskGB
					}
					break
				}
			}
		}
	}

	var topologies []profile.NodeTopology
	for _, topo := range topoMap {
		topologies = append(topologies, *topo)
	}

	nodes := &profile.Nodes{
		Total:      len(infoResp.Nodes),
		ByRole:     byRole,
		Topologies: topologies,
	}

	return nodes, allNodes, nil
}

// sortedStrings returns a sorted copy of the input slice.
func sortedStrings(s []string) []string {
	out := make([]string, len(s))
	copy(out, s)
	// Simple insertion sort for small slices (node roles are typically < 10)
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

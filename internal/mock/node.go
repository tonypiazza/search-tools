package mock

// Node is one cluster node in the mock model. All node-derived endpoints
// (/_nodes, /_nodes/stats/*, /_cluster/stats node counts) read from this.
type Node struct {
	ID    string
	Name  string
	IP    string
	Roles []string // e.g. "master", "data", "ingest"

	// Hardware / capacity (bytes unless noted).
	Processors  int
	MemTotal    int64
	HeapMax     int64
	HeapUsed    int64
	FSTotal     int64
	FSAvailable int64

	// Live-ish stats used by workload collection.
	CPUPercent    int
	IndexTotal    int64
	IndexTimeMS   int64
	QueryTotal    int64
	QueryTimeMS   int64
	TransportOpen int
}

func (n Node) hasRole(role string) bool {
	for _, r := range n.Roles {
		if r == role {
			return true
		}
	}
	return false
}

// nodesPayload builds the GET /_nodes body.
func (c *Cluster) nodesPayload() map[string]interface{} {
	nodes := map[string]interface{}{}
	for _, n := range c.Nodes {
		nodes[n.ID] = map[string]interface{}{
			"name":              n.Name,
			"transport_address": n.IP + ":9300",
			"host":              n.IP,
			"ip":                n.IP,
			"roles":             n.Roles,
			"attributes":        map[string]string{},
			"os": map[string]interface{}{
				"available_processors": n.Processors,
				"allocated_processors": n.Processors,
				"mem":                  map[string]interface{}{"total_in_bytes": n.MemTotal},
			},
			"jvm": map[string]interface{}{
				"version": "21.0.1",
				"mem":     map[string]interface{}{"heap_max_in_bytes": n.HeapMax},
			},
			"settings": map[string]interface{}{
				"path": map[string]interface{}{"data": []string{"/var/lib/data"}},
			},
		}
	}
	return map[string]interface{}{"nodes": nodes}
}

// nodesStatsFSPayload builds GET /_nodes/stats/fs.
func (c *Cluster) nodesStatsFSPayload() map[string]interface{} {
	nodes := map[string]interface{}{}
	for _, n := range c.Nodes {
		nodes[n.ID] = map[string]interface{}{
			"name": n.Name,
			"fs": map[string]interface{}{
				"total": map[string]interface{}{
					"total_in_bytes":     n.FSTotal,
					"free_in_bytes":      n.FSAvailable,
					"available_in_bytes": n.FSAvailable,
				},
			},
		}
	}
	return map[string]interface{}{"nodes": nodes}
}

// nodesStatsWorkloadPayload builds GET /_nodes/stats/indices,jvm,thread_pool,os.
func (c *Cluster) nodesStatsWorkloadPayload() map[string]interface{} {
	nodes := map[string]interface{}{}
	for _, n := range c.Nodes {
		nodes[n.ID] = map[string]interface{}{
			"name": n.Name,
			"indices": map[string]interface{}{
				"indexing": map[string]interface{}{
					"index_total":          n.IndexTotal,
					"index_time_in_millis": n.IndexTimeMS,
				},
				"search": map[string]interface{}{
					"query_total":          n.QueryTotal,
					"query_time_in_millis": n.QueryTimeMS,
					"fetch_total":          n.QueryTotal,
					"scroll_current":       0,
				},
			},
			"jvm": map[string]interface{}{
				"mem": map[string]interface{}{
					"heap_used_in_bytes": n.HeapUsed,
					"heap_max_in_bytes":  n.HeapMax,
				},
				"gc": map[string]interface{}{
					"collectors": map[string]interface{}{
						"young": map[string]interface{}{
							"collection_count":          100,
							"collection_time_in_millis": 5000,
						},
					},
				},
			},
			"os": map[string]interface{}{
				"cpu": map[string]interface{}{"percent": n.CPUPercent},
				"mem": map[string]interface{}{
					"total_in_bytes": n.MemTotal,
					"free_in_bytes":  n.MemTotal / 2,
				},
			},
			"thread_pool": map[string]interface{}{
				"write":  map[string]interface{}{"rejected": 0},
				"search": map[string]interface{}{"rejected": 0},
			},
		}
	}
	return map[string]interface{}{"nodes": nodes}
}

// nodesStatsTransportPayload builds GET /_nodes/stats/transport.
func (c *Cluster) nodesStatsTransportPayload() map[string]interface{} {
	nodes := map[string]interface{}{}
	for _, n := range c.Nodes {
		nodes[n.ID] = map[string]interface{}{
			"transport": map[string]interface{}{"server_open": n.TransportOpen},
		}
	}
	return map[string]interface{}{"nodes": nodes}
}

// nodesPluginsPayload builds GET /_nodes/plugins.
func (c *Cluster) nodesPluginsPayload() map[string]interface{} {
	nodes := map[string]interface{}{}
	for _, n := range c.Nodes {
		nodes[n.ID] = map[string]interface{}{"plugins": []interface{}{}}
	}
	return map[string]interface{}{"nodes": nodes}
}

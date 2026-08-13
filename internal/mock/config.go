package mock

import (
	"encoding/json"
	"fmt"
	"os"
)

// Config is the on-disk JSON shape for --config (topology + indices in one file).
type Config struct {
	Distribution string        `json:"distribution"`
	Version      string        `json:"version"`
	ClusterName  string        `json:"cluster_name"`
	ClusterUUID  string        `json:"cluster_uuid"`
	Nodes        []nodeConfig  `json:"nodes"`
	Indices      []indexConfig `json:"indices"`

	KNNCircuitBreakerTriggered bool    `json:"knn_circuit_breaker_triggered"`
	BulkRejectionRate          float64 `json:"bulk_rejection_rate"`
}

type nodeConfig struct {
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	IP          string   `json:"ip"`
	Roles       []string `json:"roles"`
	Processors  int      `json:"processors"`
	MemTotal    int64    `json:"mem_total"`
	HeapMax     int64    `json:"heap_max"`
	HeapUsed    int64    `json:"heap_used"`
	FSTotal     int64    `json:"fs_total"`
	FSAvailable int64    `json:"fs_available"`
	CPUPercent  int      `json:"cpu_percent"`
}

type indexConfig struct {
	Name            string                 `json:"name"`
	Shards          int                    `json:"shards"`
	Replicas        int                    `json:"replicas"`
	Docs            int64                  `json:"docs"`
	SizeBytes       int64                  `json:"size_bytes"`
	RefreshInterval string                 `json:"refresh_interval"`
	Codec           string                 `json:"codec"`
	LifecycleName   string                 `json:"lifecycle_name"`
	Mappings        map[string]interface{} `json:"mappings"`
}

// LoadConfig reads and parses a mock cluster config file.
func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading config %s: %w", path, err)
	}
	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parsing config %s: %w", path, err)
	}
	return &cfg, nil
}

// BuildCluster converts a parsed Config into a live Cluster, starting from
// DefaultCluster() and overriding only the fields the config specifies as
// non-zero values.
func (cfg *Config) BuildCluster() *Cluster {
	c := DefaultCluster()
	if cfg.Distribution != "" {
		// An unrecognized distribution string is accepted as-is; since esOnly/osOnly
		// gate on equality with OpenSearch/Elasticsearch, every gated endpoint would
		// then 404. Validation is intentionally left to the caller (CLI).
		c.Distribution = Distribution(cfg.Distribution)
	}
	if cfg.Version != "" {
		c.Version = cfg.Version
	}
	if cfg.ClusterName != "" {
		c.ClusterName = cfg.ClusterName
	}
	if cfg.ClusterUUID != "" {
		c.ClusterUUID = cfg.ClusterUUID
	}
	if len(cfg.Nodes) > 0 {
		c.Nodes = make([]Node, 0, len(cfg.Nodes))
		for _, n := range cfg.Nodes {
			c.Nodes = append(c.Nodes, Node{
				ID: n.ID, Name: n.Name, IP: n.IP, Roles: n.Roles,
				Processors: n.Processors, MemTotal: n.MemTotal,
				HeapMax: n.HeapMax, HeapUsed: n.HeapUsed,
				FSTotal: n.FSTotal, FSAvailable: n.FSAvailable,
				CPUPercent: n.CPUPercent,
			})
		}
	}
	if len(cfg.Indices) > 0 {
		c.Indices = make([]Index, 0, len(cfg.Indices))
		for _, i := range cfg.Indices {
			c.Indices = append(c.Indices, Index{
				Name: i.Name, Shards: i.Shards, Replicas: i.Replicas,
				Docs: i.Docs, SizeBytes: i.SizeBytes,
				RefreshInterval: i.RefreshInterval, Codec: i.Codec,
				LifecycleName: i.LifecycleName, Mappings: i.Mappings,
			})
		}
	}
	c.KNNCircuitBreakerTriggered = cfg.KNNCircuitBreakerTriggered
	c.BulkRejectionRate = cfg.BulkRejectionRate
	return c
}

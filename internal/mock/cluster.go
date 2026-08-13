package mock

import "strconv"

// Distribution identifies which product the mock simulates.
type Distribution string

const (
	OpenSearch    Distribution = "opensearch"
	Elasticsearch Distribution = "elasticsearch"
)

// Cluster is the single source of truth for the mock. Every handler derives
// its response from this struct so endpoints never contradict each other.
type Cluster struct {
	Distribution Distribution
	Version      string
	ClusterName  string
	ClusterUUID  string
	Nodes        []Node
	Indices      []Index
	// Persistent/transient cluster settings returned by /_cluster/settings.
	PersistentSettings map[string]interface{}
	TransientSettings  map[string]interface{}
	// Circuit breaker simulation.
	KNNCircuitBreakerTriggered bool    // surfaced in /_plugins/_knn/stats
	BulkRejectionRate          float64 // [0,1]; fraction of bulk items rejected with 429 circuit_breaking_exception
}

// ClusterStatsResponse mirrors the fields discover.ClusterStats unmarshals.
// Defined locally to avoid importing the discover package into the model.
type ClusterStatsResponse struct {
	ClusterName string `json:"cluster_name"`
	ClusterUUID string `json:"cluster_uuid"`
	Status      string `json:"status"`
	Nodes       struct {
		Count struct {
			Total               int `json:"total"`
			CoordinatingOnly    int `json:"coordinating_only"`
			Data                int `json:"data"`
			Ingest              int `json:"ingest"`
			Master              int `json:"master"`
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
			Mem               struct {
				HeapMaxInBytes  int64 `json:"heap_max_in_bytes"`
				HeapUsedInBytes int64 `json:"heap_used_in_bytes"`
			} `json:"mem"`
		} `json:"jvm"`
	} `json:"nodes"`
	Indices struct {
		Count  int `json:"count"`
		Shards struct {
			Total     int `json:"total"`
			Primaries int `json:"primaries"`
		} `json:"shards"`
		Docs struct {
			Count int64 `json:"count"`
		} `json:"docs"`
		Store struct {
			SizeInBytes int64 `json:"size_in_bytes"`
		} `json:"store"`
	} `json:"indices"`
}

// ClusterStats derives the /_cluster/stats payload from the model.
func (c *Cluster) ClusterStats() ClusterStatsResponse {
	var s ClusterStatsResponse
	s.ClusterName = c.ClusterName
	s.ClusterUUID = c.ClusterUUID
	s.Status = "green"

	s.Nodes.Count.Total = len(c.Nodes)
	for _, n := range c.Nodes {
		if n.hasRole("data") {
			s.Nodes.Count.Data++
		}
		if n.hasRole("ingest") {
			s.Nodes.Count.Ingest++
		}
		if n.hasRole("master") {
			s.Nodes.Count.Master++
		}
		s.Nodes.OS.Mem.TotalInBytes += n.MemTotal
		s.Nodes.JVM.Mem.HeapMaxInBytes += n.HeapMax
		s.Nodes.JVM.Mem.HeapUsedInBytes += n.HeapUsed
	}
	s.Nodes.OS.Mem.FreeInBytes = s.Nodes.OS.Mem.TotalInBytes / 2
	s.Nodes.OS.Mem.UsedPercent = 50
	s.Nodes.JVM.MaxUptimeInMillis = 3600000

	s.Indices.Count = len(c.Indices)
	for _, idx := range c.Indices {
		s.Indices.Shards.Primaries += idx.Shards
		s.Indices.Shards.Total += idx.Shards * (1 + idx.Replicas)
		s.Indices.Docs.Count += idx.Docs
		s.Indices.Store.SizeInBytes += idx.SizeBytes
	}
	return s
}

// DefaultCluster builds a small, valid 3-node OpenSearch cluster used when no
// --topology / --index-settings files are provided.
func DefaultCluster() *Cluster {
	const gb = int64(1) << 30
	mkNode := func(i int) Node {
		return Node{
			ID:          "node-" + strconv.Itoa(i),
			Name:        "mock-node-" + strconv.Itoa(i),
			IP:          "10.0.0." + strconv.Itoa(i+1),
			Roles:       []string{"master", "data", "ingest"},
			Processors:  8,
			MemTotal:    32 * gb,
			HeapMax:     16 * gb,
			HeapUsed:    8 * gb,
			FSTotal:     1000 * gb,
			FSAvailable: 700 * gb,
			CPUPercent:  25,
			IndexTotal:  1_000_000,
			IndexTimeMS: 600_000,
			QueryTotal:  500_000,
			QueryTimeMS: 300_000,
		}
	}
	return &Cluster{
		Distribution:       OpenSearch,
		Version:            "2.13.0",
		ClusterName:        "mock-cluster",
		ClusterUUID:        "mock-uuid-0001",
		Nodes:              []Node{mkNode(0), mkNode(1), mkNode(2)},
		Indices:            DefaultIndices(),
		PersistentSettings: map[string]interface{}{},
		TransientSettings:  map[string]interface{}{},
	}
}

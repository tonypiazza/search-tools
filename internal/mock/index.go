package mock

import "strconv"

// Index is one index in the mock model.
type Index struct {
	Name      string
	Shards    int
	Replicas  int
	Docs      int64
	SizeBytes int64
	// Settings/mappings returned verbatim by the _settings/_mapping handlers.
	RefreshInterval string
	Codec           string
	LifecycleName   string
	Mappings        map[string]interface{} // value of <index>.mappings
}

// catRow is one row of the _cat/indices?format=json response. Every value is a
// string and sizes are raw bytes because callers request bytes=b.
type catRow struct {
	Index        string `json:"index"`
	Health       string `json:"health"`
	Status       string `json:"status"`
	DocsCount    string `json:"docs.count"`
	StoreSize    string `json:"store.size"`
	PriShards    string `json:"pri"`
	Replicas     string `json:"rep"`
	PriStoreSize string `json:"pri.store.size"`
}

func (idx Index) catRow() catRow {
	priBytes := idx.SizeBytes
	if idx.Replicas > 0 {
		priBytes = idx.SizeBytes / int64(1+idx.Replicas)
	}
	return catRow{
		Index:        idx.Name,
		Health:       "green",
		Status:       "open",
		DocsCount:    strconv.FormatInt(idx.Docs, 10),
		StoreSize:    strconv.FormatInt(idx.SizeBytes, 10),
		PriShards:    strconv.Itoa(idx.Shards),
		Replicas:     strconv.Itoa(idx.Replicas),
		PriStoreSize: strconv.FormatInt(priBytes, 10),
	}
}

// settingsPayload returns the body for GET /<index>/_settings.
func (idx Index) settingsPayload() map[string]interface{} {
	index := map[string]interface{}{
		"number_of_shards":   strconv.Itoa(idx.Shards),
		"number_of_replicas": strconv.Itoa(idx.Replicas),
		"refresh_interval":   idx.RefreshInterval,
		"codec":              idx.Codec,
	}
	if idx.LifecycleName != "" {
		index["lifecycle"] = map[string]interface{}{"name": idx.LifecycleName}
	}
	return map[string]interface{}{
		idx.Name: map[string]interface{}{
			"settings": map[string]interface{}{"index": index},
		},
	}
}

// mappingPayload returns the body for GET /<index>/_mapping.
func (idx Index) mappingPayload() map[string]interface{} {
	m := idx.Mappings
	if m == nil {
		m = map[string]interface{}{"properties": map[string]interface{}{}}
	}
	return map[string]interface{}{
		idx.Name: map[string]interface{}{"mappings": m},
	}
}

func (c *Cluster) findIndex(name string) (Index, bool) {
	for _, idx := range c.Indices {
		if idx.Name == name {
			return idx, true
		}
	}
	return Index{}, false
}

// DefaultIndices returns a small set of indices for the default cluster.
func DefaultIndices() []Index {
	const gb = int64(1) << 30
	return []Index{
		{
			Name: "logs-000001", Shards: 3, Replicas: 1,
			Docs: 5_000_000, SizeBytes: 20 * gb,
			RefreshInterval: "1s", Codec: "default",
			Mappings: map[string]interface{}{
				"properties": map[string]interface{}{
					"@timestamp": map[string]interface{}{"type": "date"},
					"message":    map[string]interface{}{"type": "text"},
				},
			},
		},
		{
			Name: "metrics-000001", Shards: 1, Replicas: 1,
			Docs: 2_000_000, SizeBytes: 8 * gb,
			RefreshInterval: "5s", Codec: "best_compression",
			Mappings: map[string]interface{}{
				"properties": map[string]interface{}{
					"@timestamp": map[string]interface{}{"type": "date"},
					"value":      map[string]interface{}{"type": "double"},
				},
			},
		},
	}
}

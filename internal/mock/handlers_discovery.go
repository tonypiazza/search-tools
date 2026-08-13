package mock

import (
	"encoding/json"
	"net/http"
	"path"
	"strings"
)

func writeJSON(w http.ResponseWriter, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

// handleRoot serves GET / — version & distribution for detection.
func (c *Cluster) handleRoot(w http.ResponseWriter, r *http.Request) {
	version := map[string]interface{}{"number": c.Version}
	if c.Distribution == OpenSearch {
		version["distribution"] = "opensearch"
	}
	writeJSON(w, map[string]interface{}{
		"name":         "mock",
		"cluster_name": c.ClusterName,
		"cluster_uuid": c.ClusterUUID,
		"version":      version,
	})
}

func (c *Cluster) handleClusterStats(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, c.ClusterStats())
}

func (c *Cluster) handleClusterSettings(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, map[string]interface{}{
		"persistent": c.PersistentSettings,
		"transient":  c.TransientSettings,
		"defaults":   map[string]interface{}{},
	})
}

func (c *Cluster) handleCatIndices(w http.ResponseWriter, r *http.Request) {
	pattern := r.PathValue("pattern") // empty for the base /_cat/indices route
	rows := make([]catRow, 0, len(c.Indices))
	for _, idx := range c.Indices {
		if pattern != "" {
			// ES/OS index patterns use "*" as the only wildcard. Index names
			// never contain "/", so path.Match handles ".monitoring-*" etc.
			if ok, _ := path.Match(pattern, idx.Name); !ok {
				continue
			}
		}
		rows = append(rows, idx.catRow())
	}
	writeJSON(w, rows)
}

// indexName extracts and validates the {index} path value. Index names never
// start with "_"; reject those so system paths fall through to 404.
func indexName(r *http.Request) (string, bool) {
	name := r.PathValue("index")
	if name == "" || strings.HasPrefix(name, "_") {
		return "", false
	}
	return name, true
}

// resolveIndex validates the {index} path value and looks it up, writing a 404
// if the name is invalid or unknown. Returns ok=false when it has already
// written the 404 response.
func (c *Cluster) resolveIndex(w http.ResponseWriter, r *http.Request) (Index, bool) {
	name, ok := indexName(r)
	if ok {
		if idx, found := c.findIndex(name); found {
			return idx, true
		}
	}
	http.NotFound(w, r)
	return Index{}, false
}

func (c *Cluster) handleIndexSettings(w http.ResponseWriter, r *http.Request) {
	idx, ok := c.resolveIndex(w, r)
	if !ok {
		return
	}
	writeJSON(w, idx.settingsPayload())
}

func (c *Cluster) handleIndexMapping(w http.ResponseWriter, r *http.Request) {
	idx, ok := c.resolveIndex(w, r)
	if !ok {
		return
	}
	writeJSON(w, idx.mappingPayload())
}

func (c *Cluster) handleNodes(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, c.nodesPayload())
}

func (c *Cluster) handleNodesStats(w http.ResponseWriter, r *http.Request) {
	switch r.PathValue("metric") {
	case "fs":
		writeJSON(w, c.nodesStatsFSPayload())
	case "transport":
		writeJSON(w, c.nodesStatsTransportPayload())
	default: // "indices,jvm,thread_pool,os" and any other combo
		writeJSON(w, c.nodesStatsWorkloadPayload())
	}
}

func (c *Cluster) handleNodesPlugins(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, c.nodesPluginsPayload())
}

// esOnly wraps a handler so it 404s unless the cluster is Elasticsearch.
func (c *Cluster) esOnly(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if c.Distribution != Elasticsearch {
			http.NotFound(w, r)
			return
		}
		h(w, r)
	}
}

// osOnly wraps a handler so it 404s unless the cluster is OpenSearch.
func (c *Cluster) osOnly(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if c.Distribution != OpenSearch {
			http.NotFound(w, r)
			return
		}
		h(w, r)
	}
}

// Empty-but-well-formed bodies for optional discovery endpoints. Each shape
// matches the structure the corresponding collector parses so that a cluster
// with no policies/pipelines/models still decodes without error.

func emptyObject(w http.ResponseWriter, r *http.Request) { writeJSON(w, map[string]interface{}{}) }

// emptyILM: CollectILMPolicies unmarshals the whole body into a map; a bare
// {} decodes to an empty map (internal/discover/templates.go:88-98).
func emptyILM(w http.ResponseWriter, r *http.Request) { writeJSON(w, map[string]interface{}{}) }

// emptyISM: CollectISMPolicies ranges over resp.Policies
// (internal/discover/templates.go:144).
func emptyISM(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, map[string]interface{}{"policies": []interface{}{}})
}

// emptyIndexTemplates: CollectTemplates ranges over index_templates
// (internal/discover/templates.go:59).
func emptyIndexTemplates(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, map[string]interface{}{"index_templates": []interface{}{}})
}

// emptyComponentTemplates: CollectTemplates ranges over component_templates
// (internal/discover/templates.go:76).
func emptyComponentTemplates(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, map[string]interface{}{"component_templates": []interface{}{}})
}

// emptyHits: OpenSearch ML/connectors searches range over hits.hits
// (internal/discover/ml.go:108,131,152).
func emptyHits(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, map[string]interface{}{
		"hits": map[string]interface{}{
			"total": map[string]interface{}{"value": 0},
			"hits":  []interface{}{},
		},
	})
}

// emptyESAnomalyDetectors: ES _ml/anomaly_detectors returns count + jobs.
func emptyESAnomalyDetectors(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, map[string]interface{}{"count": 0, "jobs": []interface{}{}})
}

// emptyESTrainedModels: ES _ml/trained_models returns count + trained_model_configs.
func emptyESTrainedModels(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, map[string]interface{}{"count": 0, "trained_model_configs": []interface{}{}})
}

// emptyESDataFrameAnalytics: ES _ml/data_frame/analytics returns count + data_frame_analytics.
func emptyESDataFrameAnalytics(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, map[string]interface{}{"count": 0, "data_frame_analytics": []interface{}{}})
}

// emptyMigrationDeprecations: ES 7.x _migration/deprecations. collectDeprecationsFromAPI
// (internal/discover/deprecations.go:110-116) unmarshals cluster_settings/node_settings/
// ml_settings as []deprecationEntry and index_settings as map[string][]deprecationEntry,
// so empty arrays + an empty map decode cleanly. ES-only; OpenSearch 404s.
func emptyMigrationDeprecations(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, map[string]interface{}{
		"cluster_settings": []interface{}{},
		"node_settings":    []interface{}{},
		"ml_settings":      []interface{}{},
		"index_settings":   map[string]interface{}{},
	})
}

// handleKNNStats returns the OpenSearch k-NN plugin stats, surfacing the
// configurable circuit-breaker state so discovery can recommend on it.
func (c *Cluster) handleKNNStats(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, map[string]interface{}{
		"knn_total_graph_memory":        0,
		"knn_total_graph_count":         0,
		"knn_circuit_breaker_triggered": c.KNNCircuitBreakerTriggered,
		"knn_cache_capacity_reached":    false,
	})
}

// emptyKNNModels: OpenSearch _plugins/_knn/models/_search returns models.
func emptyKNNModels(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, map[string]interface{}{"models": []interface{}{}})
}

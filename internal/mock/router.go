package mock

import "net/http"

// NewRouter builds the HTTP handler serving the mock cluster's API surface.
func NewRouter(c *Cluster) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /{$}", c.handleRoot)
	mux.HandleFunc("GET /_cluster/stats", c.handleClusterStats)
	mux.HandleFunc("GET /_cluster/settings", c.handleClusterSettings)
	mux.HandleFunc("GET /_cat/indices", c.handleCatIndices)
	mux.HandleFunc("GET /_cat/indices/{pattern}", c.handleCatIndices)
	mux.HandleFunc("GET /_nodes", c.handleNodes)
	mux.HandleFunc("GET /_nodes/plugins", c.handleNodesPlugins)
	mux.HandleFunc("GET /_nodes/stats/{metric}", c.handleNodesStats)
	mux.HandleFunc("GET /{index}/_settings", c.handleIndexSettings)
	mux.HandleFunc("GET /{index}/_mapping", c.handleIndexMapping)

	// Templates & pipelines (both distributions).
	mux.HandleFunc("GET /_index_template", emptyIndexTemplates)
	mux.HandleFunc("GET /_component_template", emptyComponentTemplates)
	mux.HandleFunc("GET /_ingest/pipeline", emptyObject)

	// Migration deprecations: ES 7.x only. Registered explicitly so a GET
	// returns 404 on OpenSearch (esOnly) rather than 405 via the
	// "PUT /{seg1}/{seg2}" catch-all matching the path under a different method.
	mux.HandleFunc("GET /_migration/deprecations", c.esOnly(emptyMigrationDeprecations))

	// Lifecycle: ES uses ILM, OpenSearch uses ISM.
	mux.HandleFunc("GET /_ilm/policy", c.esOnly(emptyILM))
	mux.HandleFunc("GET /_plugins/_ism/policies", c.osOnly(emptyISM))

	// Security/auth & license.
	mux.HandleFunc("GET /_xpack", c.esOnly(emptyObject))
	mux.HandleFunc("GET /_license", c.esOnly(emptyObject))
	mux.HandleFunc("GET /_security/_authenticate", c.esOnly(emptyObject))
	mux.HandleFunc("GET /_plugins/_security/authinfo", c.osOnly(emptyObject))
	mux.HandleFunc("GET /_plugins/_security/api/securityconfig", c.osOnly(emptyObject))

	// ML — ES variants.
	mux.HandleFunc("GET /_ml/anomaly_detectors", c.esOnly(emptyESAnomalyDetectors))
	mux.HandleFunc("GET /_ml/trained_models", c.esOnly(emptyESTrainedModels))
	mux.HandleFunc("GET /_ml/data_frame/analytics", c.esOnly(emptyESDataFrameAnalytics))

	// ML & knn — OpenSearch variants (search-shaped, empty hits).
	mux.HandleFunc("POST /_plugins/_ml/models/_search", c.osOnly(emptyHits))
	mux.HandleFunc("POST /_plugins/_anomaly_detection/detectors/_search", c.osOnly(emptyHits))
	mux.HandleFunc("POST /_plugins/_ml/connectors/_search", c.osOnly(emptyHits))
	mux.HandleFunc("GET /_plugins/_knn/stats", c.osOnly(c.handleKNNStats))
	mux.HandleFunc("GET /_plugins/_knn/models/_search", c.osOnly(emptyKNNModels))

	// Write & query paths.
	mux.HandleFunc("POST /_bulk", c.handleBulk)
	mux.HandleFunc("POST /{index}/_search", c.handleSearch)
	mux.HandleFunc("GET /{index}/_search", c.handleSearch)
	mux.HandleFunc("GET /_all/_settings/index.number_of_replicas", c.handleAllReplicas)
	// PUT settings/templates. The literal "PUT /_index_template/{name}" coexists
	// with the two-segment catch-all because its literal first segment is more
	// specific than "{seg1}" — so ServeMux does not panic. A single-wildcard
	// "PUT /{index}/_settings" cannot be used instead: it would conflict with the
	// template route (both match "/_index_template/_settings" and neither is more
	// specific). "PUT /<index-list>/_settings" therefore falls through to the
	// "{seg1}/{seg2}" catch-all. "PUT /_all/_settings" (literal, most specific)
	// stays first; handlePutOK ignores the path.
	mux.HandleFunc("PUT /_all/_settings", handlePutOK)
	mux.HandleFunc("PUT /_index_template/{name}", handlePutOK)
	mux.HandleFunc("PUT /{seg1}/{seg2}", handlePutOK)

	return mux
}

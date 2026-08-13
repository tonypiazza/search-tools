package discover

import (
	"context"
	"strings"

	"github.com/aiven/cluster-assess/internal/profile"
)

// CollectVectorSearch gathers k-NN/vector search configuration from the cluster.
func CollectVectorSearch(ctx context.Context, client *Client, indices []profile.Index) (*profile.VectorSearch, error) {
	vs := &profile.VectorSearch{}

	// Check if k-NN plugin is installed
	pluginVersion := getKNNPluginVersion(ctx, client)
	if pluginVersion == "" {
		return vs, nil
	}

	vs.Enabled = true
	vs.PluginVersion = pluginVersion

	// Scan index mappings for knn_vector fields (query mapping directly for full details)
	for _, idx := range indices {
		vectorFields := collectVectorFields(ctx, client, idx.Name)
		if len(vectorFields) > 0 {
			vs.Indices = append(vs.Indices, profile.VectorIndex{
				Name:   idx.Name,
				Fields: vectorFields,
			})
		}
	}

	// Collect k-NN stats
	vs.Stats = collectKNNStats(ctx, client)

	// Collect registered models
	vs.Models = collectKNNModels(ctx, client)

	return vs, nil
}

func getKNNPluginVersion(ctx context.Context, client *Client) string {
	var resp struct {
		Nodes map[string]struct {
			Plugins []struct {
				Name    string `json:"name"`
				Version string `json:"version"`
			} `json:"plugins"`
		} `json:"nodes"`
	}

	if err := client.GetJSON(ctx, "/_nodes/plugins", &resp); err != nil {
		return ""
	}

	for _, node := range resp.Nodes {
		for _, p := range node.Plugins {
			if p.Name == "opensearch-knn" || p.Name == "knn" {
				return p.Version
			}
		}
	}
	return ""
}

func collectVectorFields(ctx context.Context, client *Client, indexName string) []profile.VectorField {
	var resp map[string]struct {
		Mappings struct {
			Properties map[string]interface{} `json:"properties"`
		} `json:"mappings"`
	}

	if err := client.GetJSON(ctx, "/"+indexName+"/_mapping", &resp); err != nil {
		return nil
	}

	var fields []profile.VectorField
	for _, v := range resp {
		fields = extractKNNFields("", v.Mappings.Properties)
		break
	}
	return fields
}

func extractKNNFields(prefix string, properties map[string]interface{}) []profile.VectorField {
	var fields []profile.VectorField

	for name, raw := range properties {
		prop, ok := raw.(map[string]interface{})
		if !ok {
			continue
		}

		path := name
		if prefix != "" {
			path = prefix + "." + name
		}

		fieldType, _ := prop["type"].(string)
		if fieldType == "knn_vector" {
			vf := profile.VectorField{Name: path}

			if dim, ok := prop["dimension"].(float64); ok {
				vf.Dimension = int(dim)
			}

			if method, ok := prop["method"].(map[string]interface{}); ok {
				if engine, ok := method["engine"].(string); ok {
					vf.Engine = engine
				}
				if methodName, ok := method["name"].(string); ok {
					vf.Method = methodName
				}
				if spaceType, ok := method["space_type"].(string); ok {
					vf.SpaceType = spaceType
				}
				if params, ok := method["parameters"].(map[string]interface{}); ok {
					vf.Parameters = params

					// Extract structured HNSW parameters
					if efConstruction, ok := params["ef_construction"].(float64); ok {
						vf.EfConstruction = int(efConstruction)
					}
					if m, ok := params["m"].(float64); ok {
						vf.M = int(m)
					}
					if efSearch, ok := params["ef_search"].(float64); ok {
						vf.EfSearch = int(efSearch)
					}

					// Extract encoder information
					if encoder, ok := params["encoder"].(map[string]interface{}); ok {
						if encoderName, ok := encoder["name"].(string); ok {
							vf.Encoder = encoderName
						}
					}
				}

				// Determine if this field uses a trained model (IVF or PQ encoder)
				if vf.Method == "ivf" {
					vf.Trained = true
				}
				if strings.Contains(vf.Encoder, "pq") {
					vf.Trained = true
				}
			}

			// space_type can also be at field level
			if st, ok := prop["space_type"].(string); ok && vf.SpaceType == "" {
				vf.SpaceType = st
			}

			fields = append(fields, vf)
		}

		// Recurse into nested properties
		if subProps, ok := prop["properties"].(map[string]interface{}); ok {
			fields = append(fields, extractKNNFields(path, subProps)...)
		}
	}

	return fields
}

func collectKNNStats(ctx context.Context, client *Client) profile.VectorSearchStats {
	var stats profile.VectorSearchStats

	var resp map[string]interface{}
	if err := client.GetJSON(ctx, "/_plugins/_knn/stats", &resp); err != nil {
		return stats
	}

	// Parse cluster-level stats
	if graphMem, ok := resp["knn_total_graph_memory"].(float64); ok {
		stats.TotalGraphMemoryBytes = int64(graphMem)
	}
	if graphCount, ok := resp["knn_total_graph_count"].(float64); ok {
		stats.GraphCount = int(graphCount)
	}
	if cbTriggered, ok := resp["knn_circuit_breaker_triggered"].(bool); ok {
		stats.CircuitBreakerTriggered = cbTriggered
	}
	if cacheCapacity, ok := resp["knn_cache_capacity_reached"].(bool); ok {
		stats.CacheCapacityReached = cacheCapacity
	}

	return stats
}

func collectKNNModels(ctx context.Context, client *Client) []profile.VectorModel {
	var resp struct {
		Models []struct {
			ModelID    string `json:"model_id"`
			Engine    string `json:"engine"`
			SpaceType string `json:"space_type"`
			Dimension int    `json:"dimension"`
			State     string `json:"state"`
		} `json:"models"`
	}

	// Try the models API - may not exist on all versions
	if err := client.GetJSON(ctx, "/_plugins/_knn/models/_search", &resp); err != nil {
		return nil
	}

	var models []profile.VectorModel
	for _, m := range resp.Models {
		models = append(models, profile.VectorModel{
			ID:        m.ModelID,
			Engine:    m.Engine,
			SpaceType: m.SpaceType,
			Dimension: m.Dimension,
			State:     m.State,
		})
	}

	return models
}

package discover

import (
	"context"
	"fmt"
	"strings"

	"github.com/aiven/cluster-assess/internal/profile"
)

// CatIndex represents a single entry from _cat/indices.
type CatIndex struct {
	Index        string `json:"index"`
	Health       string `json:"health"`
	Status       string `json:"status"`
	DocsCount    string `json:"docs.count"`
	StoreSize    string `json:"store.size"`
	PriShards    string `json:"pri"`
	Replicas     string `json:"rep"`
	PriStoreSize string `json:"pri.store.size"`
}

// IndexSettingsResponse represents the response from /<index>/_settings.
type IndexSettingsResponse map[string]struct {
	Settings struct {
		Index struct {
			NumberOfShards   string `json:"number_of_shards"`
			NumberOfReplicas string `json:"number_of_replicas"`
			RefreshInterval  string `json:"refresh_interval"`
			Codec            string `json:"codec"`
			Lifecycle        struct {
				Name string `json:"name"`
			} `json:"lifecycle"`
			Routing struct {
				Allocation map[string]interface{} `json:"allocation"`
			} `json:"routing"`
		} `json:"index"`
	} `json:"settings"`
}

// IndexMappingResponse represents the response from /<index>/_mapping.
type IndexMappingResponse map[string]struct {
	Mappings struct {
		Source     map[string]interface{} `json:"_source"`
		Properties map[string]interface{} `json:"properties"`
	} `json:"mappings"`
}

// CollectIndices gathers per-index information including stats, settings, and mappings.
func CollectIndices(ctx context.Context, client *Client) (*profile.Indices, error) {
	// Get index list with stats
	var catIndices []CatIndex
	if err := client.GetJSON(ctx, "/_cat/indices?format=json&h=index,health,status,docs.count,store.size,pri,rep,pri.store.size&bytes=b", &catIndices); err != nil {
		return nil, fmt.Errorf("listing indices: %w", err)
	}

	indices := &profile.Indices{
		TotalCount: len(catIndices),
	}

	for _, ci := range catIndices {
		// Skip system indices
		if strings.HasPrefix(ci.Index, ".") {
			indices.TotalCount--
			continue
		}

		docs := parseInt64(ci.DocsCount)
		size := parseInt64(ci.StoreSize)
		priShards := parseInt(ci.PriShards)
		replicas := parseInt(ci.Replicas)

		indices.TotalDocs += docs
		indices.TotalSizeBytes += size
		indices.TotalPrimaryShards += priShards
		indices.TotalReplicaShards += priShards * replicas

		idx := profile.Index{
			Name:          ci.Index,
			Docs:          docs,
			SizeBytes:     size,
			PrimaryShards: priShards,
			Replicas:      replicas,
			Health:        ci.Health,
			State:         ci.Status,
		}

		// Collect settings for this index
		settings, err := collectIndexSettings(ctx, client, ci.Index)
		if err == nil {
			idx.Settings = settings
		}

		// Collect mapping for this index
		mapping, sourceDisabled, err := collectIndexMapping(ctx, client, ci.Index)
		if err == nil {
			idx.Mapping = mapping
			idx.SourceDisabled = sourceDisabled
		}

		indices.Items = append(indices.Items, idx)
	}

	return indices, nil
}

func collectIndexSettings(ctx context.Context, client *Client, indexName string) (profile.IndexSettings, error) {
	var resp IndexSettingsResponse
	if err := client.GetJSON(ctx, "/"+indexName+"/_settings", &resp); err != nil {
		return profile.IndexSettings{}, err
	}

	for _, v := range resp {
		s := profile.IndexSettings{
			RefreshInterval: v.Settings.Index.RefreshInterval,
			ILMPolicy:       v.Settings.Index.Lifecycle.Name,
			Codec:           v.Settings.Index.Codec,
		}
		if len(v.Settings.Index.Routing.Allocation) > 0 {
			s.RoutingAllocation = v.Settings.Index.Routing.Allocation
		}
		return s, nil
	}
	return profile.IndexSettings{}, nil
}

func collectIndexMapping(ctx context.Context, client *Client, indexName string) (profile.IndexMapping, bool, error) {
	var resp IndexMappingResponse
	if err := client.GetJSON(ctx, "/"+indexName+"/_mapping", &resp); err != nil {
		return profile.IndexMapping{}, false, err
	}

	for _, v := range resp {
		fields := flattenProperties("", v.Mappings.Properties)
		maxDepth := 0
		for _, f := range fields {
			depth := strings.Count(f.Path, ".") + 1
			if depth > maxDepth {
				maxDepth = depth
			}
		}

		sourceDisabled := false
		if v.Mappings.Source != nil {
			if enabled, ok := v.Mappings.Source["enabled"]; ok {
				if b, ok := enabled.(bool); ok && !b {
					sourceDisabled = true
				}
			}
		}

		return profile.IndexMapping{
			TotalFields: len(fields),
			MaxDepth:    maxDepth,
			Fields:      fields,
		}, sourceDisabled, nil
	}
	return profile.IndexMapping{}, false, nil
}

// flattenProperties recursively flattens mapping properties into a flat field list.
func flattenProperties(prefix string, properties map[string]interface{}) []profile.MappingField {
	var fields []profile.MappingField

	for name, raw := range properties {
		prop, ok := raw.(map[string]interface{})
		if !ok {
			continue
		}

		path := name
		if prefix != "" {
			path = prefix + "." + name
		}

		field := profile.MappingField{Path: path}

		if t, ok := prop["type"].(string); ok {
			field.Type = t
		}
		if a, ok := prop["analyzer"].(string); ok {
			field.Analyzer = a
		}
		if f, ok := prop["format"].(string); ok {
			field.Format = f
		}

		// Multi-fields
		if mf, ok := prop["fields"].(map[string]interface{}); ok {
			field.Fields = make(map[string]string)
			for mfName, mfRaw := range mf {
				if mfProp, ok := mfRaw.(map[string]interface{}); ok {
					if t, ok := mfProp["type"].(string); ok {
						field.Fields[mfName] = t
					}
				}
			}
		}

		// Nested properties
		if subProps, ok := prop["properties"].(map[string]interface{}); ok {
			if field.Type == "" {
				field.Type = "object"
			}
			field.PropertiesCount = len(subProps)
			fields = append(fields, field)
			fields = append(fields, flattenProperties(path, subProps)...)
		} else {
			fields = append(fields, field)
		}
	}

	return fields
}

// parseInt64 parses a string to int64, returning 0 on failure.
func parseInt64(s string) int64 {
	var v int64
	fmt.Sscanf(s, "%d", &v)
	return v
}

// parseInt parses a string to int, returning 0 on failure.
func parseInt(s string) int {
	var v int
	fmt.Sscanf(s, "%d", &v)
	return v
}

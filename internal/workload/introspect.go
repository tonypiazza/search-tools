// Package workload generates realistic load against an Elasticsearch/OpenSearch cluster.
package workload

import (
	"context"
	"fmt"
	"strings"

	"github.com/aiven/cluster-assess/internal/discover"
)

// Plan describes the workload pattern derived from introspecting the cluster.
type Plan struct {
	WriteIndex   string       // Target index for writes
	WriteGroup   *IndexGroup  // Group containing the write index (for field info)
	IndexGroups  []IndexGroup // Groups of indices by prefix (for reads)
	SampleDocs   []map[string]interface{} // Sample documents for write generation
}

// IndexGroup represents a set of indices sharing the same prefix and mapping.
type IndexGroup struct {
	Prefix          string   // Common prefix (e.g., "pushevent")
	Indices         []string // All indices in this group
	Fields          []Field  // Mapped fields
	SearchableFields []Field // Fields suitable for queries
	SampleDocs      []map[string]interface{} // Sample values for building queries
}

// Field describes a single field available for workload generation.
type Field struct {
	Path string
	Type string
}

// Introspect examines the cluster to build a workload plan.
// If targetIndex is empty, it selects the largest user index.
func Introspect(ctx context.Context, client *discover.Client, targetIndex string) (*Plan, error) {
	// Get index list
	var catIndices []struct {
		Index     string `json:"index"`
		DocsCount string `json:"docs.count"`
		StoreSize string `json:"store.size"`
	}
	if err := client.GetJSON(ctx, "/_cat/indices?format=json&h=index,docs.count,store.size&s=store.size:desc&bytes=b", &catIndices); err != nil {
		return nil, fmt.Errorf("listing indices: %w", err)
	}

	// Filter to user indices and group by prefix
	groups := groupIndicesByPrefix(catIndices)

	if len(groups) == 0 {
		return nil, fmt.Errorf("no user indices found")
	}

	// For each group, get the mapping from one representative index and sample docs
	for i := range groups {
		g := &groups[i]
		representative := g.Indices[0]

		// Get mapping
		var mappingResp map[string]struct {
			Mappings struct {
				Properties map[string]interface{} `json:"properties"`
			} `json:"mappings"`
		}
		if err := client.GetJSON(ctx, "/"+representative+"/_mapping", &mappingResp); err == nil {
			for _, v := range mappingResp {
				g.Fields = flattenFields("", v.Mappings.Properties)
				break
			}
		}

		// Identify searchable fields
		for _, f := range g.Fields {
			switch f.Type {
			case "keyword", "text", "date", "long", "integer", "float", "double", "boolean":
				g.SearchableFields = append(g.SearchableFields, f)
			}
		}

		// Sample docs from this group
		g.SampleDocs = sampleDocs(ctx, client, representative, 50)
	}

	// Select write target
	writeIndex := targetIndex
	if writeIndex == "" {
		writeIndex = groups[0].Indices[0] // largest by store size
	}

	// Find the group containing the write index
	var writeGroup *IndexGroup
	for i := range groups {
		for _, idx := range groups[i].Indices {
			if idx == writeIndex {
				writeGroup = &groups[i]
				break
			}
		}
		if writeGroup != nil {
			break
		}
	}
	if writeGroup == nil {
		writeGroup = &groups[0]
	}

	plan := &Plan{
		WriteIndex:  writeIndex,
		WriteGroup:  writeGroup,
		IndexGroups: groups,
		SampleDocs:  writeGroup.SampleDocs,
	}

	return plan, nil
}

// groupIndicesByPrefix groups user indices by their prefix (everything before the first date-like segment).
// For example: "pushevent-2024.01.01", "pushevent-2024.01.02" → prefix "pushevent"
func groupIndicesByPrefix(catIndices []struct {
	Index     string `json:"index"`
	DocsCount string `json:"docs.count"`
	StoreSize string `json:"store.size"`
}) []IndexGroup {
	prefixMap := make(map[string][]string)

	for _, idx := range catIndices {
		if strings.HasPrefix(idx.Index, ".") {
			continue
		}
		prefix := extractPrefix(idx.Index)
		prefixMap[prefix] = append(prefixMap[prefix], idx.Index)
	}

	var groups []IndexGroup
	for prefix, indices := range prefixMap {
		groups = append(groups, IndexGroup{
			Prefix:  prefix,
			Indices: indices,
		})
	}

	return groups
}

// extractPrefix pulls the prefix from an index name by stripping date-like suffixes.
// "pushevent-2024.01.01" → "pushevent"
// "logs-2024.01.01-10" → "logs"
// "my-index" → "my-index" (no date pattern, whole name is the prefix)
func extractPrefix(name string) string {
	// Look for a date pattern (YYYY.MM.DD or YYYY-MM-DD)
	for i := 0; i < len(name); i++ {
		remaining := name[i:]
		if len(remaining) >= 10 {
			// Check for YYYY.MM.DD or YYYY-MM-DD
			if isDigit(remaining[0]) && isDigit(remaining[1]) && isDigit(remaining[2]) && isDigit(remaining[3]) &&
				(remaining[4] == '.' || remaining[4] == '-') &&
				isDigit(remaining[5]) && isDigit(remaining[6]) &&
				(remaining[7] == '.' || remaining[7] == '-') &&
				isDigit(remaining[8]) && isDigit(remaining[9]) {
				// Found a date — prefix is everything before it (trim trailing separator)
				prefix := name[:i]
				prefix = strings.TrimRight(prefix, "-_.")
				if prefix == "" {
					return name
				}
				return prefix
			}
		}
	}
	return name
}

func isDigit(b byte) bool {
	return b >= '0' && b <= '9'
}

func flattenFields(prefix string, properties map[string]interface{}) []Field {
	var fields []Field
	for name, raw := range properties {
		prop, ok := raw.(map[string]interface{})
		if !ok {
			continue
		}
		path := name
		if prefix != "" {
			path = prefix + "." + name
		}
		if t, ok := prop["type"].(string); ok {
			fields = append(fields, Field{Path: path, Type: t})
		}
		if subProps, ok := prop["properties"].(map[string]interface{}); ok {
			fields = append(fields, flattenFields(path, subProps)...)
		}
	}
	return fields
}

func sampleDocs(ctx context.Context, client *discover.Client, index string, count int) []map[string]interface{} {
	var resp struct {
		Hits struct {
			Hits []struct {
				Source map[string]interface{} `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}

	path := fmt.Sprintf("/%s/_search?size=%d", index, count)
	if err := client.GetJSON(ctx, path, &resp); err != nil {
		return nil
	}

	var docs []map[string]interface{}
	for _, hit := range resp.Hits.Hits {
		docs = append(docs, hit.Source)
	}
	return docs
}

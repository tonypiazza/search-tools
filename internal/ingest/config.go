package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/aiven/cluster-assess/internal/discover"
)

// IngestConfig defines routing, field extraction, and index naming rules.
type IngestConfig struct {
	IndexPattern string                      `json:"index_pattern"`
	IncludeTypes []string                    `json:"include_types"`
	RouteField   string                      `json:"route_field"`
	TimeField    string                      `json:"time_field"`
	DocIDField   string                      `json:"doc_id_field,omitempty"`
	ShardOverrides map[string]int            `json:"shard_overrides,omitempty"`
	Template     *IndexTemplateConfig        `json:"template,omitempty"`
	Mappings     map[string]TypeMapping      `json:"mappings"`
}

// IndexTemplateConfig defines the index template to create before ingestion.
type IndexTemplateConfig struct {
	Shards   int `json:"shards"`
	Replicas int `json:"replicas"`
}

// TypeMapping defines field inclusion and flattening for a specific event type.
type TypeMapping struct {
	Include    []string          `json:"include"`
	Flatten    map[string]string `json:"flatten"`
	Transforms []Transform       `json:"transforms,omitempty"`
}

// Transform defines a derived field computation.
type Transform struct {
	Type   string `json:"type"`   // split, contains, time_part, strip_prefix, truncate
	Source string `json:"source"` // source field in the transformed doc
	Target string `json:"target"` // output field name
	// Type-specific params
	Delimiter string `json:"delimiter,omitempty"` // for split
	Index     int    `json:"index,omitempty"`     // for split (0=first, -1=last)
	Substring string `json:"substring,omitempty"` // for contains
	Part      string `json:"part,omitempty"`      // for time_part: hour_of_day, day_of_week
	Prefix    string `json:"prefix,omitempty"`    // for strip_prefix
	MaxLen    int    `json:"max_len,omitempty"`   // for truncate
}

// LoadConfig reads an ingest config from a JSON file.
func LoadConfig(path string) (*IngestConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading config: %w", err)
	}
	var cfg IngestConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parsing config: %w", err)
	}
	return &cfg, nil
}

// ResolveIndex computes the target index name for a document using the index pattern.
func (c *IngestConfig) ResolveIndex(doc map[string]interface{}) string {
	result := c.IndexPattern

	// Replace {field} tokens
	for {
		start := strings.Index(result, "{")
		if start == -1 {
			break
		}
		end := strings.Index(result[start:], "}")
		if end == -1 {
			break
		}
		end += start

		token := result[start+1 : end]
		var replacement string

		if strings.Contains(token, "|") {
			parts := strings.SplitN(token, "|", 2)
			fieldPath := parts[0]
			format := parts[1]
			replacement = resolveTimeToken(doc, fieldPath, format)
		} else {
			replacement = resolveFieldToken(doc, token)
		}

		result = result[:start] + replacement + result[end+1:]
	}

	return strings.ToLower(result)
}

// TransformDoc extracts and flattens fields according to the type mapping.
func (c *IngestConfig) TransformDoc(doc map[string]interface{}, eventType string) map[string]interface{} {
	mapping, ok := c.Mappings[eventType]
	if !ok {
		// No mapping defined — return minimal doc
		return doc
	}

	result := make(map[string]interface{})

	// Apply flatten rules: extract nested values into top-level keys
	for sourcePath, targetKey := range mapping.Flatten {
		if val := getNestedField(doc, sourcePath); val != nil {
			result[targetKey] = val
		}
	}

	// Include non-flattened top-level fields (those in include but not in flatten sources)
	flattenSources := make(map[string]bool)
	for src := range mapping.Flatten {
		flattenSources[src] = true
	}

	for _, field := range mapping.Include {
		if flattenSources[field] {
			continue // already handled by flatten
		}
		// Top-level fields not covered by flatten
		if !strings.Contains(field, ".") {
			if val, ok := doc[field]; ok {
				result[field] = val
			}
		}
	}

	// Apply transforms on the result doc
	for _, t := range mapping.Transforms {
		applyTransform(result, t)
	}

	return result
}

func applyTransform(doc map[string]interface{}, t Transform) {
	val, ok := doc[t.Source]
	if !ok {
		return
	}

	switch t.Type {
	case "split":
		s, ok := val.(string)
		if !ok {
			return
		}
		parts := strings.SplitN(s, t.Delimiter, -1)
		if len(parts) == 0 {
			return
		}
		idx := t.Index
		if idx < 0 {
			idx = len(parts) + idx
		}
		if idx >= 0 && idx < len(parts) {
			doc[t.Target] = parts[idx]
		}

	case "contains":
		s, ok := val.(string)
		if !ok {
			return
		}
		doc[t.Target] = strings.Contains(s, t.Substring)

	case "time_part":
		s, ok := val.(string)
		if !ok {
			return
		}
		ts, err := time.Parse(time.RFC3339, s)
		if err != nil {
			return
		}
		switch t.Part {
		case "hour_of_day":
			doc[t.Target] = ts.Hour()
		case "day_of_week":
			doc[t.Target] = ts.Weekday().String()
		}

	case "strip_prefix":
		s, ok := val.(string)
		if !ok {
			return
		}
		doc[t.Target] = strings.TrimPrefix(s, t.Prefix)

	case "truncate":
		s, ok := val.(string)
		if !ok {
			return
		}
		if t.MaxLen > 0 && len(s) > t.MaxLen {
			doc[t.Target] = s[:t.MaxLen]
		} else {
			doc[t.Target] = s
		}
	}
}

// BulkAction returns the bulk "index" action line for doc. When DocIDField is set and the
// transformed doc has that field, it becomes _id, so re-ingesting overwrites instead of duplicating.
func (c *IngestConfig) BulkAction(index string, doc map[string]interface{}) string {
	meta := map[string]string{"_index": index}
	if c.DocIDField != "" {
		if v := getNestedField(doc, c.DocIDField); v != nil {
			meta["_id"] = docIDString(v)
		}
	}
	action, _ := json.Marshal(map[string]map[string]string{"index": meta})
	return string(action)
}

func docIDString(v interface{}) string {
	if f, ok := v.(float64); ok && f == float64(int64(f)) {
		return fmt.Sprintf("%d", int64(f))
	}
	return fmt.Sprintf("%v", v)
}

// ShouldInclude returns true if the event type should be indexed.
func (c *IngestConfig) ShouldInclude(eventType string) bool {
	if len(c.IncludeTypes) == 0 {
		return true
	}
	for _, t := range c.IncludeTypes {
		if t == eventType {
			return true
		}
	}
	return false
}

// CreateTemplates creates index templates on the cluster based on the config.
// It creates one template per included type with the configured shard/replica settings.
func (c *IngestConfig) CreateTemplates(ctx context.Context, client *discover.Client) error {
	if c.Template == nil {
		return nil
	}

	shards := c.Template.Shards
	if shards <= 0 {
		shards = 1
	}
	replicas := c.Template.Replicas
	if replicas < 0 {
		replicas = 1
	}

	for _, typeName := range c.IncludeTypes {
		name := strings.ToLower(typeName)
		templateName := name + "-template"
		typeShards := shards
		if n := c.ShardOverrides[typeName]; n > 0 {
			typeShards = n
		}

		// Match both "{type}" and "{type}-<suffix>" index patterns.
		body := fmt.Sprintf(`{
			"index_patterns": ["%s", "%s-*"],
			"template": {
				"settings": {
					"number_of_shards": %d,
					"number_of_replicas": %d
				}
			}
		}`, name, name, typeShards, replicas)

		_, err := client.Put(ctx, "/_index_template/"+templateName, strings.NewReader(body))
		if err != nil {
			return fmt.Errorf("creating template %s: %w", templateName, err)
		}
	}

	return nil
}

func resolveFieldToken(doc map[string]interface{}, fieldPath string) string {
	val := getNestedField(doc, fieldPath)
	if val == nil {
		return "unknown"
	}
	return fmt.Sprintf("%v", val)
}

func resolveTimeToken(doc map[string]interface{}, fieldPath, format string) string {
	val := getNestedField(doc, fieldPath)
	if val == nil {
		return "unknown"
	}

	timeStr, ok := val.(string)
	if !ok {
		return "unknown"
	}

	// Parse the timestamp (try common formats)
	var t time.Time
	var err error
	for _, layout := range []string{
		time.RFC3339,
		"2006-01-02T15:04:05Z",
		"2006-01-02T15:04:05.000Z",
		time.RFC3339Nano,
	} {
		t, err = time.Parse(layout, timeStr)
		if err == nil {
			break
		}
	}
	if err != nil {
		return "unknown"
	}

	switch format {
	case "hourly":
		return t.Format("2006.01.02-15")
	case "daily":
		return t.Format("2006.01.02")
	case "monthly":
		return t.Format("2006.01")
	default:
		return t.Format("2006.01.02")
	}
}

func getNestedField(doc map[string]interface{}, path string) interface{} {
	parts := strings.Split(path, ".")
	var current interface{} = doc
	for _, part := range parts {
		m, ok := current.(map[string]interface{})
		if !ok {
			return nil
		}
		current = m[part]
	}
	return current
}

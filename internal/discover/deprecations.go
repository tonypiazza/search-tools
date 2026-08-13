package discover

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/aiven/cluster-assess/internal/profile"
)

// CollectDeprecations gathers deprecation information.
// For ES 8.x: reads from .logs-deprecation.* indices.
// For ES 7.x: uses the _migration/deprecations API.
// For OpenSearch: deprecation APIs don't exist — returns unavailable.
func CollectDeprecations(ctx context.Context, client *Client, version string, dist Distribution) (*profile.Deprecations, error) {
	// OpenSearch doesn't have deprecation APIs
	if dist == DistributionOpenSearch {
		return &profile.Deprecations{
			Available: false,
			Source:    "n/a (OpenSearch — no deprecation API)",
		}, nil
	}

	major := parseMajorVersion(version)

	if major >= 8 {
		return collectDeprecationsFromIndex(ctx, client)
	}
	return collectDeprecationsFromAPI(ctx, client)
}

func collectDeprecationsFromIndex(ctx context.Context, client *Client) (*profile.Deprecations, error) {
	// Search .logs-deprecation.* for deprecation entries
	query := map[string]interface{}{
		"size": 500,
		"sort": []map[string]string{{"@timestamp": "desc"}},
		"query": map[string]interface{}{
			"match_all": map[string]interface{}{},
		},
	}

	body, err := json.Marshal(query)
	if err != nil {
		return nil, err
	}

	var searchResp struct {
		Hits struct {
			Total struct {
				Value int `json:"value"`
			} `json:"total"`
			Hits []struct {
				Source struct {
					Message    string `json:"message"`
					Level      string `json:"log.level"`
					Category   string `json:"elasticsearch.event.category"`
				} `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}

	err = client.PostJSON(ctx, "/.logs-deprecation.*/_search", bytes.NewReader(body), &searchResp)
	if err != nil {
		// Index may not exist — that's fine
		if IsNotFound(err) {
			return &profile.Deprecations{Available: false}, nil
		}
		return nil, fmt.Errorf("searching deprecation logs: %w", err)
	}

	deps := &profile.Deprecations{
		Available:  true,
		Source:     "index:.logs-deprecation.*",
		TotalCount: searchResp.Hits.Total.Value,
		ByLevel:    make(map[string]int),
		ByCategory: make(map[string]int),
	}

	seen := make(map[string]bool)
	for _, hit := range searchResp.Hits.Hits {
		msg := hit.Source.Message
		if seen[msg] {
			continue
		}
		seen[msg] = true

		level := hit.Source.Level
		if level == "" {
			level = "warning"
		}
		category := hit.Source.Category
		if category == "" {
			category = "general"
		}

		deps.Items = append(deps.Items, profile.DeprecationItem{
			Level:    level,
			Message:  msg,
			Category: category,
		})
		deps.ByLevel[level]++
		deps.ByCategory[category]++
	}

	return deps, nil
}

func collectDeprecationsFromAPI(ctx context.Context, client *Client) (*profile.Deprecations, error) {
	var resp struct {
		ClusterSettings []deprecationEntry `json:"cluster_settings"`
		NodeSettings    []deprecationEntry `json:"node_settings"`
		IndexSettings   map[string][]deprecationEntry `json:"index_settings"`
		MLSettings      []deprecationEntry `json:"ml_settings"`
	}

	if err := client.GetJSON(ctx, "/_migration/deprecations", &resp); err != nil {
		if IsNotFound(err) {
			return &profile.Deprecations{Available: false}, nil
		}
		return nil, fmt.Errorf("collecting deprecations API: %w", err)
	}

	deps := &profile.Deprecations{
		Available:  true,
		Source:     "api:_migration/deprecations",
		ByLevel:    make(map[string]int),
		ByCategory: make(map[string]int),
	}

	addEntries := func(entries []deprecationEntry, category string, indices []string) {
		for _, e := range entries {
			item := profile.DeprecationItem{
				Level:                       e.Level,
				Message:                     e.Message,
				URL:                         e.URL,
				ResolveDuringRollingUpgrade: e.ResolveDuringRollingUpgrade,
				Category:                    category,
				AffectedIndices:             indices,
			}
			deps.Items = append(deps.Items, item)
			deps.ByLevel[e.Level]++
			deps.ByCategory[category]++
		}
	}

	addEntries(resp.ClusterSettings, "cluster_settings", nil)
	addEntries(resp.NodeSettings, "node_settings", nil)
	addEntries(resp.MLSettings, "ml_settings", nil)

	for indexName, entries := range resp.IndexSettings {
		addEntries(entries, "index_settings", []string{indexName})
	}

	deps.TotalCount = len(deps.Items)
	return deps, nil
}

type deprecationEntry struct {
	Level                       string `json:"level"`
	Message                     string `json:"message"`
	URL                         string `json:"url"`
	ResolveDuringRollingUpgrade bool   `json:"resolve_during_rolling_upgrade"`
}

func parseMajorVersion(version string) int {
	parts := strings.SplitN(version, ".", 2)
	if len(parts) == 0 {
		return 0
	}
	var major int
	fmt.Sscanf(parts[0], "%d", &major)
	return major
}

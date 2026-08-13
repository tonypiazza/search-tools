package ingest

import (
	"context"
	"fmt"
	"strings"

	"github.com/aiven/cluster-assess/internal/discover"
)

// DisableReplicas sets number_of_replicas to 0 on all user indices and returns
// the original replica counts for later restoration.
func DisableReplicas(ctx context.Context, client *discover.Client) (map[string]string, error) {
	// Get current settings for all indices (exclude system indices)
	var settings map[string]struct {
		Settings struct {
			Index struct {
				NumberOfReplicas string `json:"number_of_replicas"`
			} `json:"index"`
		} `json:"settings"`
	}

	if err := client.GetJSON(ctx, "/_all/_settings/index.number_of_replicas", &settings); err != nil {
		return nil, fmt.Errorf("reading replica settings: %w", err)
	}

	// Capture original values (skip system indices)
	original := make(map[string]string)
	for name, s := range settings {
		if strings.HasPrefix(name, ".") {
			continue
		}
		replicas := s.Settings.Index.NumberOfReplicas
		if replicas == "" {
			replicas = "1"
		}
		if replicas != "0" {
			original[name] = replicas
		}
	}

	if len(original) == 0 {
		return original, nil
	}

	// Set all user indices to 0 replicas
	body := `{"index.number_of_replicas": "0"}`
	_, err := client.Put(ctx, "/_all/_settings", strings.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("disabling replicas: %w", err)
	}

	return original, nil
}

// RestoreReplicas restores the original replica counts per index.
func RestoreReplicas(ctx context.Context, client *discover.Client, original map[string]string) error {
	// Group indices by replica count to minimize API calls
	byCount := make(map[string][]string)
	for name, count := range original {
		byCount[count] = append(byCount[count], name)
	}

	for count, indices := range byCount {
		target := strings.Join(indices, ",")
		body := fmt.Sprintf(`{"index.number_of_replicas": "%s"}`, count)
		_, err := client.Put(ctx, "/"+target+"/_settings", strings.NewReader(body))
		if err != nil {
			return fmt.Errorf("restoring replicas to %s: %w", count, err)
		}
	}

	return nil
}


// Package upload handles uploading signed cluster profiles to the Aiven receiving endpoint.
package upload

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"time"
)

// Default endpoint (stubbed — will be configured for production).
const DefaultEndpoint = "https://api.aiven.io/v1/cluster-profiles"

// Config holds upload configuration.
type Config struct {
	Endpoint string
	Timeout  time.Duration
}

// Upload posts a signed profile JSON to the Aiven receiving endpoint.
// Returns nil on success or an error describing what went wrong.
func Upload(ctx context.Context, cfg Config, signedJSON []byte) error {
	if cfg.Endpoint == "" {
		cfg.Endpoint = DefaultEndpoint
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = 30 * time.Second
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.Endpoint, bytes.NewReader(signedJSON))
	if err != nil {
		return fmt.Errorf("creating upload request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "cluster-assess/0.1.0")

	client := &http.Client{Timeout: cfg.Timeout}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("uploading profile: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("upload failed (status %d): %s", resp.StatusCode, string(body))
	}

	return nil
}

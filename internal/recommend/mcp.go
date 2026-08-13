package recommend

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

// Aiven API base URL.
const aivenAPIBase = "https://api.aiven.io/v1"

// AivenClient fetches plan and pricing data from the Aiven REST API.
type AivenClient struct {
	httpClient *http.Client
	token      string
	baseURL    string
}

// AivenClientConfig holds configuration for the Aiven API client.
type AivenClientConfig struct {
	Token   string // Aiven API token
	BaseURL string // Override base URL (for testing)
	Timeout time.Duration
}

// NewAivenClient creates a client for the Aiven REST API.
func NewAivenClient(cfg AivenClientConfig) (*AivenClient, error) {
	if cfg.Token == "" {
		return nil, fmt.Errorf("aiven API token is required")
	}
	if cfg.BaseURL == "" {
		cfg.BaseURL = aivenAPIBase
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = 30 * time.Second
	}

	return &AivenClient{
		httpClient: &http.Client{Timeout: cfg.Timeout},
		token:      cfg.Token,
		baseURL:    cfg.BaseURL,
	}, nil
}

// ServicePlanResponse represents the API response for listing service plans.
type ServicePlanResponse struct {
	Plans []ServicePlan `json:"service_plans"`
}

// ServicePlan represents a single plan from the Aiven API.
type ServicePlan struct {
	ServicePlan string                      `json:"service_plan"`
	NodeCount   int                         `json:"node_count"`
	Regions     map[string]ServicePlanRegion `json:"regions"`
}

// ServicePlanRegion contains per-region resource and pricing details for a plan.
type ServicePlanRegion struct {
	PriceUSD              string `json:"price_usd"`
	NodeCPUCount          int    `json:"node_cpu_count"`
	NodeMemoryMB          int    `json:"node_memory_mb"`
	DiskSpaceMB           int    `json:"disk_space_mb"`
	DiskSpaceCapMB        int    `json:"disk_space_cap_mb"`
	DiskSpaceStepMB       int    `json:"disk_space_step_mb"`
	DiskSpaceGBPriceUSD   string `json:"disk_space_gb_price_usd"`
}

// FetchPlans retrieves available OpenSearch plans for the given project and cloud.
// The cloud parameter uses Aiven cloud naming (e.g., "aws-us-east-1", "google-europe-west1").
func (c *AivenClient) FetchPlans(ctx context.Context, project, cloud string) ([]AivenPlan, error) {
	path := fmt.Sprintf("/project/%s/service-types/opensearch/plans", project)

	body, err := c.get(ctx, path)
	if err != nil {
		return nil, fmt.Errorf("fetching plans: %w", err)
	}

	var resp ServicePlanResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("parsing plans response: %w", err)
	}

	var plans []AivenPlan
	for _, sp := range resp.Plans {
		regionData, ok := sp.Regions[cloud]
		if !ok {
			continue // plan not available in this cloud/region
		}

		nodeCount := sp.NodeCount
		if nodeCount == 0 {
			nodeCount = 1
		}

		heapGB := float64(regionData.NodeMemoryMB) / 1024 / 2 // 50% of RAM → heap
		diskPerNodeGB := float64(regionData.DiskSpaceMB) / 1024 / float64(nodeCount)
		diskCapPerNodeGB := float64(regionData.DiskSpaceCapMB) / 1024 / float64(nodeCount)
		diskStepGB := float64(regionData.DiskSpaceStepMB) / 1024

		var diskGBPrice float64
		if regionData.DiskSpaceGBPriceUSD != "" {
			fmt.Sscanf(regionData.DiskSpaceGBPriceUSD, "%f", &diskGBPrice)
		}

		var planPrice float64
		if regionData.PriceUSD != "" {
			fmt.Sscanf(regionData.PriceUSD, "%f", &planPrice)
		}

		plan := AivenPlan{
			Name:           sp.ServicePlan,
			Tier:           inferTier(sp.ServicePlan, nodeCount),
			HeapGB:         heapGB,
			DiskGB:         diskPerNodeGB,
			DiskCapGB:      diskCapPerNodeGB,
			DiskStepGB:     diskStepGB,
			DiskGBPriceUSD: diskGBPrice,
			PriceUSD:       planPrice,
			CPUCores:       regionData.NodeCPUCount,
			RAMGB:          float64(regionData.NodeMemoryMB) / 1024,
			Nodes:          nodeCount,
		}
		plans = append(plans, plan)
	}

	if len(plans) == 0 {
		return nil, fmt.Errorf("no OpenSearch plans available for project %q in cloud %q", project, cloud)
	}

	return plans, nil
}

// CloudEntry represents an available cloud/region from the Aiven API.
type CloudEntry struct {
	CloudName        string `json:"cloud_name"`
	CloudDescription string `json:"description"`
	GeoRegion        string `json:"geo_region"`
}

// FetchClouds retrieves available clouds for a project.
func (c *AivenClient) FetchClouds(ctx context.Context, project string) ([]CloudEntry, error) {
	path := fmt.Sprintf("/project/%s/clouds", project)

	body, err := c.get(ctx, path)
	if err != nil {
		return nil, fmt.Errorf("fetching clouds: %w", err)
	}

	var resp struct {
		Clouds []CloudEntry `json:"clouds"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("parsing clouds response: %w", err)
	}

	return resp.Clouds, nil
}

func (c *AivenClient) get(ctx context.Context, path string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, nil)
	if err != nil {
		return nil, err
	}

	req.Header.Set("Authorization", "aivenv1 "+c.token)
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("reading response: %w", err)
	}

	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("API error (status %d): %s", resp.StatusCode, string(body))
	}

	return body, nil
}

// inferTier determines the plan tier from naming conventions and node count.
func inferTier(planName string, nodeCount int) string {
	switch {
	case nodeCount == 1:
		return "startup"
	case nodeCount == 3:
		return "business"
	case nodeCount >= 6:
		return "premium"
	default:
		return "business"
	}
}

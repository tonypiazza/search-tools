package recommend

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestNewAivenClient_RequiresToken(t *testing.T) {
	_, err := NewAivenClient(AivenClientConfig{})
	if err == nil {
		t.Fatal("expected error for empty token")
	}
}

func TestNewAivenClient_DefaultBaseURL(t *testing.T) {
	c, err := NewAivenClient(AivenClientConfig{Token: "test-token"})
	if err != nil {
		t.Fatal(err)
	}
	if c.baseURL != aivenAPIBase {
		t.Errorf("expected default base URL, got %s", c.baseURL)
	}
}

func TestFetchPlans_Success(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Verify auth header
		auth := r.Header.Get("Authorization")
		if auth != "aivenv1 test-token" {
			t.Errorf("unexpected auth header: %s", auth)
		}

		// Verify path
		expectedPath := "/project/my-project/service-types/opensearch/plans"
		if r.URL.Path != expectedPath {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}

		resp := ServicePlanResponse{
			Plans: []ServicePlan{
				{
					ServicePlan: "business-4",
					NodeCount:   3,
					Regions: map[string]ServicePlanRegion{
						"aws-us-east-1": {
							PriceUSD:            "0.50",
							NodeCPUCount:        2,
							NodeMemoryMB:        4096,
							DiskSpaceMB:         245760, // 240 GB total across nodes
							DiskSpaceCapMB:      737280, // 720 GB cap total
							DiskSpaceStepMB:     10240,  // 10 GB steps
							DiskSpaceGBPriceUSD: "0.0008",
						},
					},
				},
				{
					ServicePlan: "business-16",
					NodeCount:   3,
					Regions: map[string]ServicePlanRegion{
						"aws-us-east-1": {
							PriceUSD:            "2.00",
							NodeCPUCount:        4,
							NodeMemoryMB:        16384,
							DiskSpaceMB:         1048576,
							DiskSpaceCapMB:      3145728,
							DiskSpaceStepMB:     10240,
							DiskSpaceGBPriceUSD: "0.0006",
						},
						"google-europe-west1": {
							PriceUSD:            "2.20",
							NodeCPUCount:        4,
							NodeMemoryMB:        16384,
							DiskSpaceMB:         1048576,
							DiskSpaceCapMB:      3145728,
							DiskSpaceStepMB:     10240,
							DiskSpaceGBPriceUSD: "0.0007",
						},
					},
				},
				{
					ServicePlan: "startup-2",
					NodeCount:   1,
					Regions: map[string]ServicePlanRegion{
						"google-europe-west1": {
							PriceUSD:            "0.10",
							NodeCPUCount:        1,
							NodeMemoryMB:        2048,
							DiskSpaceMB:         81920,
							DiskSpaceCapMB:      204800,
							DiskSpaceStepMB:     10240,
							DiskSpaceGBPriceUSD: "0.001",
						},
					},
				},
			},
		}

		json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	c, _ := NewAivenClient(AivenClientConfig{Token: "test-token", BaseURL: srv.URL})

	plans, err := c.FetchPlans(context.Background(), "my-project", "aws-us-east-1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Should only get plans available in aws-us-east-1
	if len(plans) != 2 {
		t.Fatalf("expected 2 plans for aws-us-east-1, got %d", len(plans))
	}

	// Verify first plan
	p := plans[0]
	if p.Name != "business-4" {
		t.Errorf("expected business-4, got %s", p.Name)
	}
	if p.Nodes != 3 {
		t.Errorf("expected 3 nodes, got %d", p.Nodes)
	}
	if p.Tier != "business" {
		t.Errorf("expected tier=business, got %s", p.Tier)
	}
	if p.CPUCores != 2 {
		t.Errorf("expected 2 CPU cores, got %d", p.CPUCores)
	}
	// Heap = 4096 MB / 1024 / 2 = 2 GB
	if p.HeapGB != 2 {
		t.Errorf("expected 2 GB heap, got %f", p.HeapGB)
	}
	// Disk per node = 245760 MB / 1024 / 3 nodes = 80 GB
	if p.DiskGB != 80 {
		t.Errorf("expected 80 GB base disk/node, got %f", p.DiskGB)
	}
	// Disk cap per node = 737280 MB / 1024 / 3 = 240 GB
	if p.DiskCapGB != 240 {
		t.Errorf("expected 240 GB disk cap/node, got %f", p.DiskCapGB)
	}
	// Disk step = 10240 MB / 1024 = 10 GB
	if p.DiskStepGB != 10 {
		t.Errorf("expected 10 GB disk step, got %f", p.DiskStepGB)
	}
	// Disk price
	if p.DiskGBPriceUSD != 0.0008 {
		t.Errorf("expected disk price 0.0008, got %f", p.DiskGBPriceUSD)
	}
}

func TestFetchPlans_NoPlansInRegion(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		resp := ServicePlanResponse{
			Plans: []ServicePlan{
				{
					ServicePlan: "business-4",
					NodeCount:   3,
					Regions: map[string]ServicePlanRegion{
						"aws-us-east-1": {NodeCPUCount: 2, NodeMemoryMB: 4096, DiskSpaceMB: 240000},
					},
				},
			},
		}
		json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	c, _ := NewAivenClient(AivenClientConfig{Token: "token", BaseURL: srv.URL})

	_, err := c.FetchPlans(context.Background(), "proj", "azure-westeurope")
	if err == nil {
		t.Fatal("expected error for cloud with no plans")
	}
}

func TestFetchPlans_APIError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(403)
		w.Write([]byte(`{"message":"forbidden"}`))
	}))
	defer srv.Close()

	c, _ := NewAivenClient(AivenClientConfig{Token: "bad-token", BaseURL: srv.URL})

	_, err := c.FetchPlans(context.Background(), "proj", "aws-us-east-1")
	if err == nil {
		t.Fatal("expected error for 403 response")
	}
}

func TestFetchClouds_Success(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/project/my-project/clouds" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		resp := map[string]interface{}{
			"clouds": []CloudEntry{
				{CloudName: "aws-us-east-1", CloudDescription: "AWS US East", GeoRegion: "north america"},
				{CloudName: "google-europe-west1", CloudDescription: "GCP Europe West", GeoRegion: "europe"},
			},
		}
		json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	c, _ := NewAivenClient(AivenClientConfig{Token: "token", BaseURL: srv.URL})

	clouds, err := c.FetchClouds(context.Background(), "my-project")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(clouds) != 2 {
		t.Fatalf("expected 2 clouds, got %d", len(clouds))
	}
	if clouds[0].CloudName != "aws-us-east-1" {
		t.Errorf("expected aws-us-east-1, got %s", clouds[0].CloudName)
	}
}

func TestInferTier(t *testing.T) {
	tests := []struct {
		name      string
		nodeCount int
		want      string
	}{
		{"startup-4", 1, "startup"},
		{"business-8", 3, "business"},
		{"premium-64", 6, "premium"},
		{"premium-128", 9, "premium"},
		{"custom-2", 2, "business"},
	}
	for _, tc := range tests {
		got := inferTier(tc.name, tc.nodeCount)
		if got != tc.want {
			t.Errorf("inferTier(%q, %d) = %s, want %s", tc.name, tc.nodeCount, got, tc.want)
		}
	}
}

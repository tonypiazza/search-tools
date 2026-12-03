package recommend

import (
	"testing"

	"github.com/aiven/cluster-assess/internal/profile"
)

func testProfile() *profile.ClusterProfile {
	return &profile.ClusterProfile{
		Source: profile.Source{
			Type:    "self-managed",
			Version: "8.12.1",
		},
		Nodes: profile.Nodes{
			Total:  3,
			ByRole: map[string]int{"data": 3, "master": 3},
			Topologies: []profile.NodeTopology{
				{Roles: []string{"data", "master"}, Count: 3, HeapGB: 16, CPUCores: 8, DiskGB: 500},
			},
		},
		Indices: profile.Indices{
			TotalCount:         100,
			TotalDocs:          50000000,
			TotalSizeBytes:     200 * 1024 * 1024 * 1024, // 200 GB
			TotalPrimaryShards: 300,
			TotalReplicaShards: 300,
		},
	}
}

func testPlans() []AivenPlan {
	return []AivenPlan{
		{Name: "business-16", Tier: "business", HeapGB: 8, DiskGB: 350, CPUCores: 4, RAMGB: 16, Nodes: 3},
		{Name: "business-32", Tier: "business", HeapGB: 16, DiskGB: 700, CPUCores: 8, RAMGB: 32, Nodes: 3},
		{Name: "business-64", Tier: "business", HeapGB: 31, DiskGB: 1400, CPUCores: 16, RAMGB: 64, Nodes: 3},
		{Name: "startup-4", Tier: "startup", HeapGB: 2, DiskGB: 80, CPUCores: 2, RAMGB: 4, Nodes: 1},
	}
}

func TestGenerate_ProducesRecommendation(t *testing.T) {
	p := testProfile()
	plans := testPlans()

	rec, err := Generate(p, "aws", "us-east-1", plans, StrategyWorkload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if rec.Cloud != "aws" {
		t.Errorf("expected cloud=aws, got %s", rec.Cloud)
	}
	if rec.Region != "us-east-1" {
		t.Errorf("expected region=us-east-1, got %s", rec.Region)
	}
	if rec.NodeCount < 3 {
		t.Errorf("expected at least 3 nodes for HA, got %d", rec.NodeCount)
	}
	if len(rec.Candidates) == 0 {
		t.Fatal("expected at least one candidate")
	}
	// Up to 3 standard candidates + 1 custom candidate
	if len(rec.Candidates) > 4 {
		t.Errorf("expected at most 4 candidates, got %d", len(rec.Candidates))
	}
}

func TestGenerate_ExcludesStartupForHA(t *testing.T) {
	p := testProfile() // 3 nodes = requires HA
	plans := testPlans()

	rec, err := Generate(p, "aws", "us-east-1", plans, StrategyWorkload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	for _, c := range rec.Candidates {
		if c.Tier == "startup" {
			t.Error("startup tier should not appear for HA clusters")
		}
	}
}

func TestGenerate_SingleNodeNoHA(t *testing.T) {
	p := testProfile()
	p.Nodes.Total = 1
	p.Nodes.Topologies = []profile.NodeTopology{
		{Roles: []string{"data"}, Count: 1, HeapGB: 4, CPUCores: 2, DiskGB: 100},
	}
	p.Indices.TotalSizeBytes = 10 * 1024 * 1024 * 1024 // 10 GB
	p.Indices.TotalPrimaryShards = 10
	p.Indices.TotalReplicaShards = 0

	plans := testPlans()

	rec, err := Generate(p, "gcp", "europe-west1", plans, StrategyWorkload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if rec.Constraints.RequiresHA {
		t.Error("single node cluster should not require HA")
	}
}

func TestGenerate_NoSuitablePlan(t *testing.T) {
	p := testProfile()
	p.Indices.TotalSizeBytes = 100 * 1024 * 1024 * 1024 * 1024 // 100 TB

	// Only tiny plans available
	plans := []AivenPlan{
		{Name: "startup-4", Tier: "startup", HeapGB: 2, DiskGB: 80, CPUCores: 2, RAMGB: 4, Nodes: 1},
	}

	_, err := Generate(p, "aws", "us-east-1", plans, StrategyWorkload)
	if err == nil {
		t.Fatal("expected error when no plan fits")
	}
}

func TestComputeConstraints(t *testing.T) {
	p := testProfile()
	c := computeConstraints(p)

	// 600 total shards / 20 = 30 GB min heap from shards
	// Source heap: 3 nodes * 16 GB * 0.8 = 38.4 GB
	if c.MinHeapGB < 30 {
		t.Errorf("expected MinHeapGB >= 30, got %.1f", c.MinHeapGB)
	}

	if c.MinNodeCount != 3 {
		t.Errorf("expected MinNodeCount=3, got %d", c.MinNodeCount)
	}

	if !c.RequiresHA {
		t.Error("expected RequiresHA=true for 3-node cluster")
	}

	if c.MaxShardsTotal != 600 {
		t.Errorf("expected MaxShardsTotal=600, got %d", c.MaxShardsTotal)
	}
}

func TestDetectIncompatibilities_MLNodes(t *testing.T) {
	p := testProfile()
	p.Nodes.ByRole["ml"] = 2
	p.Nodes.Topologies = append(p.Nodes.Topologies, profile.NodeTopology{
		Roles: []string{"ml"},
		Count: 2,
	})

	incompat := detectIncompatibilities(p)

	found := false
	for _, inc := range incompat {
		if inc.Category == "nodes" && inc.Severity == "warning" {
			found = true
		}
	}
	if !found {
		t.Error("expected ML node incompatibility warning")
	}
}

func TestDetectIncompatibilities_ILMPolicies(t *testing.T) {
	p := testProfile()
	p.ILMPolicies = []profile.ILMPolicy{
		{Name: "hot-warm"},
		{Name: "cold-delete"},
	}

	incompat := detectIncompatibilities(p)

	found := false
	for _, inc := range incompat {
		if inc.Category == "lifecycle" {
			found = true
		}
	}
	if !found {
		t.Error("expected ILM→ISM incompatibility")
	}
}

func TestDetectIncompatibilities_CriticalDeprecation(t *testing.T) {
	p := testProfile()
	p.Deprecations = profile.Deprecations{
		Items: []profile.DeprecationItem{
			{Level: "critical", Message: "index created with 6.x", ResolveDuringRollingUpgrade: false},
		},
	}

	incompat := detectIncompatibilities(p)

	found := false
	for _, inc := range incompat {
		if inc.Severity == "blocker" {
			found = true
		}
	}
	if !found {
		t.Error("expected blocker for critical non-resolvable deprecation")
	}
}

func TestDetectIncompatibilities_UnsupportedPlugins(t *testing.T) {
	p := testProfile()
	p.Plugins = []string{"analysis-icu", "x-pack-ml", "repository-s3"}

	incompat := detectIncompatibilities(p)

	found := false
	for _, inc := range incompat {
		if inc.Category == "plugins" {
			found = true
		}
	}
	if !found {
		t.Error("expected plugin incompatibility for x-pack-ml")
	}
}

func TestDetectIncompatibilities_TransportClients(t *testing.T) {
	p := testProfile()
	p.Authentication.TransportClientsDetected = true

	incompat := detectIncompatibilities(p)

	found := false
	for _, inc := range incompat {
		if inc.Category == "connectivity" && inc.Severity == "warning" {
			found = true
		}
	}
	if !found {
		t.Error("expected transport client incompatibility warning")
	}
}

func TestDetectIncompatibilities_NoTransportClients(t *testing.T) {
	p := testProfile()
	p.Authentication.TransportClientsDetected = false

	incompat := detectIncompatibilities(p)

	for _, inc := range incompat {
		if inc.Category == "connectivity" {
			t.Error("should not flag connectivity when no transport clients detected")
		}
	}
}

func TestRankPlans_SortedByScore(t *testing.T) {
	constraints := Constraints{
		MinHeapGB:    30,
		MinDiskGB:    500,
		MinCPUCores:  16,
		MinNodeCount: 3,
		RequiresHA:   true,
	}

	plans := []AivenPlan{
		{Name: "business-64", Tier: "business", HeapGB: 31, DiskGB: 1400, CPUCores: 16, RAMGB: 64, Nodes: 3},
		{Name: "business-32", Tier: "business", HeapGB: 16, DiskGB: 700, CPUCores: 8, RAMGB: 32, Nodes: 3},
		{Name: "business-128", Tier: "business", HeapGB: 31, DiskGB: 3000, CPUCores: 32, RAMGB: 128, Nodes: 3},
	}

	candidates := rankPlans(plans, constraints)

	if len(candidates) == 0 {
		t.Fatal("expected candidates")
	}

	// Verify sorted by score ascending
	for i := 1; i < len(candidates); i++ {
		if candidates[i].Score < candidates[i-1].Score {
			t.Errorf("candidates not sorted: [%d].Score=%f < [%d].Score=%f",
				i, candidates[i].Score, i-1, candidates[i-1].Score)
		}
	}
}

func TestRankPlans_AdditionalDisk(t *testing.T) {
	// Need 600 GB total disk, plan has 100 GB base but 300 GB cap per node (3 nodes = 900 GB cap)
	constraints := Constraints{
		MinHeapGB:    10,
		MinDiskGB:    600,
		MinCPUCores:  6,
		MinNodeCount: 3,
		RequiresHA:   true,
	}

	plans := []AivenPlan{
		{
			Name:           "business-16",
			Tier:           "business",
			HeapGB:         8,
			DiskGB:         100,   // 300 GB base total
			DiskCapGB:      300,   // 900 GB cap total
			DiskStepGB:     10,    // 10 GB increments
			DiskGBPriceUSD: 0.001, // $0.001/GB/hr
			CPUCores:       4,
			Nodes:          3,
		},
	}

	candidates := rankPlans(plans, constraints)
	if len(candidates) == 0 {
		t.Fatal("expected a candidate (plan can meet disk with additional storage)")
	}

	c := candidates[0]
	if c.AdditionalDiskGB == 0 {
		t.Error("expected additional disk to be recommended")
	}
	// Need 600 total, have 300 base, need 300 more across 3 nodes = 100 per node
	if c.AdditionalDiskGB != 100 {
		t.Errorf("expected 100 GB additional/node, got %.0f", c.AdditionalDiskGB)
	}
	if c.TotalDiskGB != 200 { // 100 base + 100 additional
		t.Errorf("expected 200 GB total/node, got %.0f", c.TotalDiskGB)
	}
	// Cost: 100 GB * 3 nodes * 0.001 = 0.3
	if c.AdditionalCostUSD != 0.3 {
		t.Errorf("expected $0.30 additional cost, got $%.4f", c.AdditionalCostUSD)
	}
}

func TestRankPlans_DiskCapExceeded(t *testing.T) {
	// Need 1000 GB total, plan cap is only 600 GB total — should be excluded
	constraints := Constraints{
		MinHeapGB:    10,
		MinDiskGB:    1000,
		MinCPUCores:  6,
		MinNodeCount: 3,
		RequiresHA:   true,
	}

	plans := []AivenPlan{
		{
			Name:      "business-8",
			Tier:      "business",
			HeapGB:    4,
			DiskGB:    100,
			DiskCapGB: 200, // 600 GB total cap (3 nodes) — not enough
			CPUCores:  2,
			Nodes:     3,
		},
	}

	candidates := rankPlans(plans, constraints)
	if len(candidates) != 0 {
		t.Errorf("expected no candidates (disk cap exceeded), got %d", len(candidates))
	}
}

func TestRankPlans_DiskStepRounding(t *testing.T) {
	// Need 350 GB total. Base = 300 (3*100). Need 50 more total = ~17 per node.
	// Step = 10 GB, so should round up to 20 per node.
	constraints := Constraints{
		MinHeapGB:    10,
		MinDiskGB:    350,
		MinCPUCores:  6,
		MinNodeCount: 3,
		RequiresHA:   true,
	}

	plans := []AivenPlan{
		{
			Name:       "business-8",
			Tier:       "business",
			HeapGB:     4,
			DiskGB:     100,
			DiskCapGB:  500,
			DiskStepGB: 10,
			CPUCores:   2,
			Nodes:      3,
		},
	}

	candidates := rankPlans(plans, constraints)
	if len(candidates) == 0 {
		t.Fatal("expected a candidate")
	}

	c := candidates[0]
	// 50 / 3 = 16.67, rounded up to 20 (next multiple of 10)
	if c.AdditionalDiskGB != 20 {
		t.Errorf("expected 20 GB additional/node (rounded to step), got %.0f", c.AdditionalDiskGB)
	}
}

func TestRankPlans_PrefersBaseDiskOverAdditional(t *testing.T) {
	// Two plans can both meet 500 GB disk:
	// Plan A: 200 GB base/node (600 total), no additional needed
	// Plan B: 100 GB base/node + 100 additional/node (600 total)
	// Plan A should score better (less reliance on additional storage)
	constraints := Constraints{
		MinHeapGB:    10,
		MinDiskGB:    500,
		MinCPUCores:  6,
		MinNodeCount: 3,
		RequiresHA:   true,
	}

	plans := []AivenPlan{
		{
			Name:           "plan-b",
			Tier:           "business",
			HeapGB:         8,
			DiskGB:         100,
			DiskCapGB:      300,
			DiskStepGB:     10,
			DiskGBPriceUSD: 0.001,
			CPUCores:       4,
			Nodes:          3,
		},
		{
			Name:      "plan-a",
			Tier:      "business",
			HeapGB:    8,
			DiskGB:    200,
			DiskCapGB: 400,
			CPUCores:  4,
			Nodes:     3,
		},
	}

	candidates := rankPlans(plans, constraints)
	if len(candidates) < 2 {
		t.Fatalf("expected 2 candidates, got %d", len(candidates))
	}

	// Plan A (no additional) should rank first
	if candidates[0].Plan != "plan-a" {
		t.Errorf("expected plan-a to rank first (no additional disk needed), got %s", candidates[0].Plan)
	}
	if candidates[0].AdditionalDiskGB != 0 {
		t.Errorf("expected plan-a to need no additional disk, got %.0f", candidates[0].AdditionalDiskGB)
	}
	if candidates[1].AdditionalDiskGB == 0 {
		t.Error("expected plan-b to need additional disk")
	}
}

func TestGenerate_IncludesAdditionalDisk(t *testing.T) {
	p := testProfile()
	p.Indices.TotalSizeBytes = 500 * 1024 * 1024 * 1024 // 500 GB

	plans := []AivenPlan{
		{
			Name:           "business-32",
			Tier:           "business",
			HeapGB:         16,
			DiskGB:         200,
			DiskCapGB:      1000,
			DiskStepGB:     50,
			DiskGBPriceUSD: 0.0005,
			CPUCores:       8,
			Nodes:          3,
		},
	}

	rec, err := Generate(p, "aws", "us-east-1", plans, StrategyWorkload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if rec.TotalDiskGB == 0 {
		t.Error("expected TotalDiskGB to be populated")
	}
	// Recommendation should reflect the best candidate's disk config
	if rec.TotalDiskGB != rec.Candidates[0].TotalDiskGB {
		t.Error("recommendation TotalDiskGB should match best candidate")
	}
}

// --- Workload-based sizing tests ---

func TestDetermineSizingConfidence_High(t *testing.T) {
	p := testProfile()
	p.Monitoring = profile.Monitoring{Available: true, RangeDays: 14}

	conf, _, margin := determineSizingConfidence(p)
	if conf != ConfidenceHigh {
		t.Errorf("expected high confidence, got %s", conf)
	}
	if margin != marginHigh {
		t.Errorf("expected margin %.1f, got %.1f", marginHigh, margin)
	}
}

func TestDetermineSizingConfidence_Medium_Monitoring(t *testing.T) {
	p := testProfile()
	p.Monitoring = profile.Monitoring{Available: true, RangeDays: 3}

	conf, _, margin := determineSizingConfidence(p)
	if conf != ConfidenceMedium {
		t.Errorf("expected medium confidence, got %s", conf)
	}
	if margin != marginMedium {
		t.Errorf("expected margin %.1f, got %.1f", marginMedium, margin)
	}
}

func TestDetermineSizingConfidence_Medium_Workload(t *testing.T) {
	p := testProfile()
	p.Workload = profile.Workload{
		Indexing: profile.WorkloadIndexing{DocsPerSec: 5000},
	}

	conf, _, _ := determineSizingConfidence(p)
	if conf != ConfidenceMedium {
		t.Errorf("expected medium confidence from workload data, got %s", conf)
	}
}

func TestDetermineSizingConfidence_Low(t *testing.T) {
	p := testProfile()
	// No monitoring, no workload data

	conf, _, margin := determineSizingConfidence(p)
	if conf != ConfidenceLow {
		t.Errorf("expected low confidence, got %s", conf)
	}
	if margin != marginLow {
		t.Errorf("expected margin %.1f, got %.1f", marginLow, margin)
	}
}

func TestComputeCPURequirement_FromMonitoring(t *testing.T) {
	p := testProfile()
	p.Monitoring = profile.Monitoring{Available: true, RangeDays: 7, PeakCPUPercent: 50}
	// 3 nodes × 8 cores = 24 total. Peak 50% = 12 cores effective. margin 1.0 → 12
	cpu := computeCPURequirement(p, marginHigh)
	if cpu != 12 {
		t.Errorf("expected 12 CPU cores from monitoring peak, got %d", cpu)
	}
}

func TestComputeCPURequirement_FromWorkload(t *testing.T) {
	p := testProfile()
	p.Workload = profile.Workload{
		Indexing: profile.WorkloadIndexing{DocsPerSec: 10000},  // 2 cores
		Search:   profile.WorkloadSearch{QueriesPerSec: 1000},  // 2 cores
	}
	// 4 cores × 1.2 margin = 4.8 → 5
	cpu := computeCPURequirement(p, marginMedium)
	if cpu != 5 {
		t.Errorf("expected 5 CPU cores from workload, got %d", cpu)
	}
}

func TestComputeCPURequirement_Fallback(t *testing.T) {
	p := testProfile()
	// No monitoring, no workload → fallback to source CPU × 0.7
	// 3 nodes × 8 cores × 0.7 = 16.8 → 17
	cpu := computeCPURequirement(p, marginLow)
	if cpu != 17 {
		t.Errorf("expected 17 CPU cores from fallback, got %d", cpu)
	}
}

func TestConsolidateRoles_DedicatedMasters(t *testing.T) {
	p := &profile.ClusterProfile{
		Nodes: profile.Nodes{
			Total:  9,
			ByRole: map[string]int{"master": 3, "data": 6, "ingest": 6},
			Topologies: []profile.NodeTopology{
				{Roles: []string{"master"}, Count: 3, HeapGB: 4, CPUCores: 2},
				{Roles: []string{"data", "ingest"}, Count: 6, HeapGB: 31, CPUCores: 16},
			},
		},
	}

	rc := consolidateRoles(p)
	if rc.SourceNodes != 9 {
		t.Errorf("expected 9 source nodes, got %d", rc.SourceNodes)
	}
	if rc.EliminatedNodes != 3 {
		t.Errorf("expected 3 eliminated nodes (dedicated masters), got %d", rc.EliminatedNodes)
	}
	if rc.ConsolidatedNodes != 6 {
		t.Errorf("expected 6 consolidated nodes, got %d", rc.ConsolidatedNodes)
	}
}

func TestConsolidateRoles_MLNodes(t *testing.T) {
	p := &profile.ClusterProfile{
		Nodes: profile.Nodes{
			Total:  8,
			ByRole: map[string]int{"data": 6, "master": 6, "ml": 2},
			Topologies: []profile.NodeTopology{
				{Roles: []string{"data", "master"}, Count: 6, HeapGB: 16, CPUCores: 8},
				{Roles: []string{"ml"}, Count: 2, HeapGB: 8, CPUCores: 4},
			},
		},
	}

	rc := consolidateRoles(p)
	if rc.EliminatedNodes != 2 {
		t.Errorf("expected 2 eliminated (ML), got %d", rc.EliminatedNodes)
	}
}

func TestConsolidateRoles_AllDataNodes(t *testing.T) {
	p := testProfile()
	rc := consolidateRoles(p)
	if rc.EliminatedNodes != 0 {
		t.Errorf("expected 0 eliminated for all-data topology, got %d", rc.EliminatedNodes)
	}
}

func TestComputeConstraints_StripsOverProvisionedHeap(t *testing.T) {
	p := testProfile()
	p.ProvisioningAssessment = profile.ProvisioningAssessment{
		Overall: "over-provisioned",
		Signals: []profile.AssessmentSignal{
			{Resource: "heap", Status: "over-provisioned"},
		},
	}

	c := computeConstraints(p)
	// Should use shard floor only: 600 shards / 20 = 30 GB (no margin inflation for low confidence)
	// With low confidence margin (1.3): 30 * 1.3 = 39... but over-provisioned resets to floor
	expectedFloor := float64(600) / 20.0 // 30 GB — no margin when over-provisioned
	if c.MinHeapGB != expectedFloor {
		t.Errorf("expected heap floor %.1f GB (over-provisioned stripped), got %.1f", expectedFloor, c.MinHeapGB)
	}
}

func TestCostEstimate(t *testing.T) {
	p := testProfile()
	plans := []AivenPlan{
		{
			Name:           "business-32",
			Tier:           "business",
			HeapGB:         16,
			DiskGB:         700,
			DiskCapGB:      2000,
			PriceUSD:       2.50,
			DiskGBPriceUSD: 0.001,
			CPUCores:       8,
			Nodes:          3,
		},
	}

	rec, err := Generate(p, "aws", "us-east-1", plans, StrategyWorkload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if rec.CostEstimate.AivenMonthlyCost == 0 {
		t.Error("expected non-zero monthly cost")
	}
	// Plan: $2.50/hr × 730 = $1825/mo
	expectedPlanCost := 2.50 * 730
	if rec.CostEstimate.PlanCostMonthly != expectedPlanCost {
		t.Errorf("expected plan cost $%.2f/mo, got $%.2f", expectedPlanCost, rec.CostEstimate.PlanCostMonthly)
	}
}

// --- Strategy tests ---

// --- Workload classification influence tests ---

func TestComputeConstraints_WriteHeavyBoostsCPU(t *testing.T) {
	p := testProfile()
	p.Workload = profile.Workload{
		Classification: profile.WorkloadClassification{Pattern: "write-heavy", WriteRatio: 0.9, ReadRatio: 0.1},
		Indexing:       profile.WorkloadIndexing{DocsPerSec: 50000},
		Search:         profile.WorkloadSearch{QueriesPerSec: 5000},
	}

	withClassification := computeConstraints(p)

	// Remove classification and compute again
	p.Workload.Classification = profile.WorkloadClassification{Pattern: "balanced", WriteRatio: 0.5, ReadRatio: 0.5}
	withoutClassification := computeConstraints(p)

	if withClassification.MinCPUCores <= withoutClassification.MinCPUCores {
		t.Errorf("write-heavy should boost CPU: got %d (write-heavy) vs %d (balanced)",
			withClassification.MinCPUCores, withoutClassification.MinCPUCores)
	}
}

func TestComputeConstraints_ReadHeavyBoostsHeap(t *testing.T) {
	p := testProfile()
	p.Workload = profile.Workload{
		Classification: profile.WorkloadClassification{Pattern: "read-heavy", WriteRatio: 0.1, ReadRatio: 0.9},
		Indexing:       profile.WorkloadIndexing{DocsPerSec: 500},
		Search:         profile.WorkloadSearch{QueriesPerSec: 5000},
	}

	withClassification := computeConstraints(p)

	p.Workload.Classification = profile.WorkloadClassification{Pattern: "balanced", WriteRatio: 0.5, ReadRatio: 0.5}
	withoutClassification := computeConstraints(p)

	if withClassification.MinHeapGB <= withoutClassification.MinHeapGB {
		t.Errorf("read-heavy should boost heap: got %.1f (read-heavy) vs %.1f (balanced)",
			withClassification.MinHeapGB, withoutClassification.MinHeapGB)
	}
}

func TestComputeConstraints_BurstyBoostsCPU(t *testing.T) {
	p := testProfile()
	p.Workload = profile.Workload{
		Classification: profile.WorkloadClassification{Pattern: "balanced", BurstFactor: 4.0},
		Indexing:       profile.WorkloadIndexing{DocsPerSec: 5000},
		Search:         profile.WorkloadSearch{QueriesPerSec: 2000},
	}

	bursty := computeConstraints(p)

	p.Workload.Classification.BurstFactor = 1.0
	steady := computeConstraints(p)

	if bursty.MinCPUCores <= steady.MinCPUCores {
		t.Errorf("bursty workload should boost CPU: got %d (bursty) vs %d (steady)",
			bursty.MinCPUCores, steady.MinCPUCores)
	}
}

func TestComputeConstraints_WorkloadPatternStored(t *testing.T) {
	p := testProfile()
	p.Workload = profile.Workload{
		Classification: profile.WorkloadClassification{Pattern: "write-heavy", BurstFactor: 3.5},
		Indexing:       profile.WorkloadIndexing{DocsPerSec: 10000},
	}

	c := computeConstraints(p)

	if c.WorkloadPattern != "write-heavy" {
		t.Errorf("expected workload pattern in constraints, got %q", c.WorkloadPattern)
	}
	if c.BurstFactor != 3.5 {
		t.Errorf("expected burst factor 3.5, got %.1f", c.BurstFactor)
	}
}

func TestRankPlans_WriteHeavyPrefersCPU(t *testing.T) {
	constraints := Constraints{
		MinHeapGB:       30,
		MinDiskGB:       500,
		MinCPUCores:     12,
		MinNodeCount:    3,
		RequiresHA:      true,
		WorkloadPattern: "write-heavy",
	}

	plans := []AivenPlan{
		{Name: "high-heap", Tier: "business", HeapGB: 31, DiskGB: 700, CPUCores: 4, Nodes: 3, PriceUSD: 3.0},
		{Name: "high-cpu", Tier: "business", HeapGB: 16, DiskGB: 700, CPUCores: 16, Nodes: 3, PriceUSD: 3.0},
	}

	candidates := rankPlans(plans, constraints)
	if len(candidates) < 2 {
		t.Fatalf("expected 2 candidates, got %d", len(candidates))
	}

	// high-cpu should rank better for write-heavy (gets -5 bonus)
	if candidates[0].Plan != "high-cpu" {
		t.Errorf("expected high-cpu to rank first for write-heavy, got %s", candidates[0].Plan)
	}
}

func TestRankPlans_ReadHeavyPrefersHeap(t *testing.T) {
	constraints := Constraints{
		MinHeapGB:       30,
		MinDiskGB:       500,
		MinCPUCores:     8,
		MinNodeCount:    3,
		RequiresHA:      true,
		WorkloadPattern: "read-heavy",
	}

	// Same price, same disk, both meet heap minimum — high-heap gets bonus
	plans := []AivenPlan{
		{Name: "standard", Tier: "business", HeapGB: 11, DiskGB: 700, CPUCores: 8, Nodes: 3, PriceUSD: 3.0},
		{Name: "high-heap", Tier: "business", HeapGB: 16, DiskGB: 700, CPUCores: 8, Nodes: 3, PriceUSD: 3.0},
	}

	candidates := rankPlans(plans, constraints)
	if len(candidates) < 2 {
		t.Fatalf("expected 2 candidates, got %d", len(candidates))
	}

	// high-heap (16GB) gets -5 bonus for read-heavy; standard (11GB) does not
	if candidates[0].Plan != "high-heap" {
		t.Errorf("expected high-heap to rank first for read-heavy, got %s (scores: %.1f vs %.1f)",
			candidates[0].Plan, candidates[0].Score, candidates[1].Score)
	}
}

func TestGenerate_ResourceMatchStrategy(t *testing.T) {
	p := testProfile()
	plans := []AivenPlan{
		{Name: "business-32", Tier: "business", HeapGB: 16, DiskGB: 700, DiskCapGB: 2000, CPUCores: 8, Nodes: 3, PriceUSD: 2.0},
		{Name: "business-64", Tier: "business", HeapGB: 31, DiskGB: 1400, DiskCapGB: 4000, CPUCores: 16, Nodes: 3, PriceUSD: 4.0},
	}

	rec, err := Generate(p, "aws", "us-east-1", plans, StrategyResourceMatch)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if rec.Constraints.ConfidenceNote == "" {
		t.Error("expected confidence note for resources strategy")
	}
	if rec.Constraints.Confidence != "n/a" {
		t.Errorf("expected confidence 'n/a' for resources strategy, got %s", rec.Constraints.Confidence)
	}
}

func TestComputeConstraintsResourceMatch(t *testing.T) {
	p := testProfile()
	// Source: 3 data nodes × 16 GB heap × 8 CPU × 500 GB disk
	c := computeConstraintsResourceMatch(p)

	// Heap: max(600/20=30, 3*16=48) = 48 GB
	if c.MinHeapGB != 48 {
		t.Errorf("expected 48 GB heap (matches source), got %.1f", c.MinHeapGB)
	}
	// Disk: 3 * 500 = 1500 GB
	if c.MinDiskGB != 1500 {
		t.Errorf("expected 1500 GB disk (matches source), got %.1f", c.MinDiskGB)
	}
	// CPU: 3 * 8 = 24
	if c.MinCPUCores != 24 {
		t.Errorf("expected 24 CPU cores (matches source), got %d", c.MinCPUCores)
	}
	if c.SafetyMargin != 1.0 {
		t.Errorf("expected safety margin 1.0, got %.1f", c.SafetyMargin)
	}
}

func TestResourceMatch_LargerConstraintsThanWorkload(t *testing.T) {
	p := testProfile()
	// With monitoring showing low usage, workload strategy should produce smaller constraints
	p.Monitoring = profile.Monitoring{Available: true, RangeDays: 14, PeakCPUPercent: 30}
	p.Workload = profile.Workload{
		MemoryPressure: profile.WorkloadMemory{AvgHeapUsedPercent: 30, MaxHeapUsedPercent: 40},
	}
	p.ProvisioningAssessment = profile.ProvisioningAssessment{
		Overall: "over-provisioned",
		Signals: []profile.AssessmentSignal{{Resource: "heap", Status: "over-provisioned"}},
	}

	workloadC := computeConstraints(p)
	resourceC := computeConstraintsResourceMatch(p)

	// Resource-match should produce larger (or equal) heap than workload when over-provisioned
	if resourceC.MinHeapGB < workloadC.MinHeapGB {
		t.Errorf("resources strategy heap (%.1f) should be >= workload heap (%.1f) for over-provisioned cluster",
			resourceC.MinHeapGB, workloadC.MinHeapGB)
	}
}

func TestHasDataRole(t *testing.T) {
	tests := []struct {
		roles []string
		want  bool
	}{
		{[]string{"data", "master"}, true},
		{[]string{"data_hot", "ingest"}, true},
		{[]string{"data_warm"}, true},
		{[]string{"master", "ingest"}, false},
		{[]string{"ml"}, false},
		{[]string{"coordinating_only"}, false},
	}
	for _, tc := range tests {
		got := hasDataRole(tc.roles)
		if got != tc.want {
			t.Errorf("hasDataRole(%v) = %v, want %v", tc.roles, got, tc.want)
		}
	}
}

func TestAnalyzeILMConversion_ExcludesUnusedBuiltIns(t *testing.T) {
	hot := map[string]profile.ILMPhase{"hot": {MinAge: "0ms", Actions: []string{"rollover"}}}
	summary := AnalyzeILMConversion([]profile.ILMPolicy{
		{Name: "ilm-history-ilm-policy", BuiltIn: true, Phases: hot},
		{Name: "logs", BuiltIn: true, Phases: hot, UsedByIndices: 4},
		{Name: "app-retention", Phases: hot, UsedByIndices: 2},
		{Name: "old-retention", Phases: hot},
	})
	if summary.BuiltInExcluded != 1 {
		t.Errorf("BuiltInExcluded = %d, want 1 (unused built-in only)", summary.BuiltInExcluded)
	}
	if summary.TotalPolicies != 3 || summary.Supported != 3 {
		t.Errorf("TotalPolicies = %d, Supported = %d, want 3 and 3", summary.TotalPolicies, summary.Supported)
	}
	if summary.InUse != 2 {
		t.Errorf("InUse = %d, want 2", summary.InUse)
	}
}

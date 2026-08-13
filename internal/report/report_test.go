package report

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/aiven/cluster-assess/internal/recommend"
)

func testRecommendation() *recommend.Recommendation {
	return &recommend.Recommendation{
		Tier:             "business",
		Plan:             "business-32",
		NodeCount:        3,
		TotalDiskGB:      700,
		AdditionalDiskGB: 0,
		Cloud:            "aws",
		Region:           "us-east-1",
		Candidates: []recommend.Candidate{
			{Plan: "business-32", Tier: "business", NodeCount: 3, HeapGB: 16, DiskGB: 700, TotalDiskGB: 700, CPUCores: 8, Score: 5.0, MonthlyCostUSD: 1825, Reason: "meets all constraints"},
			{Plan: "business-64", Tier: "business", NodeCount: 3, HeapGB: 31, DiskGB: 1400, TotalDiskGB: 1400, CPUCores: 16, Score: 15.0, MonthlyCostUSD: 3650, Reason: "meets all constraints"},
		},
		Constraints: recommend.Constraints{
			Confidence:     "high",
			ConfidenceNote: "Sized to observed peaks over 7 days of monitoring data",
			MinHeapGB:      38.4,
			MinDiskGB:      528.0,
			MinCPUCores:    24,
			MinNodeCount:   3,
			MaxShardsTotal: 600,
			RequiresHA:     true,
		},
		RoleConsolidation: recommend.RoleConsolidation{
			SourceNodes:       9,
			EliminatedNodes:   3,
			EliminatedRoles:   []string{"ml"},
			ConsolidatedNodes: 6,
			Summary:           "Source has 9 nodes across 4 roles. 3 nodes eliminated (dedicated masters, ML, frozen). Aiven consolidates remaining workload into 6+ homogeneous nodes.",
		},
		CostEstimate: recommend.CostEstimate{
			AivenMonthlyCost:   1825.00,
			PlanCostMonthly:    1825.00,
			AdditionalDiskCost: 0,
		},
		Incompatibilities: []recommend.Incompatibility{
			{Category: "lifecycle", Detail: "2 ILM policies require conversion to ISM", Severity: "warning"},
		},
	}
}

func TestFormatJSON_ValidJSON(t *testing.T) {
	rec := testRecommendation()
	data, err := FormatJSON(rec)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var parsed map[string]interface{}
	if err := json.Unmarshal(data, &parsed); err != nil {
		t.Fatalf("output is not valid JSON: %v", err)
	}

	if parsed["plan"] != "business-32" {
		t.Errorf("expected plan=business-32, got %v", parsed["plan"])
	}
	if parsed["cloud"] != "aws" {
		t.Errorf("expected cloud=aws, got %v", parsed["cloud"])
	}
}

func TestFormatJSON_ContainsAllFields(t *testing.T) {
	rec := testRecommendation()
	data, err := FormatJSON(rec)
	if err != nil {
		t.Fatal(err)
	}
	s := string(data)

	required := []string{"tier", "plan", "node_count", "cloud", "region", "candidates", "constraints", "role_consolidation", "cost_estimate"}
	for _, field := range required {
		if !strings.Contains(s, `"`+field+`"`) {
			t.Errorf("JSON output missing field %q", field)
		}
	}
}

func TestFormatHuman_ContainsPlan(t *testing.T) {
	rec := testRecommendation()
	output := FormatHuman(rec)

	if !strings.Contains(output, "business-32") {
		t.Error("human output should contain plan name")
	}
	if !strings.Contains(output, "business") {
		t.Error("human output should contain tier")
	}
	if !strings.Contains(output, "aws") {
		t.Error("human output should contain cloud")
	}
}

func TestFormatHuman_ContainsConfidence(t *testing.T) {
	rec := testRecommendation()
	output := FormatHuman(rec)

	if !strings.Contains(output, "high") {
		t.Error("human output should contain confidence level")
	}
	if !strings.Contains(output, "7 days") {
		t.Error("human output should contain confidence note")
	}
}

func TestFormatHuman_ContainsCost(t *testing.T) {
	rec := testRecommendation()
	output := FormatHuman(rec)

	if !strings.Contains(output, "1825") {
		t.Error("human output should contain monthly cost")
	}
	if !strings.Contains(output, "Estimated Cost") {
		t.Error("human output should contain cost section")
	}
}

func TestFormatHuman_ContainsRoleConsolidation(t *testing.T) {
	rec := testRecommendation()
	output := FormatHuman(rec)

	if !strings.Contains(output, "Role Consolidation") {
		t.Error("human output should contain role consolidation section")
	}
	if !strings.Contains(output, "9 nodes") {
		t.Error("human output should contain source node count")
	}
}

func TestFormatHuman_ContainsIncompatibilities(t *testing.T) {
	rec := testRecommendation()
	output := FormatHuman(rec)

	if !strings.Contains(output, "ILM") {
		t.Error("human output should contain incompatibility about ILM")
	}
	if !strings.Contains(output, "Migration Notes") {
		t.Error("human output should contain migration notes section")
	}
}

func TestFormatHuman_ContainsAlternatives(t *testing.T) {
	rec := testRecommendation()
	output := FormatHuman(rec)

	if !strings.Contains(output, "Alternative Plans") {
		t.Error("human output should contain alternatives section")
	}
	if !strings.Contains(output, "business-64") {
		t.Error("human output should contain alternative plan name")
	}
	if !strings.Contains(output, "$3650") {
		t.Error("human output should contain alternative cost")
	}
}

func TestFormatHuman_WithExplanation(t *testing.T) {
	rec := testRecommendation()
	rec.Explanation = "This plan provides headroom for growth."
	output := FormatHuman(rec)

	if !strings.Contains(output, "Analysis") {
		t.Error("human output should contain analysis section")
	}
	if !strings.Contains(output, "headroom") {
		t.Error("human output should contain explanation text")
	}
}

func TestFormatHuman_NoAlternativesWhenSingle(t *testing.T) {
	rec := testRecommendation()
	rec.Candidates = rec.Candidates[:1]

	output := FormatHuman(rec)

	if strings.Contains(output, "Alternative Plans") {
		t.Error("should not show alternatives section with single candidate")
	}
}

func TestFormatHuman_WithAdditionalDisk(t *testing.T) {
	rec := testRecommendation()
	rec.AdditionalDiskGB = 200
	rec.TotalDiskGB = 900
	rec.CostEstimate.AdditionalDiskCost = 146.00
	rec.CostEstimate.AivenMonthlyCost = 1971.00

	output := FormatHuman(rec)

	if !strings.Contains(output, "additional") {
		t.Error("should show additional disk info")
	}
	if !strings.Contains(output, "Add'l Disk") {
		t.Error("should show additional disk cost breakdown")
	}
}

func TestFormatHuman_NoRoleConsolidationWhenNoneEliminated(t *testing.T) {
	rec := testRecommendation()
	rec.RoleConsolidation.EliminatedNodes = 0

	output := FormatHuman(rec)

	if strings.Contains(output, "Role Consolidation") {
		t.Error("should not show role consolidation when no nodes eliminated")
	}
}

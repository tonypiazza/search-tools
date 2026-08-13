// Package report handles output formatting for recommendations.
package report

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"

	"github.com/aiven/cluster-assess/internal/recommend"
)

// FormatJSON returns the recommendation as indented JSON.
func FormatJSON(rec *recommend.Recommendation) ([]byte, error) {
	return json.MarshalIndent(rec, "", "  ")
}

// FormatHuman returns a human-readable summary of the recommendation.
func FormatHuman(rec *recommend.Recommendation) string {
	var sb strings.Builder

	sb.WriteString("═══════════════════════════════════════════════════════════\n")
	sb.WriteString("  Aiven for OpenSearch — Recommendation\n")
	sb.WriteString("═══════════════════════════════════════════════════════════\n\n")

	// Confidence
	sb.WriteString(fmt.Sprintf("  Confidence:        %s\n", rec.Constraints.Confidence))
	sb.WriteString(fmt.Sprintf("                     %s\n", rec.Constraints.ConfidenceNote))
	sb.WriteString("\n")

	// Recommendation
	sb.WriteString(fmt.Sprintf("  Recommended Plan:  %s (%s tier)\n", rec.Plan, rec.Tier))
	sb.WriteString(fmt.Sprintf("  Node Count:        %d\n", rec.NodeCount))
	sb.WriteString(fmt.Sprintf("  Disk per Node:     %.0f GB", rec.TotalDiskGB))
	if rec.AdditionalDiskGB > 0 {
		sb.WriteString(fmt.Sprintf(" (%.0f GB base + %.0f GB additional)", rec.TotalDiskGB-rec.AdditionalDiskGB, rec.AdditionalDiskGB))
	}
	sb.WriteString("\n")
	sb.WriteString(fmt.Sprintf("  Cloud / Region:    %s / %s\n", rec.Cloud, rec.Region))
	sb.WriteString("\n")

	// Cost
	sb.WriteString("  Estimated Cost:\n")
	sb.WriteString(fmt.Sprintf("    Monthly Total:   $%.2f/mo\n", rec.CostEstimate.AivenMonthlyCost))
	if rec.CostEstimate.AdditionalDiskCost > 0 {
		sb.WriteString(fmt.Sprintf("      Plan:          $%.2f/mo\n", rec.CostEstimate.PlanCostMonthly))
		sb.WriteString(fmt.Sprintf("      Add'l Disk:    $%.2f/mo\n", rec.CostEstimate.AdditionalDiskCost))
	}
	sb.WriteString("\n")

	// Role consolidation
	if rec.RoleConsolidation.EliminatedNodes > 0 {
		sb.WriteString("  Role Consolidation:\n")
		sb.WriteString(fmt.Sprintf("    %s\n", rec.RoleConsolidation.Summary))
		sb.WriteString("\n")
	}

	// Constraints
	sb.WriteString("  Minimum Requirements:\n")
	nodeNote := ""
	if rec.RoleConsolidation.EliminatedNodes > 0 {
		nodeWord := "node"
		if rec.RoleConsolidation.EliminatedNodes > 1 {
			nodeWord = "nodes"
		}
		nodeNote = fmt.Sprintf("  (%d %s eliminated with %s role)", rec.RoleConsolidation.EliminatedNodes, nodeWord, strings.Join(rec.RoleConsolidation.EliminatedRoles, ", "))
	}
	sb.WriteString(fmt.Sprintf("    Nodes:           %d%s\n", rec.NodeCount, nodeNote))
	sb.WriteString(fmt.Sprintf("    Total RAM:       %.0f GB\n", math.Ceil(rec.Constraints.MinHeapGB*2)))
	sb.WriteString(fmt.Sprintf("    Total Disk:      %.0f GB\n", math.Ceil(rec.Constraints.MinDiskGB)))
	sb.WriteString(fmt.Sprintf("    Total CPU Cores: %d\n", rec.Constraints.MinCPUCores))
	sb.WriteString("\n")

	// Candidates
	if len(rec.Candidates) > 1 {
		sb.WriteString("  Alternative Plans:\n")
		for i, c := range rec.Candidates {
			if i == 0 {
				continue
			}
			diskInfo := fmt.Sprintf("%.0fGB disk/node", c.TotalDiskGB)
			if c.AdditionalDiskGB > 0 {
				diskInfo += fmt.Sprintf(" (+%.0fGB add'l)", c.AdditionalDiskGB)
			}
			if c.Plan == "custom" {
				sb.WriteString(fmt.Sprintf("    %d. custom — %d nodes, %.0fGB RAM/node, %s — %s\n",
					i, c.NodeCount, c.HeapGB*2, diskInfo, c.Reason))
			} else {
				sb.WriteString(fmt.Sprintf("    %d. %s (%s) — %d nodes, %.0fGB RAM/node, %s — $%.0f/mo\n",
					i, c.Plan, c.Tier, c.NodeCount, c.HeapGB*2, diskInfo, c.MonthlyCostUSD))
			}
		}
		sb.WriteString("\n")
	}

	// Custom plan link
	for _, c := range rec.Candidates {
		if c.Plan == "custom" {
			sb.WriteString("    https://aiven.io/docs/platform/howto/custom-plans\n\n")
			break
		}
	}

	// Incompatibilities
	if len(rec.Incompatibilities) > 0 {
		sb.WriteString("  Migration Notes:\n")
		for _, inc := range rec.Incompatibilities {
			icon := "i"
			switch inc.Severity {
			case "blocker":
				icon = "X"
			case "warning":
				icon = "!"
			}
			sb.WriteString(fmt.Sprintf("    [%s] %s: %s\n", icon, inc.Category, inc.Detail))
			if inc.Link != "" {
				sb.WriteString(fmt.Sprintf("        %s\n", inc.Link))
			}
		}
		sb.WriteString("\n")
	}

	// Explanation
	if rec.Explanation != "" {
		sb.WriteString("  Analysis:\n")
		for _, line := range strings.Split(rec.Explanation, "\n") {
			sb.WriteString("    " + line + "\n")
		}
		sb.WriteString("\n")
	}

	sb.WriteString("═══════════════════════════════════════════════════════════\n")

	return sb.String()
}

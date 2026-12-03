package recommend

import (
	_ "embed"
	"encoding/json"

	"github.com/aiven/cluster-assess/internal/profile"
)

// TODO: Refactor to fetch this mapping from a published URL once the
// opensearch-migrations repo publishes it. Currently embedded at build time.
// Source of truth: https://github.com/opensearch-project/opensearch-migrations
//
//go:embed ilm-ism-mapping.json
var ilmISMMappingJSON []byte

// ILMISMMapping holds the conversion rules.
type ILMISMMapping struct {
	Version        string                      `json:"version"`
	ActionMappings map[string]ActionMapping    `json:"action_mappings"`
	PhaseMapping   PhaseMapping                `json:"phase_mapping"`
	Statuses       map[string]string           `json:"statuses"`
}

// ActionMapping describes how one ILM action maps to ISM.
type ActionMapping struct {
	Status       string            `json:"status"`
	ISMActions   []string          `json:"ism_actions"`
	Notes        string            `json:"notes,omitempty"`
	ParamMappings map[string]string `json:"param_mappings,omitempty"`
}

// PhaseMapping describes which ILM phases are supported.
type PhaseMapping struct {
	SupportedPhases   []string `json:"supported_phases"`
	UnsupportedPhases []string `json:"unsupported_phases"`
}

// ILMConversionSummary summarizes how well ILM policies will convert to ISM.
type ILMConversionSummary struct {
	// TotalPolicies counts policies that need converting; built-in policies no user index
	// uses are left out and counted in BuiltInExcluded instead.
	TotalPolicies     int
	BuiltInExcluded   int
	// InUse counts converted policies attached to at least one index.
	InUse             int
	Supported         int
	Partial           int
	Manual            int
	Unsupported       int
	UnsupportedActions []string
}

// AnalyzeILMConversion evaluates ILM policies against the mapping rules
// and returns a summary of conversion feasibility.
func AnalyzeILMConversion(policies []profile.ILMPolicy) *ILMConversionSummary {
	var mapping ILMISMMapping
	json.Unmarshal(ilmISMMappingJSON, &mapping)

	summary := &ILMConversionSummary{}

	unsupportedSeen := make(map[string]bool)

	for _, policy := range policies {
		if policy.BuiltIn && policy.UsedByIndices == 0 {
			summary.BuiltInExcluded++
			continue
		}
		if policy.UsedByIndices > 0 {
			summary.InUse++
		}
		policyStatus := "supported"

		for _, phase := range policy.Phases {
			for _, action := range phase.Actions {
				am, exists := mapping.ActionMappings[action]
				if !exists {
					policyStatus = worst(policyStatus, "unsupported")
					if !unsupportedSeen[action] {
						unsupportedSeen[action] = true
						summary.UnsupportedActions = append(summary.UnsupportedActions, action)
					}
					continue
				}

				switch am.Status {
				case "unsupported":
					policyStatus = worst(policyStatus, "unsupported")
					if !unsupportedSeen[action] {
						unsupportedSeen[action] = true
						summary.UnsupportedActions = append(summary.UnsupportedActions, action)
					}
				case "partial":
					policyStatus = worst(policyStatus, "partial")
				case "manual":
					policyStatus = worst(policyStatus, "manual")
				}
			}
		}

		summary.TotalPolicies++
		switch policyStatus {
		case "supported":
			summary.Supported++
		case "partial":
			summary.Partial++
		case "manual":
			summary.Manual++
		case "unsupported":
			summary.Unsupported++
		}
	}

	return summary
}

// worst returns the more severe status.
func worst(current, candidate string) string {
	order := map[string]int{
		"supported":   0,
		"partial":     1,
		"manual":      2,
		"unsupported": 3,
	}
	if order[candidate] > order[current] {
		return candidate
	}
	return current
}

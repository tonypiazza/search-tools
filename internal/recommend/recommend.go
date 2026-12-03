// Package recommend generates Aiven service sizing and configuration
// recommendations from a cluster profile.
package recommend

import (
	"fmt"
	"math"
	"strings"

	"github.com/aiven/cluster-assess/internal/profile"
)

// Strategy determines how the recommendation engine sizes the target.
type Strategy string

const (
	// StrategyWorkload sizes based on observed throughput and peaks.
	StrategyWorkload Strategy = "workload"
	// StrategyResourceMatch replicates source hardware capacity in Aiven.
	StrategyResourceMatch Strategy = "resources"
)

// Confidence levels for sizing.
const (
	ConfidenceHigh   = "high"   // monitoring ≥ 7 days
	ConfidenceMedium = "medium" // monitoring 1–7 days or point-in-time workload
	ConfidenceLow    = "low"    // resources strategy only
)

// Safety margins per confidence level.
const (
	marginHigh   = 1.0  // no margin — sized to observed peaks
	marginMedium = 1.2  // 20% safety margin
	marginLow    = 1.3  // 30% safety margin
)

// diskHeadroomFactor accounts for segment merges, transient operations, and
// staying below the 85% high watermark. Data footprint × this factor = recommended disk.
const diskHeadroomFactor = 1.25

// minNodeDiskGB is the minimum storage per node on Aiven for OpenSearch.
const minNodeDiskGB = 25.0

// Recommendation is the output of the recommendation engine.
type Recommendation struct {
	Tier              string               `json:"tier"`
	Plan              string               `json:"plan"`
	NodeCount         int                  `json:"node_count"`
	AdditionalDiskGB  float64              `json:"additional_disk_gb_per_node,omitempty"`
	TotalDiskGB       float64              `json:"total_disk_gb_per_node"`
	Cloud             string               `json:"cloud"`
	Region            string               `json:"region"`
	Candidates        []Candidate          `json:"candidates"`
	Constraints       Constraints          `json:"constraints"`
	RoleConsolidation RoleConsolidation    `json:"role_consolidation"`
	CostEstimate      CostEstimate         `json:"cost_estimate"`
	ILMConversion     *ILMConversionSummary `json:"ilm_conversion,omitempty"`
	Incompatibilities []Incompatibility     `json:"incompatibilities,omitempty"`
	Explanation       string               `json:"explanation,omitempty"`
}


// Candidate represents a potential plan match.
type Candidate struct {
	Plan              string  `json:"plan"`
	Tier              string  `json:"tier"`
	NodeCount         int     `json:"node_count"`
	HeapGB            float64 `json:"heap_gb_per_node"`
	DiskGB            float64 `json:"base_disk_gb_per_node"`
	AdditionalDiskGB  float64 `json:"additional_disk_gb_per_node,omitempty"`
	TotalDiskGB       float64 `json:"total_disk_gb_per_node"`
	DiskCapGB         float64 `json:"disk_cap_gb_per_node"`
	CPUCores          int     `json:"cpu_cores_per_node"`
	AdditionalCostUSD float64 `json:"additional_disk_cost_usd_hourly,omitempty"`
	MonthlyCostUSD    float64 `json:"monthly_cost_usd"`
	PlanPriceUSD      float64 `json:"plan_price_usd_hourly"`
	Score             float64 `json:"score"`
	Reason            string  `json:"reason"`
}

// Constraints captures the computed resource requirements.
type Constraints struct {
	Confidence     string  `json:"confidence"`
	ConfidenceNote string  `json:"confidence_note"`
	SafetyMargin   float64 `json:"safety_margin"`
	MinHeapGB      float64 `json:"min_heap_gb"`
	MinDiskGB      float64 `json:"min_disk_gb"`
	MinCPUCores    int     `json:"min_cpu_cores"`
	MinNodeCount   int     `json:"min_node_count"`
	MaxShardsTotal int     `json:"max_shards_total"`
	RequiresHA     bool    `json:"requires_ha"`
	WorkloadPattern string `json:"workload_pattern"`
	BurstFactor     float64 `json:"burst_factor,omitempty"`
}

// RoleConsolidation describes how source roles map to Aiven.
type RoleConsolidation struct {
	SourceNodes       int            `json:"source_nodes"`
	SourceRoles       map[string]int `json:"source_roles"`
	EliminatedNodes   int            `json:"eliminated_nodes"`
	EliminatedRoles   []string       `json:"eliminated_roles"`
	ConsolidatedNodes int            `json:"consolidated_nodes"`
	Summary           string         `json:"summary"`
}

// CostEstimate contains monthly cost projections.
type CostEstimate struct {
	AivenMonthlyCost    float64 `json:"aiven_monthly_cost_usd"`
	PlanCostMonthly     float64 `json:"plan_cost_monthly_usd"`
	AdditionalDiskCost  float64 `json:"additional_disk_cost_monthly_usd"`
}

// Incompatibility flags something that cannot be directly migrated.
type Incompatibility struct {
	Category string `json:"category"`
	Detail   string `json:"detail"`
	Severity string `json:"severity"` // "blocker", "warning", "info"
	Link     string `json:"link,omitempty"`
}

// AivenPlan represents an available Aiven service plan.
type AivenPlan struct {
	Name           string
	Tier           string // free, startup, business, premium
	HeapGB         float64
	DiskGB         float64 // base disk per node (included in plan price)
	DiskCapGB      float64 // maximum disk per node (base + additional)
	DiskStepGB     float64 // disk increment granularity
	DiskGBPriceUSD float64 // hourly price per additional GB
	PriceUSD       float64 // hourly plan price
	CPUCores       int
	RAMGB          float64
	Nodes          int // fixed node count for tier
}

// Generate produces a recommendation from a cluster profile and available plans.
func Generate(p *profile.ClusterProfile, cloud, region string, plans []AivenPlan, strategy Strategy) (*Recommendation, error) {
	if strategy == "" {
		strategy = StrategyWorkload
	}

	// Compute constraints based on strategy
	var constraints Constraints
	switch strategy {
	case StrategyResourceMatch:
		constraints = computeConstraintsResourceMatch(p)
	default:
		constraints = computeConstraints(p)
	}

	// Perform role consolidation analysis
	roleConsolidation := consolidateRoles(p)

	// Flag incompatibilities
	incompatibilities := detectIncompatibilities(p)

	// Add BYOC note for eligible target clouds
	if isBYOCEligible(cloud) {
		incompatibilities = append(incompatibilities, Incompatibility{
			Category: "deployment",
			Detail:   "BYOC (Bring Your Own Cloud) is available for this target cloud. Deploy Aiven-managed OpenSearch in your own cloud account to leverage existing enterprise discounts and meet compliance requirements.",
			Severity: "info",
			Link:     "https://aiven.io/docs/platform/concepts/byoc",
		})
	}

	// Analyze ILM conversion if applicable
	var ilmConversion *ILMConversionSummary
	if len(p.ILMPolicies) > 0 {
		ilmConversion = AnalyzeILMConversion(p.ILMPolicies)
	}

	// Score and rank candidate plans
	candidates := rankPlans(plans, constraints)

	if len(candidates) == 0 {
		return nil, fmt.Errorf("no suitable Aiven plan found for the given constraints")
	}

	best := candidates[0]

	// Compute cost estimate
	costEstimate := CostEstimate{
		PlanCostMonthly:    best.PlanPriceUSD * 730,
		AdditionalDiskCost: best.AdditionalCostUSD * 730,
	}
	costEstimate.AivenMonthlyCost = costEstimate.PlanCostMonthly + costEstimate.AdditionalDiskCost

	// Append a custom plan candidate unless a standard plan is a perfect fit.
	// A perfect fit means no additional disk, no CPU shortfall, and resources
	// within 2× of what's required (not grossly over-provisioned).
	perfectFit := best.Reason == "meets all constraints" &&
		isCPUOK(best.CPUCores*best.NodeCount, constraints.MinCPUCores) &&
		best.TotalDiskGB*float64(best.NodeCount) <= constraints.MinDiskGB*2 &&
		best.HeapGB*float64(best.NodeCount) <= constraints.MinHeapGB*2
	if !perfectFit {
		candidates = append(candidates, computeCustomCandidate(p, constraints))
	}

	return &Recommendation{
		Tier:              best.Tier,
		Plan:              best.Plan,
		NodeCount:         best.NodeCount,
		AdditionalDiskGB:  best.AdditionalDiskGB,
		TotalDiskGB:       best.TotalDiskGB,
		Cloud:             cloud,
		Region:            region,
		Candidates:        candidates,
		Constraints:       constraints,
		RoleConsolidation: roleConsolidation,
		CostEstimate:      costEstimate,
		ILMConversion:     ilmConversion,
		Incompatibilities: incompatibilities,
	}, nil
}

// computeConstraintsResourceMatch sizes to match source cluster hardware.
// Replicates the source data-node capacity in Aiven without applying efficiency gains.
func computeConstraintsResourceMatch(p *profile.ClusterProfile) Constraints {
	totalShards := p.Indices.TotalPrimaryShards + p.Indices.TotalReplicaShards
	minHeapForShards := float64(totalShards) / 20.0

	// Match source data-node heap directly
	var sourceDataHeap float64
	var sourceDiskGB float64
	var sourceCPU int
	for _, topo := range p.Nodes.Topologies {
		if hasDataRole(topo.Roles) {
			sourceDataHeap += topo.HeapGB * float64(topo.Count)
			sourceDiskGB += topo.DiskGB * float64(topo.Count)
			sourceCPU += topo.CPUCores * topo.Count
		}
	}

	// Use the larger of shard floor or source heap
	minHeap := math.Max(minHeapForShards, sourceDataHeap)

	// Disk: use source data-node disk if known, otherwise compute from index sizes
	if sourceDiskGB == 0 {
		avgReplicas := 1.0
		if p.Indices.TotalPrimaryShards > 0 {
			avgReplicas = float64(p.Indices.TotalReplicaShards) / float64(p.Indices.TotalPrimaryShards)
		}
		sourceDiskGB = float64(p.Indices.TotalSizeBytes) * (1 + avgReplicas) * diskHeadroomFactor / (1024 * 1024 * 1024)
	}

	minNodes, requiresHA := computeMinNodes(p)

	return Constraints{
		Confidence:     "n/a",
		ConfidenceNote: "Resource-match strategy: sized to replicate source data-node capacity",
		SafetyMargin:   1.0,
		MinHeapGB:      minHeap,
		MinDiskGB:      sourceDiskGB,
		MinCPUCores:    sourceCPU,
		MinNodeCount:   minNodes,
		MaxShardsTotal: totalShards,
		RequiresHA:     requiresHA,
	}
}

// computeConstraints implements the workload-based sizing strategy.
func computeConstraints(p *profile.ClusterProfile) Constraints {
	confidence, confidenceNote, margin := determineSizingConfidence(p)

	totalShards := p.Indices.TotalPrimaryShards + p.Indices.TotalReplicaShards

	// Heap: shards / 20 is the hard floor (Aiven constraint)
	minHeapForShards := float64(totalShards) / 20.0

	// Disk: total storage needed
	avgReplicas := 1.0
	if p.Indices.TotalPrimaryShards > 0 {
		avgReplicas = float64(p.Indices.TotalReplicaShards) / float64(p.Indices.TotalPrimaryShards)
	}
	// Base disk = primary size × (1 + replicas) × headroom factor
	totalDiskNeeded := float64(p.Indices.TotalSizeBytes) * (1 + avgReplicas) * diskHeadroomFactor / (1024 * 1024 * 1024)

	// CPU: determined by workload throughput, not by source CPU count
	minCPU := computeCPURequirement(p, margin)

	// Node count: based on HA + role consolidation
	minNodes, requiresHA := computeMinNodes(p)

	// Apply safety margin to heap (but not below shard floor)
	minHeap := minHeapForShards * margin

	// If monitoring shows over-provisioned heap, use shard floor only
	if p.ProvisioningAssessment.Overall != "" {
		for _, sig := range p.ProvisioningAssessment.Signals {
			if sig.Resource == "heap" && sig.Status == "over-provisioned" {
				minHeap = minHeapForShards // don't carry over-provisioning
			}
		}
	}

	// Adjust constraints based on workload classification
	wc := p.Workload.Classification
	switch wc.Pattern {
	case "write-heavy":
		minCPU = int(math.Ceil(float64(minCPU) * 1.2))
		totalDiskNeeded *= 1.1
	case "write-dominant":
		minCPU = int(math.Ceil(float64(minCPU) * 1.1))
		totalDiskNeeded *= 1.05
	case "read-heavy":
		minHeap = math.Max(minHeap, minHeapForShards*1.3)
	case "read-dominant":
		minHeap = math.Max(minHeap, minHeapForShards*1.15)
	}

	// Bursty workloads need headroom above steady-state
	burstFactor := wc.BurstFactor
	if burstFactor > 2.0 {
		// Apply burst headroom to CPU (primary bottleneck during spikes)
		burstMultiplier := math.Min(burstFactor/2.0, 2.0) // cap at 2× adjustment
		minCPU = int(math.Ceil(float64(minCPU) * burstMultiplier))
	}

	// Enforce minimum 2 cores per node — practical floor for production OpenSearch
	if minCPU < minNodes*2 {
		minCPU = minNodes * 2
	}

	return Constraints{
		Confidence:      confidence,
		ConfidenceNote:  confidenceNote,
		SafetyMargin:    margin,
		MinHeapGB:       minHeap,
		MinDiskGB:       totalDiskNeeded,
		MinCPUCores:     minCPU,
		MinNodeCount:    minNodes,
		MaxShardsTotal:  totalShards,
		RequiresHA:      requiresHA,
		WorkloadPattern: wc.Pattern,
		BurstFactor:     burstFactor,
	}
}

func determineSizingConfidence(p *profile.ClusterProfile) (string, string, float64) {
	if p.Monitoring.Available && p.Monitoring.RangeDays >= 7 {
		return ConfidenceHigh,
			fmt.Sprintf("Sized to observed peaks over %d days of monitoring data", p.Monitoring.RangeDays),
			marginHigh
	}
	if p.Monitoring.Available && p.Monitoring.RangeDays >= 1 {
		return ConfidenceMedium,
			fmt.Sprintf("Based on %d days of monitoring; 20%% safety margin applied", p.Monitoring.RangeDays),
			marginMedium
	}
	if p.Workload.Indexing.DocsPerSec > 0 || p.Workload.Search.QueriesPerSec > 0 {
		return ConfidenceMedium,
			"Based on point-in-time workload snapshot; 20% safety margin applied",
			marginMedium
	}
	return ConfidenceLow,
		"No workload data available; conservative estimate based on source hardware with 30% margin",
		marginLow
}

func computeCPURequirement(p *profile.ClusterProfile, margin float64) int {
	// Priority 1: Use monitoring peak CPU to estimate actual need
	if p.Monitoring.Available && p.Monitoring.PeakCPUPercent > 0 {
		// If peak CPU was X% of source capacity, we need that fraction of source CPU
		var sourceTotalCPU int
		for _, topo := range p.Nodes.Topologies {
			sourceTotalCPU += topo.CPUCores * topo.Count
		}
		// Effective CPU used at peak
		peakCPUUsed := float64(sourceTotalCPU) * p.Monitoring.PeakCPUPercent / 100.0
		return int(math.Ceil(peakCPUUsed * margin))
	}

	// Priority 2: Estimate from workload rates (rough heuristic)
	// ~1 core per 5000 docs/sec indexing, ~1 core per 500 queries/sec search
	if p.Workload.Indexing.DocsPerSec > 0 || p.Workload.Search.QueriesPerSec > 0 {
		indexingCores := p.Workload.Indexing.DocsPerSec / 5000
		searchCores := p.Workload.Search.QueriesPerSec / 500
		estimated := int(math.Ceil((indexingCores + searchCores) * margin))
		if estimated < 2 {
			estimated = 2
		}
		return estimated
	}

	// Priority 3: Fallback to source data-node CPU with efficiency gain
	var sourceCPU int
	for _, topo := range p.Nodes.Topologies {
		if hasDataRole(topo.Roles) {
			sourceCPU += topo.CPUCores * topo.Count
		}
	}
	// Assume 70% efficiency (consolidation saves overhead)
	return int(math.Ceil(float64(sourceCPU) * 0.7))
}

func computeMinNodes(p *profile.ClusterProfile) (int, bool) {
	if p.Nodes.Total <= 1 {
		return 1, false
	}
	// Any multi-node production cluster should have HA (minimum 3)
	return 3, true
}

func consolidateRoles(p *profile.ClusterProfile) RoleConsolidation {
	rc := RoleConsolidation{
		SourceNodes: p.Nodes.Total,
		SourceRoles: make(map[string]int),
	}

	for role, count := range p.Nodes.ByRole {
		rc.SourceRoles[role] = count
	}

	// Roles that have no Aiven equivalent (only flagged if a node is *dedicated* to them)
	dedicatedOnlyRoles := map[string]bool{
		"ml":         true,
		"transform":  true,
		"data_frozen": true,
	}

	// Overhead roles absorbed by Aiven's converged model
	overheadRoles := map[string]bool{
		"master":            true,
		"cluster_manager":   true,
		"voting_only":       true,
		"coordinating_only": true,
	}

	// Roles that are secondary and don't affect node classification
	secondaryRoles := map[string]bool{
		"remote_cluster_client": true,
		"ingest":                true,
	}

	var eliminatedCount int
	var overheadCount int

	for _, topo := range p.Nodes.Topologies {
		hasData := hasDataRole(topo.Roles)

		// Check if this topology is purely dedicated to eliminated roles
		isDedicatedEliminated := false
		for _, role := range topo.Roles {
			if dedicatedOnlyRoles[role] {
				isDedicatedEliminated = true
				break
			}
		}

		// A node is only "eliminated" if it has no data role AND is dedicated to an eliminated role
		if isDedicatedEliminated && !hasData {
			eliminatedCount += topo.Count
			for _, role := range topo.Roles {
				if dedicatedOnlyRoles[role] {
					rc.EliminatedRoles = append(rc.EliminatedRoles, role)
				}
			}
			continue
		}

		// Check if this topology is purely overhead (master-only, coordinating-only)
		isOnlyOverhead := !hasData
		if isOnlyOverhead {
			for _, role := range topo.Roles {
				if !overheadRoles[role] && !secondaryRoles[role] {
					isOnlyOverhead = false
					break
				}
			}
		}

		if isOnlyOverhead && !hasData {
			overheadCount += topo.Count
		}
	}

	rc.EliminatedNodes = eliminatedCount + overheadCount
	rc.ConsolidatedNodes = p.Nodes.Total - rc.EliminatedNodes

	if rc.EliminatedNodes > 0 {
		rc.Summary = fmt.Sprintf(
			"Source system has %d nodes across %d roles. %d overhead/incompatible nodes eliminated. Aiven consolidates remaining workload into %d homogeneous nodes.",
			p.Nodes.Total, len(p.Nodes.ByRole), rc.EliminatedNodes, rc.ConsolidatedNodes)
	} else {
		rc.Summary = fmt.Sprintf(
			"Source system has %d nodes. All serve data roles — direct mapping to Aiven's converged model.",
			p.Nodes.Total)
	}

	return rc
}

func rankPlans(plans []AivenPlan, constraints Constraints) []Candidate {
	var candidates []Candidate

	for _, plan := range plans {
		// Skip plans that don't meet HA requirements
		if constraints.RequiresHA && plan.Nodes < 3 {
			continue
		}

		nodeCount := plan.Nodes
		if nodeCount < constraints.MinNodeCount {
			nodeCount = constraints.MinNodeCount
		}

		totalHeap := plan.HeapGB * float64(nodeCount)
		totalBaseDisk := plan.DiskGB * float64(nodeCount)
		totalCPU := plan.CPUCores * nodeCount

		// Determine disk cap — if no cap specified, assume base is the max
		diskCapPerNode := plan.DiskCapGB
		if diskCapPerNode == 0 {
			diskCapPerNode = plan.DiskGB
		}
		totalDiskCap := diskCapPerNode * float64(nodeCount)

		// Check hard constraints: heap must fit, disk cap must fit
		heapOK := totalHeap >= constraints.MinHeapGB
		diskCapOK := totalDiskCap >= constraints.MinDiskGB

		if !heapOK && !diskCapOK {
			continue
		}
		if !diskCapOK {
			continue
		}

		// Compute additional disk needed (if any)
		additionalDiskPerNode := 0.0
		if totalBaseDisk < constraints.MinDiskGB {
			additionalTotal := constraints.MinDiskGB - totalBaseDisk
			additionalPerNode := additionalTotal / float64(nodeCount)

			if plan.DiskStepGB > 0 {
				additionalPerNode = math.Ceil(additionalPerNode/plan.DiskStepGB) * plan.DiskStepGB
			}

			maxAdditional := diskCapPerNode - plan.DiskGB
			if additionalPerNode > maxAdditional {
				additionalPerNode = maxAdditional
			}

			additionalDiskPerNode = additionalPerNode
		}

		totalDiskPerNode := plan.DiskGB + additionalDiskPerNode
		totalDisk := totalDiskPerNode * float64(nodeCount)

		diskOK := totalDisk >= constraints.MinDiskGB

		// Compute costs
		additionalCostHourly := additionalDiskPerNode * float64(nodeCount) * plan.DiskGBPriceUSD
		planCostHourly := plan.PriceUSD
		totalMonthlyCost := (planCostHourly + additionalCostHourly) * 730

		// Score: lower is better — optimize for cost while meeting constraints
		score := 0.0
		reason := ""

		if !heapOK {
			score += 1000 // hard penalty — disqualifying but kept for visibility
			reason = "insufficient heap"
		}

		if !diskOK {
			score += 1000
			if reason != "" {
				reason += "; "
			}
			reason += "insufficient disk"
		}

		// Primary scoring factor: monthly cost (lower cost = better score)
		score += totalMonthlyCost / 100.0

		// Secondary: penalize over-provisioning (waste)
		if heapOK && constraints.MinHeapGB > 0 {
			heapRatio := totalHeap / constraints.MinHeapGB
			if heapRatio > 2.0 {
				score += (heapRatio - 2.0) * 20 // penalize extreme oversizing
			}
		}

		if !isCPUOK(totalCPU, constraints.MinCPUCores) {
			score += 10 // soft penalty
		}

		// Workload-pattern scoring: prefer plans whose resource profile matches the pattern
		switch constraints.WorkloadPattern {
		case "write-heavy":
			if plan.CPUCores >= 8 {
				score -= 5
			}
		case "write-dominant":
			if plan.CPUCores >= 4 {
				score -= 3
			}
		case "read-heavy":
			if plan.HeapGB >= 16 {
				score -= 5
			}
		case "read-dominant":
			if plan.HeapGB >= 8 {
				score -= 3
			}
		}

		if reason == "" {
			if additionalDiskPerNode > 0 {
				reason = fmt.Sprintf("meets constraints with %.0f GB additional disk/node", additionalDiskPerNode)
			} else {
				reason = bindingConstraint(plan, nodeCount, constraints)
			}
		}

		candidates = append(candidates, Candidate{
			Plan:              plan.Name,
			Tier:              plan.Tier,
			NodeCount:         nodeCount,
			HeapGB:            plan.HeapGB,
			DiskGB:            plan.DiskGB,
			AdditionalDiskGB:  additionalDiskPerNode,
			TotalDiskGB:       totalDiskPerNode,
			DiskCapGB:         diskCapPerNode,
			CPUCores:          plan.CPUCores,
			AdditionalCostUSD: additionalCostHourly,
			PlanPriceUSD:      planCostHourly,
			MonthlyCostUSD:    totalMonthlyCost,
			Score:             score,
			Reason:            reason,
		})
	}

	// Sort by score (lower is better)
	sortCandidates(candidates)

	// Return top 3
	if len(candidates) > 3 {
		candidates = candidates[:3]
	}

	return candidates
}

// computeCustomCandidate derives ideal per-node specs from constraints and returns
// a Candidate with plan name "custom". Custom plans require contacting Aiven sales.
func computeCustomCandidate(p *profile.ClusterProfile, c Constraints) Candidate {
	nodeCount := c.MinNodeCount
	if nodeCount < 3 && c.RequiresHA {
		nodeCount = 3
	}
	if nodeCount < 1 {
		nodeCount = 1
	}

	heapPerNode := math.Ceil(c.MinHeapGB / float64(nodeCount))
	diskPerNode := math.Ceil(c.MinDiskGB / float64(nodeCount))
	cpuPerNode := int(math.Ceil(float64(c.MinCPUCores) / float64(nodeCount)))

	// If source disk is not over-provisioned, use source disk as the floor.
	// The admin sized it for a reason (growth, compliance, etc.).
	diskOverProvisioned := true
	for _, sig := range p.ProvisioningAssessment.Signals {
		if sig.Resource == "disk" {
			diskOverProvisioned = sig.Status == profile.StatusOverProvisioned
			break
		}
	}
	if !diskOverProvisioned {
		// Use source data-node disk per node as floor
		var sourceDiskPerNode float64
		var dataNodeCount int
		for _, topo := range p.Nodes.Topologies {
			if hasDataRole(topo.Roles) {
				sourceDiskPerNode = topo.DiskGB
				dataNodeCount += topo.Count
			}
		}
		if sourceDiskPerNode > diskPerNode {
			diskPerNode = sourceDiskPerNode
		}
		_ = dataNodeCount
	}

	// Enforce platform minimums
	if cpuPerNode < 2 {
		cpuPerNode = 2
	}
	if heapPerNode < 2 {
		heapPerNode = 2
	}
	if diskPerNode < minNodeDiskGB {
		diskPerNode = minNodeDiskGB
	}

	return Candidate{
		Plan:        "custom",
		Tier:        "custom",
		NodeCount:   nodeCount,
		HeapGB:      heapPerNode,
		DiskGB:      diskPerNode,
		TotalDiskGB: diskPerNode,
		CPUCores:    cpuPerNode,
		Reason:      "Contact Aiven sales for pricing",
	}
}

// bindingConstraint identifies which resource requirement drove plan selection.
func bindingConstraint(plan AivenPlan, nodeCount int, c Constraints) string {
	if c.MinHeapGB <= 0 && c.MinDiskGB <= 0 && c.MinCPUCores <= 0 {
		return "meets all constraints"
	}

	// Compute utilization ratios — highest ratio = binding constraint
	heapUtil := 0.0
	if plan.HeapGB*float64(nodeCount) > 0 {
		heapUtil = c.MinHeapGB / (plan.HeapGB * float64(nodeCount))
	}
	diskUtil := 0.0
	if plan.DiskGB*float64(nodeCount) > 0 {
		diskUtil = c.MinDiskGB / (plan.DiskGB * float64(nodeCount))
	}
	cpuUtil := 0.0
	if plan.CPUCores*nodeCount > 0 {
		cpuUtil = float64(c.MinCPUCores) / float64(plan.CPUCores*nodeCount)
	}

	switch {
	case heapUtil >= diskUtil && heapUtil >= cpuUtil:
		return "Smallest plan meeting heap requirement"
	case diskUtil >= heapUtil && diskUtil >= cpuUtil:
		return "Smallest plan meeting disk requirement"
	default:
		return "Smallest plan meeting CPU requirement"
	}
}

func isCPUOK(totalCPU, minCPU int) bool {
	return totalCPU >= minCPU
}

func sortCandidates(c []Candidate) {
	for i := 1; i < len(c); i++ {
		for j := i; j > 0 && c[j].Score < c[j-1].Score; j-- {
			c[j], c[j-1] = c[j-1], c[j]
		}
	}
}

func detectIncompatibilities(p *profile.ClusterProfile) []Incompatibility {
	var result []Incompatibility

	// Node role changes — only flag if source has separated roles that WILL converge
	// (exclude roles that get their own "no equivalent" note: ml, transform, data_frozen)
	noEquivalentRoles := map[string]bool{"ml": true, "transform": true, "data_frozen": true}
	if hasNonConvergedRoles(p) {
		var roleDetails []string
		for _, topo := range p.Nodes.Topologies {
			if !isConvergedTopology(topo.Roles) {
				// Skip if all roles in this topology are "no equivalent" roles
				allNoEquiv := true
				for _, r := range topo.Roles {
					if !noEquivalentRoles[r] {
						allNoEquiv = false
						break
					}
				}
				if !allNoEquiv {
					roleDetails = append(roleDetails, fmt.Sprintf("%d node(s) with roles [%s]",
						topo.Count, strings.Join(topo.Roles, ", ")))
				}
			}
		}
		if len(roleDetails) > 0 {
			result = append(result, Incompatibility{
				Category: "node_roles",
				Detail:   fmt.Sprintf("Source system has dedicated node roles: %s. Aiven defaults to converged (all nodes perform all roles). Dedicated roles available on OS 2.19+ plans (limited availability).", strings.Join(roleDetails, "; ")),
				Severity: "info",
			})
		}
	}

	// Check for dedicated ML nodes and ML workloads
	mlDedicatedCount := 0
	for _, topo := range p.Nodes.Topologies {
		if !hasDataRole(topo.Roles) && containsRole(topo.Roles, "ml") {
			mlDedicatedCount += topo.Count
		}
	}

	mlSummary := p.MLWorkloads.Summary
	hasMLWorkloads := mlSummary.AnomalyDetectorCount > 0 || mlSummary.TrainedModelCount > 0 ||
		mlSummary.DataFrameJobCount > 0 || mlSummary.ConnectorCount > 0

	if hasMLWorkloads {
		if mlSummary.AnomalyDetectorCount > 0 {
			result = append(result, Incompatibility{
				Category: "ml",
				Detail:   fmt.Sprintf("%d anomaly detection job(s) can be migrated to OpenSearch anomaly detection plugin.", mlSummary.AnomalyDetectorCount),
				Severity: "info",
			})
		}
		if mlSummary.TrainedModelCount > 0 {
			result = append(result, Incompatibility{
				Category: "ml",
				Detail:   fmt.Sprintf("%d trained model(s) require re-upload to OpenSearch ML Commons.", mlSummary.TrainedModelCount),
				Severity: "warning",
			})
		}
		if mlSummary.DataFrameJobCount > 0 {
			result = append(result, Incompatibility{
				Category: "ml",
				Detail:   fmt.Sprintf("%d data frame analytics job(s) have no direct OpenSearch equivalent.", mlSummary.DataFrameJobCount),
				Severity: "warning",
			})
		}
		if mlSummary.ConnectorCount > 0 {
			result = append(result, Incompatibility{
				Category: "ml",
				Detail:   fmt.Sprintf("%d ML connector(s) detected. Verify compatibility with OpenSearch ML Commons connector framework.", mlSummary.ConnectorCount),
				Severity: "info",
			})
		}
	} else if mlDedicatedCount > 0 {
		result = append(result, Incompatibility{
			Category: "nodes",
			Detail:   fmt.Sprintf("%d dedicated ML node(s) have no OpenSearch equivalent.", mlDedicatedCount),
			Severity: "warning",
		})
	}

	// Check for frozen tier
	if count, ok := p.Nodes.ByRole["data_frozen"]; ok && count > 0 {
		result = append(result, Incompatibility{
			Category: "nodes",
			Detail:   "Frozen tier (searchable snapshots) is not supported in OpenSearch. Actual storage may exceed reported size.",
			Severity: "warning",
		})
	}

	// Check for transform nodes
	// Check for dedicated transform nodes
	transformDedicatedCount := 0
	for _, topo := range p.Nodes.Topologies {
		if !hasDataRole(topo.Roles) && containsRole(topo.Roles, "transform") {
			transformDedicatedCount += topo.Count
		}
	}
	if transformDedicatedCount > 0 {
		result = append(result, Incompatibility{
			Category: "nodes",
			Detail:   fmt.Sprintf("%d dedicated transform node(s) have no OpenSearch equivalent.", transformDedicatedCount),
			Severity: "info",
		})
	}

	// ILM → ISM conversion analysis (ES source only)
	if len(p.ILMPolicies) > 0 {
		summary := AnalyzeILMConversion(p.ILMPolicies)
		if summary.TotalPolicies == 0 {
			result = append(result, Incompatibility{
				Category: "lifecycle",
				Detail:   fmt.Sprintf("All %d ILM policies are Elastic built-ins not used by any user index; no conversion to ISM needed", summary.BuiltInExcluded),
				Severity: "info",
			})
		} else {
			parts := []string{}
			if summary.Supported > 0 {
				parts = append(parts, fmt.Sprintf("%d convert cleanly", summary.Supported))
			}
			if summary.Partial > 0 {
				parts = append(parts, fmt.Sprintf("%d require review", summary.Partial))
			}
			if summary.Manual > 0 {
				parts = append(parts, fmt.Sprintf("%d need manual steps", summary.Manual))
			}
			if summary.Unsupported > 0 {
				parts = append(parts, fmt.Sprintf("%d contain unsupported actions", summary.Unsupported))
			}
			detail := fmt.Sprintf("%d ILM policies require conversion to ISM (%s)", summary.TotalPolicies, strings.Join(parts, ", "))
			if summary.BuiltInExcluded > 0 {
				detail += fmt.Sprintf("; %d Elastic built-in policies not used by any user index need no conversion", summary.BuiltInExcluded)
			}
			result = append(result, Incompatibility{
				Category: "lifecycle",
				Detail:   detail,
				Severity: "warning",
			})
		}
	}

	// ISM → ISM migration (OS source — simpler, just verify compatibility)
	if len(p.ISMPolicies) > 0 {
		result = append(result, Incompatibility{
			Category: "lifecycle",
			Detail:   fmt.Sprintf("%d ISM policies to migrate. Direct transfer - verify Aiven plugin compatibility.", len(p.ISMPolicies)),
			Severity: "info",
		})
	}

	// Check for unsupported plugins
	unsupported := map[string]bool{
		"x-pack-security":      true,
		"x-pack-ml":            true,
		"x-pack-watcher":       true,
		"x-pack-graph":         true,
		"x-pack-rollup":        true,
		"searchable-snapshots": true,
	}
	for _, plugin := range p.Plugins {
		if unsupported[plugin] {
			result = append(result, Incompatibility{
				Category: "plugins",
				Detail:   fmt.Sprintf("Plugin '%s' is not available in OpenSearch.", plugin),
				Severity: "info",
			})
		}
	}

	// Transport client detection
	if p.Authentication.TransportClientsDetected {
		result = append(result, Incompatibility{
			Category: "connectivity",
			Detail:   "External transport protocol clients detected. OpenSearch clients must use REST API (port 9200) exclusively.",
			Severity: "warning",
		})
	}

	// Authentication incompatibilities
	if p.Authentication.SecurityEnabled {
		unsupportedAuth := map[string]string{
			"ldap":     "LDAP not supported in Aiven. Use SAML or OIDC integration instead.",
			"kerberos": "Kerberos not supported in Aiven. Use SAML or OIDC integration instead.",
			"active_directory": "Active Directory not supported in Aiven. Use SAML or OIDC integration instead.",
		}
		for _, method := range p.Authentication.AuthMethods {
			if detail, ok := unsupportedAuth[method]; ok {
				result = append(result, Incompatibility{
					Category: "authentication",
					Detail:   detail,
					Severity: "warning",
				})
			}
		}
	}

	// Vector search considerations
	if p.VectorSearch.Enabled {
		// Flag warmup requirement for NMSLIB/Faiss engines
		for _, vi := range p.VectorSearch.Indices {
			for _, f := range vi.Fields {
				if f.Engine == "nmslib" || f.Engine == "faiss" {
					result = append(result, Incompatibility{
						Category: "vector_search",
						Detail:   fmt.Sprintf("Index '%s' uses %s engine. Warmup API required after migration to avoid cold-start latency.", vi.Name, f.Engine),
						Severity: "info",
					})
					break
				}
			}
		}

		// Flag NMSLIB deprecation
		for _, vi := range p.VectorSearch.Indices {
			for _, f := range vi.Fields {
				if f.Engine == "nmslib" {
					result = append(result, Incompatibility{
						Category: "vector_search",
						Detail:   fmt.Sprintf("Index '%s' uses NMSLIB engine which is deprecated in OpenSearch 2.17+. Migrate to Faiss or Lucene engine.", vi.Name),
						Severity: "warning",
					})
					break
				}
			}
		}

		// Flag trained model fields that need re-training after migration
		for _, vi := range p.VectorSearch.Indices {
			for _, f := range vi.Fields {
				if f.Trained {
					result = append(result, Incompatibility{
						Category: "vector_search",
						Detail:   fmt.Sprintf("Index '%s' uses a trained model (IVF/PQ). Model state must be re-trained after migration.", vi.Name),
						Severity: "warning",
					})
					break
				}
			}
		}

		// Engine migration notes for Elasticsearch sources
		isElasticsearch := p.Source.Distribution == "elasticsearch" || strings.Contains(p.Source.Type, "elasticsearch")
		if isElasticsearch && len(p.VectorSearch.Indices) > 0 {
			result = append(result, Incompatibility{
				Category: "vector_search",
				Detail:   "Vector search indices use Lucene engine. Compatible with OpenSearch as-is. Consider Faiss engine for improved performance on large datasets.",
				Severity: "info",
			})
		}

		// Flag if circuit breaker was triggered (under-provisioned for vector search)
		if p.VectorSearch.Stats.CircuitBreakerTriggered {
			result = append(result, Incompatibility{
				Category: "vector_search",
				Detail:   "k-NN circuit breaker triggered on source. Cluster is under-provisioned for vector workload. Target plan should have more memory headroom.",
				Severity: "warning",
			})
		}

		// Flag cache capacity reached
		if p.VectorSearch.Stats.CacheCapacityReached {
			result = append(result, Incompatibility{
				Category: "vector_search",
				Detail:   "k-NN graph cache capacity reached on source. Graphs are being evicted. Consider a larger plan for the target.",
				Severity: "warning",
			})
		}
	}

	// TODO: Factor vector search graph memory into plan sizing (items 2 & 3)
	// - Estimate native memory needs: dimensions x doc_count x engine_overhead
	// - Add graph memory requirement on top of JVM heap in constraints
	// - High-dimensional vectors (768, 1536) need significantly more memory

	// Migration tooling limitations
	const maxShardSizeGB = 80.0
	const maxDailyTrafficTB = 4.0

	// Check for shards exceeding snapshot migration limit
	for _, idx := range p.Indices.Items {
		if idx.PrimaryShards > 0 && idx.SizeBytes > 0 {
			shardSizeGB := float64(idx.SizeBytes) / float64(idx.PrimaryShards) / (1024 * 1024 * 1024)
			if shardSizeGB > maxShardSizeGB {
				result = append(result, Incompatibility{
					Category: "migration",
					Detail:   fmt.Sprintf("Index '%s' has shards of %.0f GiB (limit: %.0f GiB for snapshot-based migration). Reduce shard size before migrating.", idx.Name, shardSizeGB, maxShardSizeGB),
					Severity: "warning",
				})
			}
		}
	}

	// Check for indices with _source disabled (required for RFS migration)
	for _, idx := range p.Indices.Items {
		if idx.SourceDisabled {
			result = append(result, Incompatibility{
				Category: "migration",
				Detail:   fmt.Sprintf("Index '%s' has _source disabled. _source must be enabled for snapshot-based migration (RFS).", idx.Name),
				Severity: "blocker",
			})
		}
	}

	// Check if daily traffic exceeds capture/replay limit
	if p.Workload.Indexing.BytesPerSec > 0 {
		dailyTrafficTB := p.Workload.Indexing.BytesPerSec * 86400 / (1024 * 1024 * 1024 * 1024)
		if dailyTrafficTB > maxDailyTrafficTB {
			result = append(result, Incompatibility{
				Category: "migration",
				Detail:   fmt.Sprintf("Estimated daily indexing traffic is %.1f TB (limit: %.0f TB for capture and replay). Consider throttling writes during migration.", dailyTrafficTB, maxDailyTrafficTB),
				Severity: "warning",
			})
		}
	}

	// Check for deprecations that are blockers
	for _, dep := range p.Deprecations.Items {
		if dep.Level == "critical" && !dep.ResolveDuringRollingUpgrade {
			result = append(result, Incompatibility{
				Category: "deprecation",
				Detail:   dep.Message,
				Severity: "blocker",
			})
		}
	}

	return result
}

// isBYOCEligible returns true if the target cloud supports BYOC deployment.
// Currently AWS and GCP are supported; Azure is not.
func isBYOCEligible(cloud string) bool {
	return strings.HasPrefix(cloud, "aws-") || strings.HasPrefix(cloud, "google-")
}

func hasDataRole(roles []string) bool {
	for _, r := range roles {
		if r == "data" || r == "data_hot" || r == "data_warm" || r == "data_cold" || r == "data_content" {
			return true
		}
	}
	return false
}

func containsRole(roles []string, role string) bool {
	for _, r := range roles {
		if r == role {
			return true
		}
	}
	return false
}

// hasNonConvergedRoles returns true if the cluster has any topology that isn't
// the standard converged model (data + master/cluster_manager + ingest).
func hasNonConvergedRoles(p *profile.ClusterProfile) bool {
	for _, topo := range p.Nodes.Topologies {
		if !isConvergedTopology(topo.Roles) {
			return true
		}
	}
	return false
}

// isConvergedTopology checks if a role set represents the converged model
// where a node has data + master/cluster_manager + ingest (plus optional secondary roles).
func isConvergedTopology(roles []string) bool {
	hasData := false
	hasMaster := false
	hasIngest := false

	for _, r := range roles {
		switch r {
		case "data", "data_hot", "data_warm", "data_cold", "data_content":
			hasData = true
		case "master", "cluster_manager":
			hasMaster = true
		case "ingest":
			hasIngest = true
		}
	}

	return hasData && hasMaster && hasIngest
}

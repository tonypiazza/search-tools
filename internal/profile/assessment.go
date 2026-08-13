package profile

import (
	"fmt"
	"math"
)

// Assessment thresholds (from docs/profile-schema.md)
const (
	heapLowThreshold  = 40.0 // below = over-provisioned
	heapHighThreshold = 75.0 // above = under-provisioned

	cpuLowThreshold  = 30.0
	cpuHighThreshold = 85.0

	diskLowThreshold  = 30.0
	diskHighThreshold = 80.0

	gcOldThreshold     = 0.5  // old collections per sec
	gcOldTimeMsThresh  = 50.0 // old GC ms per sec

	shardsPerGBLow  = 5.0
	shardsPerGBHigh = 20.0
)

// Status constants for provisioning assessment.
const (
	StatusOverProvisioned  = "over-provisioned"
	StatusRightSized       = "right-sized"
	StatusUnderProvisioned = "under-provisioned"
)

// AssessProvisioning evaluates the cluster's resource utilization and produces
// a provisioning assessment based on workload, monitoring, and node data.
func AssessProvisioning(nodes *Nodes, indices *Indices, workload *Workload, monitoring *Monitoring) ProvisioningAssessment {
	assessment := ProvisioningAssessment{}

	// Determine confidence based on monitoring data availability
	if monitoring != nil && monitoring.Available && monitoring.RangeDays >= 1 {
		assessment.Confidence = "high"
		assessment.ConfidenceReason = fmt.Sprintf("%d days of monitoring data available", monitoring.RangeDays)
	} else {
		assessment.Confidence = "low"
		assessment.ConfidenceReason = "point-in-time snapshot only; no historical monitoring data"
	}

	// Heap assessment
	assessment.Signals = append(assessment.Signals, assessHeap(workload, monitoring))

	// CPU assessment
	assessment.Signals = append(assessment.Signals, assessCPU(monitoring))

	// Disk assessment
	assessment.Signals = append(assessment.Signals, assessDisk(nodes, indices, monitoring))

	// Search throughput
	assessment.Signals = append(assessment.Signals, assessSearchThroughput(workload))

	// Indexing throughput
	assessment.Signals = append(assessment.Signals, assessIndexingThroughput(workload))

	// GC pressure
	assessment.Signals = append(assessment.Signals, assessGC(workload))

	// Shard density
	assessment.Signals = append(assessment.Signals, assessShardDensity(nodes, indices))

	// Determine overall
	assessment.Overall = determineOverall(assessment.Signals)

	return assessment
}

func assessHeap(workload *Workload, monitoring *Monitoring) AssessmentSignal {
	signal := AssessmentSignal{
		Resource: "heap",
		Evidence: make(map[string]interface{}),
	}

	avgPercent := 0.0
	peakPercent := 0.0

	if monitoring != nil && monitoring.Available {
		// Use monitoring peaks if available (but monitoring doesn't have heap — use workload)
		avgPercent = workload.MemoryPressure.AvgHeapUsedPercent
		peakPercent = workload.MemoryPressure.MaxHeapUsedPercent
	} else {
		avgPercent = workload.MemoryPressure.AvgHeapUsedPercent
		peakPercent = workload.MemoryPressure.MaxHeapUsedPercent
	}

	signal.Evidence["avg_percent"] = math.Round(avgPercent)
	signal.Evidence["peak_percent"] = math.Round(peakPercent)
	signal.Evidence["threshold_low"] = heapLowThreshold
	signal.Evidence["threshold_high"] = heapHighThreshold

	switch {
	case avgPercent < heapLowThreshold:
		signal.Status = StatusOverProvisioned
	case peakPercent > heapHighThreshold:
		signal.Status = StatusUnderProvisioned
	default:
		signal.Status = StatusRightSized
	}

	return signal
}

func assessCPU(monitoring *Monitoring) AssessmentSignal {
	signal := AssessmentSignal{
		Resource: "cpu",
		Evidence: make(map[string]interface{}),
	}

	if monitoring == nil || !monitoring.Available {
		signal.Status = StatusRightSized
		return signal
	}

	avg := monitoring.AvgCPUPercent
	peak := monitoring.PeakCPUPercent

	signal.Evidence["avg_percent"] = math.Round(avg)
	signal.Evidence["peak_percent"] = math.Round(peak)
	signal.Evidence["threshold_low"] = cpuLowThreshold
	signal.Evidence["threshold_high"] = cpuHighThreshold

	switch {
	case peak < cpuLowThreshold:
		signal.Status = StatusOverProvisioned
	case peak > cpuHighThreshold:
		signal.Status = StatusUnderProvisioned
	default:
		signal.Status = StatusRightSized
	}

	return signal
}

func assessDisk(nodes *Nodes, indices *Indices, monitoring *Monitoring) AssessmentSignal {
	signal := AssessmentSignal{
		Resource: "disk",
		Evidence: make(map[string]interface{}),
	}

	// Use monitoring data if available
	if monitoring != nil && monitoring.Available && monitoring.PeakDiskUsedPercent > 0 {
		avg := monitoring.AvgDiskUsedPercent
		peak := monitoring.PeakDiskUsedPercent

		signal.Evidence["avg_percent"] = math.Round(avg)
		signal.Evidence["peak_percent"] = math.Round(peak)
		signal.Evidence["threshold_low"] = diskLowThreshold
		signal.Evidence["threshold_high"] = diskHighThreshold

		switch {
		case peak < diskLowThreshold:
			signal.Status = StatusOverProvisioned
		case peak > diskHighThreshold:
			signal.Status = StatusUnderProvisioned
		default:
			signal.Status = StatusRightSized
		}
		return signal
	}

	// Fall back to computing utilization from topology disk vs index sizes
	var totalDiskGB float64
	for _, topo := range nodes.Topologies {
		isData := false
		for _, role := range topo.Roles {
			if role == "data" || role == "data_hot" || role == "data_warm" || role == "data_cold" || role == "data_content" {
				isData = true
				break
			}
		}
		if isData {
			totalDiskGB += topo.DiskGB * float64(topo.Count)
		}
	}

	if totalDiskGB == 0 {
		signal.Status = StatusRightSized
		return signal
	}

	// Data footprint: primary + replica size
	replicaRatio := 1.0
	if indices.TotalPrimaryShards > 0 {
		replicaRatio = float64(indices.TotalReplicaShards) / float64(indices.TotalPrimaryShards)
	}
	dataFootprintGB := float64(indices.TotalSizeBytes) * (1 + replicaRatio) / (1024 * 1024 * 1024)
	usedPercent := dataFootprintGB / totalDiskGB * 100

	signal.Evidence["provisioned_gb"] = math.Round(totalDiskGB)
	signal.Evidence["data_footprint_gb"] = math.Round(dataFootprintGB)
	signal.Evidence["used_percent"] = math.Round(usedPercent)
	signal.Evidence["threshold_low"] = diskLowThreshold
	signal.Evidence["threshold_high"] = diskHighThreshold

	switch {
	case usedPercent < diskLowThreshold:
		signal.Status = StatusOverProvisioned
	case usedPercent > diskHighThreshold:
		signal.Status = StatusUnderProvisioned
	default:
		signal.Status = StatusRightSized
	}

	return signal
}

func assessSearchThroughput(workload *Workload) AssessmentSignal {
	signal := AssessmentSignal{
		Resource: "search_throughput",
		Evidence: make(map[string]interface{}),
	}

	rejections := int64(0)
	if workload.ThreadPoolRejections != nil {
		rejections = workload.ThreadPoolRejections["search"]
	}

	signal.Evidence["rejections"] = rejections
	signal.Evidence["queries_per_sec"] = math.Round(workload.Search.QueriesPerSec)

	if rejections > 0 {
		signal.Status = StatusUnderProvisioned
	} else {
		signal.Status = StatusRightSized
	}

	return signal
}

func assessIndexingThroughput(workload *Workload) AssessmentSignal {
	signal := AssessmentSignal{
		Resource: "indexing_throughput",
		Evidence: make(map[string]interface{}),
	}

	rejections := int64(0)
	if workload.ThreadPoolRejections != nil {
		rejections = workload.ThreadPoolRejections["write"]
	}

	signal.Evidence["rejections"] = rejections
	signal.Evidence["docs_per_sec"] = math.Round(workload.Indexing.DocsPerSec)

	if rejections > 0 {
		signal.Status = StatusUnderProvisioned
	} else {
		signal.Status = StatusRightSized
	}

	return signal
}

func assessGC(workload *Workload) AssessmentSignal {
	signal := AssessmentSignal{
		Resource: "gc_pressure",
		Evidence: make(map[string]interface{}),
	}

	oldGCPerSec := workload.GC.OldCollectionsPerSec
	oldGCTimeMs := workload.GC.OldTimeMsPerSec

	signal.Evidence["old_gc_per_sec"] = math.Round(oldGCPerSec)
	signal.Evidence["old_gc_time_ms_per_sec"] = math.Round(oldGCTimeMs)
	signal.Evidence["threshold_old_gc"] = gcOldThreshold

	if oldGCPerSec > gcOldThreshold || oldGCTimeMs > gcOldTimeMsThresh {
		signal.Status = StatusUnderProvisioned
	} else {
		signal.Status = StatusRightSized
	}

	return signal
}

func assessShardDensity(nodes *Nodes, indices *Indices) AssessmentSignal {
	signal := AssessmentSignal{
		Resource: "shard_density",
		Evidence: make(map[string]interface{}),
	}

	totalShards := indices.TotalPrimaryShards + indices.TotalReplicaShards

	// Estimate total heap across data nodes
	var totalHeapGB float64
	for _, topo := range nodes.Topologies {
		isData := false
		for _, role := range topo.Roles {
			if role == "data" || role == "data_hot" || role == "data_warm" || role == "data_cold" || role == "data_content" {
				isData = true
				break
			}
		}
		if isData {
			totalHeapGB += topo.HeapGB * float64(topo.Count)
		}
	}

	if totalHeapGB == 0 {
		signal.Status = StatusRightSized
		return signal
	}

	shardsPerGB := float64(totalShards) / totalHeapGB

	signal.Evidence["total_shards"] = totalShards
	signal.Evidence["total_heap_gb"] = math.Round(totalHeapGB)
	signal.Evidence["shards_per_gb"] = math.Round(shardsPerGB)
	signal.Evidence["threshold_low"] = shardsPerGBLow
	signal.Evidence["threshold_high"] = shardsPerGBHigh

	switch {
	case shardsPerGB < shardsPerGBLow:
		signal.Status = StatusOverProvisioned
	case shardsPerGB > shardsPerGBHigh:
		signal.Status = StatusUnderProvisioned
	default:
		signal.Status = StatusRightSized
	}

	return signal
}

func determineOverall(signals []AssessmentSignal) string {
	hasOver := false
	hasUnder := false

	for _, s := range signals {
		switch s.Status {
		case StatusOverProvisioned:
			hasOver = true
		case StatusUnderProvisioned:
			hasUnder = true
		}
	}

	switch {
	case hasOver && hasUnder:
		return "mixed"
	case hasUnder:
		return StatusUnderProvisioned
	case hasOver:
		return StatusOverProvisioned
	default:
		return StatusRightSized
	}
}

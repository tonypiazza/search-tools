package profile

import "testing"

func TestAssessProvisioning_HighConfidence(t *testing.T) {
	nodes := &Nodes{
		Topologies: []NodeTopology{
			{Roles: []string{"data"}, Count: 3, HeapGB: 16},
		},
	}
	indices := &Indices{
		TotalPrimaryShards: 200,
		TotalReplicaShards: 200,
	}
	workload := &Workload{
		MemoryPressure: WorkloadMemory{AvgHeapUsedPercent: 55, MaxHeapUsedPercent: 70},
		Search:         WorkloadSearch{QueriesPerSec: 500},
		Indexing:       WorkloadIndexing{DocsPerSec: 1000},
		ThreadPoolRejections: map[string]int64{"search": 0, "write": 0},
	}
	monitoring := &Monitoring{
		Available:          true,
		RangeDays:          7,
		AvgCPUPercent:      50,
		PeakCPUPercent:     70,
		AvgDiskUsedPercent: 50,
		PeakDiskUsedPercent: 65,
	}

	result := AssessProvisioning(nodes, indices, workload, monitoring)

	if result.Confidence != "high" {
		t.Errorf("expected high confidence, got %s", result.Confidence)
	}
	if result.Overall != StatusRightSized {
		t.Errorf("expected right-sized, got %s", result.Overall)
	}
}

func TestAssessProvisioning_LowConfidence(t *testing.T) {
	nodes := &Nodes{Topologies: []NodeTopology{{Roles: []string{"data"}, Count: 1, HeapGB: 8}}}
	indices := &Indices{TotalPrimaryShards: 10, TotalReplicaShards: 10}
	workload := &Workload{
		MemoryPressure:       WorkloadMemory{AvgHeapUsedPercent: 50, MaxHeapUsedPercent: 60},
		ThreadPoolRejections: map[string]int64{},
	}
	monitoring := &Monitoring{Available: false}

	result := AssessProvisioning(nodes, indices, workload, monitoring)

	if result.Confidence != "low" {
		t.Errorf("expected low confidence, got %s", result.Confidence)
	}
}

func TestAssessHeap_OverProvisioned(t *testing.T) {
	workload := &Workload{
		MemoryPressure: WorkloadMemory{AvgHeapUsedPercent: 20, MaxHeapUsedPercent: 30},
	}
	signal := assessHeap(workload, nil)
	if signal.Status != StatusOverProvisioned {
		t.Errorf("expected over-provisioned, got %s", signal.Status)
	}
}

func TestAssessHeap_UnderProvisioned(t *testing.T) {
	workload := &Workload{
		MemoryPressure: WorkloadMemory{AvgHeapUsedPercent: 70, MaxHeapUsedPercent: 90},
	}
	signal := assessHeap(workload, nil)
	if signal.Status != StatusUnderProvisioned {
		t.Errorf("expected under-provisioned, got %s", signal.Status)
	}
}

func TestAssessHeap_RightSized(t *testing.T) {
	workload := &Workload{
		MemoryPressure: WorkloadMemory{AvgHeapUsedPercent: 55, MaxHeapUsedPercent: 65},
	}
	signal := assessHeap(workload, nil)
	if signal.Status != StatusRightSized {
		t.Errorf("expected right-sized, got %s", signal.Status)
	}
}

func TestAssessCPU_UnderProvisioned(t *testing.T) {
	monitoring := &Monitoring{Available: true, AvgCPUPercent: 70, PeakCPUPercent: 92}
	signal := assessCPU(monitoring)
	if signal.Status != StatusUnderProvisioned {
		t.Errorf("expected under-provisioned, got %s", signal.Status)
	}
}

func TestAssessCPU_OverProvisioned(t *testing.T) {
	monitoring := &Monitoring{Available: true, AvgCPUPercent: 10, PeakCPUPercent: 20}
	signal := assessCPU(monitoring)
	if signal.Status != StatusOverProvisioned {
		t.Errorf("expected over-provisioned, got %s", signal.Status)
	}
}

func TestAssessDisk_UnderProvisioned(t *testing.T) {
	nodes := &Nodes{}
	indices := &Indices{}
	monitoring := &Monitoring{Available: true, AvgDiskUsedPercent: 75, PeakDiskUsedPercent: 85}
	signal := assessDisk(nodes, indices, monitoring)
	if signal.Status != StatusUnderProvisioned {
		t.Errorf("expected under-provisioned, got %s", signal.Status)
	}
}

func TestAssessSearchThroughput_WithRejections(t *testing.T) {
	workload := &Workload{
		ThreadPoolRejections: map[string]int64{"search": 14},
		Search:               WorkloadSearch{QueriesPerSec: 1200},
	}
	signal := assessSearchThroughput(workload)
	if signal.Status != StatusUnderProvisioned {
		t.Errorf("expected under-provisioned, got %s", signal.Status)
	}
}

func TestAssessGC_Normal(t *testing.T) {
	workload := &Workload{
		GC: WorkloadGC{OldCollectionsPerSec: 0.02, OldTimeMsPerSec: 2},
	}
	signal := assessGC(workload)
	if signal.Status != StatusRightSized {
		t.Errorf("expected right-sized, got %s", signal.Status)
	}
}

func TestAssessGC_HighPressure(t *testing.T) {
	workload := &Workload{
		GC: WorkloadGC{OldCollectionsPerSec: 1.0, OldTimeMsPerSec: 100},
	}
	signal := assessGC(workload)
	if signal.Status != StatusUnderProvisioned {
		t.Errorf("expected under-provisioned, got %s", signal.Status)
	}
}

func TestAssessShardDensity_High(t *testing.T) {
	nodes := &Nodes{
		Topologies: []NodeTopology{{Roles: []string{"data"}, Count: 1, HeapGB: 4}},
	}
	indices := &Indices{TotalPrimaryShards: 100, TotalReplicaShards: 100}
	signal := assessShardDensity(nodes, indices)
	// 200 shards / 4 GB = 50 shards/GB — way over 20
	if signal.Status != StatusUnderProvisioned {
		t.Errorf("expected under-provisioned (high shard density), got %s", signal.Status)
	}
}

func TestAssessShardDensity_Low(t *testing.T) {
	nodes := &Nodes{
		Topologies: []NodeTopology{{Roles: []string{"data"}, Count: 10, HeapGB: 31}},
	}
	indices := &Indices{TotalPrimaryShards: 10, TotalReplicaShards: 10}
	signal := assessShardDensity(nodes, indices)
	// 20 shards / 310 GB = 0.06 shards/GB — under 5
	if signal.Status != StatusOverProvisioned {
		t.Errorf("expected over-provisioned (low shard density), got %s", signal.Status)
	}
}

func TestDetermineOverall_Mixed(t *testing.T) {
	signals := []AssessmentSignal{
		{Status: StatusOverProvisioned},
		{Status: StatusRightSized},
		{Status: StatusUnderProvisioned},
	}
	result := determineOverall(signals)
	if result != "mixed" {
		t.Errorf("expected mixed, got %s", result)
	}
}

func TestDetermineOverall_AllRight(t *testing.T) {
	signals := []AssessmentSignal{
		{Status: StatusRightSized},
		{Status: StatusRightSized},
	}
	result := determineOverall(signals)
	if result != StatusRightSized {
		t.Errorf("expected right-sized, got %s", result)
	}
}

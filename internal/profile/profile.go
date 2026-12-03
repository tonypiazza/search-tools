// Package profile defines the data model for an Elasticsearch cluster profile.
package profile

import "math"

// ClusterProfile is the top-level structure produced by the discover command.
type ClusterProfile struct {
	Version     string `json:"version"`
	GeneratedAt string `json:"generated_at"`
	ToolVersion string `json:"tool_version"`

	Source                 Source                 `json:"source"`
	Nodes                  Nodes                  `json:"nodes"`
	Indices                Indices                `json:"indices"`
	Templates              Templates              `json:"templates"`
	ILMPolicies            []ILMPolicy            `json:"ilm_policies"`
	ISMPolicies            []ISMPolicy            `json:"ism_policies,omitempty"`
	IngestPipelines        []IngestPipeline       `json:"ingest_pipelines"`
	Plugins                []string               `json:"plugins"`
	VectorSearch           VectorSearch           `json:"vector_search,omitempty"`
	MLWorkloads            MLWorkloads            `json:"ml_workloads,omitempty"`
	Authentication         Authentication         `json:"authentication"`
	ClusterSettings        ClusterSettings        `json:"cluster_settings"`
	Workload               Workload               `json:"workload"`
	Monitoring             Monitoring             `json:"monitoring"`
	Deprecations           Deprecations           `json:"deprecations"`
	ProvisioningAssessment ProvisioningAssessment `json:"provisioning_assessment"`
}

// Source identifies the Elasticsearch cluster.
type Source struct {
	Type         string            `json:"type"`
	Distribution string            `json:"distribution"` // "elasticsearch" or "opensearch"
	Version      string            `json:"version"`
	ClusterName  string            `json:"cluster_name"`
	ClusterUUID  string            `json:"cluster_uuid"`
	Environment  SourceEnvironment `json:"environment"`
}

// SourceEnvironment describes the detected hosting environment.
type SourceEnvironment struct {
	Reported string             `json:"reported,omitempty"`
	Inferred string             `json:"inferred,omitempty"`
	Signals  EnvironmentSignals `json:"signals,omitempty"`
}

// EnvironmentSignals holds evidence used for environment detection.
type EnvironmentSignals struct {
	NodeHostnamePattern string   `json:"node_hostname_pattern,omitempty"`
	AvailabilityZones   []string `json:"availability_zones,omitempty"`
	Kubernetes          bool     `json:"kubernetes,omitempty"`
}

// Nodes contains node counts and topology information.
type Nodes struct {
	Total      int              `json:"total"`
	ByRole     map[string]int   `json:"by_role"`
	Topologies []NodeTopology   `json:"topologies"`
}

// NodeTopology describes a distinct hardware/role combination.
type NodeTopology struct {
	Roles      []string `json:"roles"`
	Count      int      `json:"count"`
	HeapGB     float64  `json:"heap_gb"`
	CPUCores   int      `json:"cpu_cores"`
	RAMGB      float64  `json:"ram_gb"`
	DiskGB     float64  `json:"disk_gb"`
	DiskType   string   `json:"disk_type,omitempty"`
	OS         string   `json:"os"`
	JVMVersion string   `json:"jvm_version"`
}

// Indices contains aggregate index stats and per-index details.
type Indices struct {
	TotalCount         int     `json:"total_count"`
	TotalDocs          int64   `json:"total_docs"`
	TotalSizeBytes     int64   `json:"total_size_bytes"`
	TotalPrimaryShards int     `json:"total_primary_shards"`
	TotalReplicaShards int     `json:"total_replica_shards"`
	Items              []Index `json:"items"`
}

// Index represents a single Elasticsearch index.
type Index struct {
	Name            string        `json:"name"`
	Docs            int64         `json:"docs"`
	SizeBytes       int64         `json:"size_bytes"`
	PrimaryShards   int           `json:"primary_shards"`
	Replicas        int           `json:"replicas"`
	Health          string        `json:"health"`
	State           string        `json:"state"`
	SourceDisabled  bool          `json:"source_disabled,omitempty"`
	Settings        IndexSettings `json:"settings"`
	Mapping         IndexMapping  `json:"mapping"`
	Sampling        Sampling      `json:"sampling"`
}

// IndexSettings holds relevant index-level settings.
type IndexSettings struct {
	RefreshInterval     string                 `json:"refresh_interval,omitempty"`
	ILMPolicy           string                 `json:"ilm_policy,omitempty"`
	Codec               string                 `json:"codec,omitempty"`
	RoutingAllocation   map[string]interface{} `json:"routing_allocation,omitempty"`
}

// IndexMapping describes the mapping structure of an index.
type IndexMapping struct {
	TotalFields int            `json:"total_fields"`
	MaxDepth    int            `json:"max_depth"`
	Fields      []MappingField `json:"fields"`
}

// MappingField represents a single field in an index mapping.
type MappingField struct {
	Path            string            `json:"path"`
	Type            string            `json:"type"`
	Analyzer        string            `json:"analyzer,omitempty"`
	Format          string            `json:"format,omitempty"`
	Fields          map[string]string `json:"fields,omitempty"`
	IsArray         bool              `json:"is_array,omitempty"`
	PropertiesCount int               `json:"properties_count,omitempty"`
}

// Sampling holds per-shard sampling statistics for an index.
type Sampling struct {
	Shards []ShardSampling `json:"shards"`
}

// ShardSampling contains sampling data for a single shard.
type ShardSampling struct {
	ShardID         int              `json:"shard_id"`
	DocsSampled     int              `json:"docs_sampled"`
	DocSizeBytes    SizeDistribution `json:"doc_size_bytes"`
	FieldDensity    FieldDensity     `json:"field_density"`
	Sparsity        Sparsity         `json:"sparsity"`
	NestingDepth    NestingDepth     `json:"nesting_depth"`
	ArrayLengths    ArrayLengths     `json:"array_lengths"`
	FieldValueSizes []FieldValueSize `json:"field_value_sizes"`
}

// SizeDistribution describes min/max/avg/p50/p95 of document sizes.
type SizeDistribution struct {
	Min int64   `json:"min"`
	Max int64   `json:"max"`
	Avg float64 `json:"avg"`
	P50 float64 `json:"p50"`
	P95 float64 `json:"p95"`
}

// FieldDensity describes the ratio of populated fields to total mapped fields.
type FieldDensity struct {
	Avg float64 `json:"avg"`
	Min float64 `json:"min"`
}

// Sparsity describes frequently absent fields in sampled documents.
type Sparsity struct {
	TotalFields            int     `json:"total_fields"`
	FrequentlyAbsentFields int     `json:"frequently_absent_fields"`
	FrequentlyAbsentRatio  float64 `json:"frequently_absent_ratio"`
}

// NestingDepth describes the nesting depth of documents.
type NestingDepth struct {
	Max int     `json:"max"`
	Avg float64 `json:"avg"`
}

// ArrayLengths describes array cardinality in documents.
type ArrayLengths struct {
	Max int     `json:"max"`
	Avg float64 `json:"avg"`
}

// FieldValueSize describes the average byte size of a specific field.
type FieldValueSize struct {
	Path     string  `json:"path"`
	AvgBytes float64 `json:"avg_bytes"`
}

// Templates contains index and component template information.
type Templates struct {
	IndexTemplates     []IndexTemplate     `json:"index_templates"`
	ComponentTemplates []ComponentTemplate `json:"component_templates"`
}

// IndexTemplate describes an index template.
type IndexTemplate struct {
	Name          string            `json:"name"`
	IndexPatterns []string          `json:"index_patterns"`
	Priority      int               `json:"priority"`
	ComposedOf    []string          `json:"composed_of"`
	Settings      map[string]interface{} `json:"settings,omitempty"`
	ILMPolicy     string            `json:"ilm_policy,omitempty"`
}

// ComponentTemplate describes a component template.
type ComponentTemplate struct {
	Name   string   `json:"name"`
	UsedBy []string `json:"used_by"`
}

// ILMPolicy describes an Index Lifecycle Management policy.
type ILMPolicy struct {
	Name           string              `json:"name"`
	Phases         map[string]ILMPhase `json:"phases"`
	// BuiltIn marks policies installed by Elasticsearch or Kibana rather than the user.
	// Built-in names are not anonymized.
	BuiltIn        bool                `json:"built_in,omitempty"`
	// UsedByIndices counts collected indices whose index.lifecycle.name is this policy.
	// System indices are not collected, so they are never counted.
	UsedByIndices  int                 `json:"used_by_indices"`
}

// ILMPhase describes a single phase in an ILM policy.
type ILMPhase struct {
	MaxAge  string   `json:"max_age,omitempty"`
	MaxSize string   `json:"max_size,omitempty"`
	MinAge  string   `json:"min_age,omitempty"`
	Actions []string `json:"actions,omitempty"`
}

// ISMPolicy describes an OpenSearch Index State Management policy.
type ISMPolicy struct {
	Name          string   `json:"name"`
	States        []string `json:"states"`
	ISMTemplate   []string `json:"ism_template,omitempty"`
	UsedByIndices int      `json:"used_by_indices"`
}

// IngestPipeline describes an ingest pipeline.
type IngestPipeline struct {
	Name          string   `json:"name"`
	Processors    []string `json:"processors"`
	UsedByIndices int      `json:"used_by_indices"`
}

// Authentication describes the security/auth configuration of the source cluster.
type Authentication struct {
	SecurityEnabled          bool     `json:"security_enabled"`
	TLSEnabled               bool     `json:"tls_enabled"`
	AuthMethods              []string `json:"auth_methods,omitempty"`
	TransportClientsDetected bool     `json:"transport_clients_detected,omitempty"`
}

// VectorSearch describes k-NN/vector search configuration across the cluster.
type VectorSearch struct {
	Enabled       bool                `json:"enabled"`
	PluginVersion string              `json:"plugin_version,omitempty"`
	Indices       []VectorIndex       `json:"indices,omitempty"`
	Stats         VectorSearchStats   `json:"stats,omitempty"`
	Models        []VectorModel       `json:"models,omitempty"`
}

// VectorIndex describes vector search configuration for a single index.
type VectorIndex struct {
	Name       string        `json:"name"`
	Fields     []VectorField `json:"fields"`
}

// VectorField describes a single knn_vector field.
type VectorField struct {
	Name           string `json:"name"`
	Dimension      int    `json:"dimension"`
	Engine         string `json:"engine,omitempty"`          // lucene, nmslib, faiss
	Method         string `json:"method,omitempty"`          // hnsw, ivf
	SpaceType      string `json:"space_type,omitempty"`      // l2, cosinesimil, innerproduct
	EfConstruction int    `json:"ef_construction,omitempty"` // HNSW build-time parameter
	M              int    `json:"m,omitempty"`               // HNSW graph connectivity
	EfSearch       int    `json:"ef_search,omitempty"`       // HNSW search-time parameter
	Encoder        string `json:"encoder,omitempty"`         // quantization encoder type (e.g., "sq", "pq")
	Trained        bool   `json:"trained,omitempty"`         // whether the index uses a trained model (IVF/PQ)
	Parameters map[string]interface{} `json:"parameters,omitempty"` // ef_construction, m, etc.
}

// VectorSearchStats holds k-NN plugin stats.
type VectorSearchStats struct {
	TotalGraphMemoryBytes   int64 `json:"total_graph_memory_bytes"`
	GraphCount              int   `json:"graph_count"`
	CacheCapacityReached    bool  `json:"cache_capacity_reached"`
	CircuitBreakerTriggered bool  `json:"circuit_breaker_triggered"`
}

// VectorModel describes a registered k-NN model.
type VectorModel struct {
	ID        string `json:"id"`
	Engine    string `json:"engine"`
	SpaceType string `json:"space_type"`
	Dimension int    `json:"dimension"`
	State     string `json:"state"`
}

// ClusterSettings contains persistent and transient cluster settings.
type ClusterSettings struct {
	Persistent map[string]interface{} `json:"persistent"`
	Transient  map[string]interface{} `json:"transient"`
}

// Workload contains point-in-time workload metrics.
type Workload struct {
	SnapshotTimestamp    string                 `json:"snapshot_timestamp"`
	Classification       WorkloadClassification `json:"classification"`
	Indexing             WorkloadIndexing       `json:"indexing"`
	Search               WorkloadSearch         `json:"search"`
	ThreadPoolRejections map[string]int64       `json:"thread_pool_rejections"`
	GC                   WorkloadGC             `json:"gc"`
	MemoryPressure       WorkloadMemory         `json:"memory_pressure"`
}

// WorkloadClassification categorizes the workload pattern.
type WorkloadClassification struct {
	Pattern     string  `json:"pattern"`      // "write-heavy", "read-heavy", "balanced", "idle"
	ReadRatio   float64 `json:"read_ratio"`   // 0.0–1.0 (search portion of total ops)
	WriteRatio  float64 `json:"write_ratio"`  // 0.0–1.0 (indexing portion of total ops)
	BurstFactor float64 `json:"burst_factor"` // peak/avg ratio (>2.0 = bursty)
}

// DefaultBurstFactor is applied when monitoring data is not available.
const DefaultBurstFactor = 1.5

// ClassifyWorkload determines the workload pattern from rates and monitoring data.
// If burstFactorOverride > 1.0, it overrides both the computed and default values.
func ClassifyWorkload(workload *Workload, monitoring *Monitoring, burstFactorOverride ...float64) WorkloadClassification {
	c := WorkloadClassification{}

	// Compute read/write ratio from point-in-time rates
	indexingOps := workload.Indexing.DocsPerSec
	searchOps := workload.Search.QueriesPerSec

	totalOps := indexingOps + searchOps
	if totalOps == 0 {
		c.Pattern = "idle"
		c.BurstFactor = DefaultBurstFactor
		return c
	}

	c.WriteRatio = math.Round(indexingOps/totalOps*100) / 100
	c.ReadRatio = math.Round(searchOps/totalOps*100) / 100

	// Classify pattern
	switch {
	case c.WriteRatio >= 0.8:
		c.Pattern = "write-heavy"
	case c.WriteRatio >= 0.6:
		c.Pattern = "write-dominant"
	case c.ReadRatio >= 0.8:
		c.Pattern = "read-heavy"
	case c.ReadRatio >= 0.6:
		c.Pattern = "read-dominant"
	default:
		c.Pattern = "balanced"
	}

	// Compute burst factor from monitoring if available
	if monitoring != nil && monitoring.Available {
		if monitoring.PeakIndexingDocsPerSec > 0 && indexingOps > 0 {
			c.BurstFactor = math.Round(monitoring.PeakIndexingDocsPerSec/indexingOps*10) / 10
		}
		if monitoring.PeakSearchQueriesPerSec > 0 && searchOps > 0 {
			searchBurst := math.Round(monitoring.PeakSearchQueriesPerSec/searchOps*10) / 10
			if searchBurst > c.BurstFactor {
				c.BurstFactor = searchBurst
			}
		}
	}

	// Apply default if no monitoring data provided a burst factor
	if c.BurstFactor == 0 {
		c.BurstFactor = DefaultBurstFactor
	}

	// User override takes precedence
	if len(burstFactorOverride) > 0 && burstFactorOverride[0] >= 1.0 {
		c.BurstFactor = burstFactorOverride[0]
	}

	return c
}

// WorkloadIndexing contains indexing rate metrics.
type WorkloadIndexing struct {
	DocsPerSec  float64 `json:"docs_per_sec"`
	BytesPerSec float64 `json:"bytes_per_sec"`
}

// WorkloadSearch contains search rate metrics.
type WorkloadSearch struct {
	QueriesPerSec float64 `json:"queries_per_sec"`
	FetchPerSec   float64 `json:"fetch_per_sec"`
	ScrollOpen    int     `json:"scroll_open"`
}

// WorkloadGC contains garbage collection metrics.
type WorkloadGC struct {
	YoungCollectionsPerSec float64 `json:"young_collections_per_sec"`
	OldCollectionsPerSec   float64 `json:"old_collections_per_sec"`
	YoungTimeMsPerSec      float64 `json:"young_time_ms_per_sec"`
	OldTimeMsPerSec        float64 `json:"old_time_ms_per_sec"`
}

// WorkloadMemory contains memory pressure metrics.
type WorkloadMemory struct {
	AvgHeapUsedPercent float64 `json:"avg_heap_used_percent"`
	MaxHeapUsedPercent float64 `json:"max_heap_used_percent"`
}

// Monitoring contains historical monitoring data from .monitoring-* indices.
type Monitoring struct {
	Available              bool    `json:"available"`
	RangeDays              int     `json:"range_days"`
	PeakIndexingDocsPerSec float64 `json:"peak_indexing_docs_per_sec"`
	PeakSearchQueriesPerSec float64 `json:"peak_search_queries_per_sec"`
	AvgCPUPercent          float64 `json:"avg_cpu_percent"`
	PeakCPUPercent         float64 `json:"peak_cpu_percent"`
	AvgDiskUsedPercent     float64 `json:"avg_disk_used_percent"`
	PeakDiskUsedPercent    float64 `json:"peak_disk_used_percent"`
}

// Deprecations contains deprecation information from the cluster.
type Deprecations struct {
	Available  bool                `json:"available"`
	Source     string              `json:"source"`
	TotalCount int                 `json:"total_count"`
	Items      []DeprecationItem   `json:"items"`
	ByLevel    map[string]int      `json:"by_level"`
	ByCategory map[string]int      `json:"by_category"`
}

// DeprecationItem represents a single deprecation entry.
type DeprecationItem struct {
	Level                      string   `json:"level"`
	Message                    string   `json:"message"`
	URL                        string   `json:"url"`
	ResolveDuringRollingUpgrade bool    `json:"resolve_during_rolling_upgrade"`
	Category                   string   `json:"category"`
	AffectedIndices            []string `json:"affected_indices,omitempty"`
}

// ProvisioningAssessment contains the overall provisioning assessment.
type ProvisioningAssessment struct {
	Confidence       string            `json:"confidence"`
	ConfidenceReason string            `json:"confidence_reason"`
	Overall          string            `json:"overall"`
	Signals          []AssessmentSignal `json:"signals"`
}

// AssessmentSignal represents a per-resource provisioning assessment.
type AssessmentSignal struct {
	Resource string                 `json:"resource"`
	Status   string                 `json:"status"`
	Evidence map[string]interface{} `json:"evidence,omitempty"`
}

// MLWorkloads contains machine learning workload information from the source cluster.
type MLWorkloads struct {
	AnomalyDetectors   []MLAnomalyDetector `json:"anomaly_detectors,omitempty"`
	TrainedModels      []MLTrainedModel    `json:"trained_models,omitempty"`
	DataFrameAnalytics []MLDataFrameJob    `json:"data_frame_analytics,omitempty"`
	Connectors         []MLConnector       `json:"connectors,omitempty"`
	Summary            MLSummary           `json:"summary"`
}

// MLAnomalyDetector represents an anomaly detection job.
type MLAnomalyDetector struct {
	JobID      string `json:"job_id"`
	State      string `json:"state"` // opened, closed, failed
	ModelBytes int64  `json:"model_bytes"`
}

// MLTrainedModel represents a trained ML model.
type MLTrainedModel struct {
	ModelID   string `json:"model_id"`
	ModelType string `json:"model_type"` // pytorch, tree_ensemble, lang_ident, etc.
	ModelSize int64  `json:"model_size_bytes"`
}

// MLDataFrameJob represents a data frame analytics job.
type MLDataFrameJob struct {
	ID           string `json:"id"`
	AnalysisType string `json:"analysis_type"` // classification, regression, outlier_detection
	State        string `json:"state"`
}

// MLConnector represents an ML connector (OpenSearch-specific).
type MLConnector struct {
	Name     string `json:"name"`
	Protocol string `json:"protocol"` // aws_sigv4, http, etc.
}

// MLSummary provides aggregate counts of ML workloads.
type MLSummary struct {
	HasActiveJobs        bool  `json:"has_active_jobs"`
	AnomalyDetectorCount int   `json:"anomaly_detector_count"`
	TrainedModelCount    int   `json:"trained_model_count"`
	DataFrameJobCount    int   `json:"data_frame_job_count"`
	ConnectorCount       int   `json:"connector_count"`
	TotalModelSizeBytes  int64 `json:"total_model_size_bytes"`
}

// CountILMPolicyUsage sets each ILM policy's UsedByIndices from the index.lifecycle.name
// of the collected indices. Anonymization hashes policy names and index references
// alike, so this gives the same counts before or after it, and older profiles that
// never stored the counts can be recounted.
func CountILMPolicyUsage(p *ClusterProfile) {
	counts := make(map[string]int)
	for _, idx := range p.Indices.Items {
		if idx.Settings.ILMPolicy != "" {
			counts[idx.Settings.ILMPolicy]++
		}
	}
	for i := range p.ILMPolicies {
		p.ILMPolicies[i].UsedByIndices = counts[p.ILMPolicies[i].Name]
	}
}

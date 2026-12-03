package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/aiven/cluster-assess/internal/discover"
	"github.com/aiven/cluster-assess/internal/profile"
	"github.com/aiven/cluster-assess/internal/signing"
	"github.com/spf13/cobra"
)

func init() {
	// The release signing key is embedded at build time (see Makefile). Without it,
	// profiles are signed with an ephemeral key and cannot be verified.
	ephemeral, err := signing.LoadSigningKey()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
	if ephemeral {
		fmt.Fprintf(os.Stderr, "Warning: development build, no signing key embedded; profile signature will not be verifiable\n")
	}
}

const toolVersion = "0.1.0"

// ipInfoToken is read from the IPINFO_TOKEN environment variable. When empty,
// cloud-provider detection via ipinfo.io is skipped (LookupIPInfo no-ops).
var ipInfoToken = os.Getenv("IPINFO_TOKEN")

func main() {
	cmd := &cobra.Command{
		Use:   "cluster-assess",
		Short: "Assess a cluster for migration to Aiven for OpenSearch.",
		Long:  "Collect cluster metadata, index stats, and workload metrics until terminated (Ctrl+C or --duration). Produce a signed cluster profile JSON for use with cluster-recommend.",
		RunE: runAssess,
	}

	cmd.Flags().String("host", "http://localhost:9200", "Cluster host URL")
	cmd.Flags().String("auth", "basic", "Authentication method (basic|apikey|cert|none)")
	cmd.Flags().String("user", "", "Username for basic auth")
	cmd.Flags().String("pass", "", "Password for basic auth")
	cmd.Flags().String("apikey", "", "API key for apikey auth")
	cmd.Flags().String("cert", "", "Path to client certificate for cert auth")
	cmd.Flags().String("key", "", "Path to client private key for cert auth")
	cmd.Flags().String("ca", "", "Path to CA certificate")
	cmd.Flags().String("environment", "", "Cluster environment (aws|gcp|azure|on-prem); auto-detected if omitted")
	cmd.Flags().String("upload", "", "Upload profile to Aiven, associated with this email address")
	cmd.Flags().StringP("output", "o", "", "Output file path (default: stdout)")
	cmd.Flags().Float64("sample-percent", 1, "Percentage of documents to sample per shard")
	cmd.Flags().Int("sample-max", 1000, "Maximum documents to sample per shard")
	cmd.Flags().Duration("duration", 0, "Observation duration (0 = run until Ctrl+C)")
	cmd.Flags().Float64("burst-factor", 0, "Override burst factor (must be > 1.0; default 1.5 when no monitoring data)")
	cmd.Flags().String("record", "", "Record API responses to this JSONL file (for testing)")
	cmd.Flags().String("replay", "", "Replay API responses from this JSONL or JSONL.gz file (for testing)")

	if err := cmd.Execute(); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

func runAssess(cmd *cobra.Command, args []string) error {
	host, _ := cmd.Flags().GetString("host")
	auth, _ := cmd.Flags().GetString("auth")
	user, _ := cmd.Flags().GetString("user")
	pass, _ := cmd.Flags().GetString("pass")
	apikey, _ := cmd.Flags().GetString("apikey")
	certFile, _ := cmd.Flags().GetString("cert")
	keyFile, _ := cmd.Flags().GetString("key")
	caFile, _ := cmd.Flags().GetString("ca")
	environment, _ := cmd.Flags().GetString("environment")
	uploadEmail, _ := cmd.Flags().GetString("upload")
	output, _ := cmd.Flags().GetString("output")
	samplePercent, _ := cmd.Flags().GetFloat64("sample-percent")
	sampleMax, _ := cmd.Flags().GetInt("sample-max")
	duration, _ := cmd.Flags().GetDuration("duration")
	burstFactor, _ := cmd.Flags().GetFloat64("burst-factor")
	recordDir, _ := cmd.Flags().GetString("record")
	replayFile, _ := cmd.Flags().GetString("replay")

	// Build client config
	cfg := discover.ClientConfig{
		Host:       host,
		Auth:       discover.AuthMethod(auth),
		Username:   user,
		Password:   pass,
		APIKey:     apikey,
		CertFile:   certFile,
		KeyFile:    keyFile,
		CAFile:     caFile,
		MaxRetries: 3,
		RecordFile: recordDir,
		ReplayFile: replayFile,
	}

	client, err := discover.NewClient(cfg)
	if err != nil {
		return fmt.Errorf("creating client: %w", err)
	}
	defer client.Close()

	// Replay mode: use recorded duration, reject --duration flag
	if replayFile != "" {
		if duration != 0 {
			return fmt.Errorf("--duration cannot be used with --replay (duration is read from the recording)")
		}
		if client.ReplayDuration > 0 {
			duration = client.ReplayDuration
			fmt.Fprintf(os.Stderr, "Replay mode: using recorded duration %s\n", duration)
		} else {
			duration = 30 * time.Second // fallback for legacy recordings without header
			fmt.Fprintf(os.Stderr, "Replay mode: no duration in recording, using 30s\n")
		}
	}

	// Write recording header if recording
	if recordDir != "" {
		client.WriteRecordHeader(duration, map[string]interface{}{
			"burst_factor":   burstFactor,
			"sample_percent": samplePercent,
			"sample_max":     sampleMax,
		})
	}

	// Context: cancelled on SIGINT or after --duration
	var ctx context.Context
	var cancel context.CancelFunc
	if duration > 0 {
		ctx, cancel = context.WithTimeout(context.Background(), duration)
	} else {
		ctx, cancel = context.WithCancel(context.Background())
	}
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt)
	go func() {
		<-sigCh
		fmt.Fprintf(os.Stderr, "\n\nFinalizing assessment...\n")
		cancel()
	}()

	fmt.Fprintf(os.Stderr, "Connecting to %s...\n", host)

	// 1. Collect cluster info
	fmt.Fprintf(os.Stderr, "Collecting cluster info...\n")
	clusterInfo, err := discover.CollectClusterInfo(ctx, client)
	if err != nil {
		return fmt.Errorf("cluster info: %w", err)
	}
	fmt.Fprintf(os.Stderr, "  Cluster: %s (v%s, %s)\n", clusterInfo.Name, clusterInfo.Version, clusterInfo.Distribution)

	// 2. Collect nodes
	fmt.Fprintf(os.Stderr, "Collecting node info...\n")
	nodes, nodeInfos, err := discover.CollectNodes(ctx, client)
	if err != nil {
		return fmt.Errorf("nodes: %w", err)
	}
	fmt.Fprintf(os.Stderr, "  Nodes: %d total\n", nodes.Total)

	// 3. Detect cluster type and environment
	fmt.Fprintf(os.Stderr, "Detecting cluster type...\n")
	detection, err := discover.DetectCluster(ctx, client, nodeInfos, environment, ipInfoToken)
	if err != nil {
		return fmt.Errorf("detection: %w", err)
	}
	fmt.Fprintf(os.Stderr, "  Type: %s, Environment: %s\n", detection.ClusterType, detection.Environment)

	// 4. Collect indices
	fmt.Fprintf(os.Stderr, "Collecting index metadata...\n")
	indices, err := discover.CollectIndices(ctx, client)
	if err != nil {
		return fmt.Errorf("indices: %w", err)
	}
	fmt.Fprintf(os.Stderr, "  Indices: %d (%d docs, %s)\n", indices.TotalCount, indices.TotalDocs, humanBytes(indices.TotalSizeBytes))

	// 5. Collect templates, lifecycle policies, pipelines, plugins
	fmt.Fprintf(os.Stderr, "Collecting templates and policies...\n")
	templates, _ := discover.CollectTemplates(ctx, client)
	pipelines, _ := discover.CollectIngestPipelines(ctx, client)
	plugins, _ := discover.CollectPlugins(ctx, client)

	var ilmPolicies []profile.ILMPolicy
	var ismPolicies []profile.ISMPolicy
	if clusterInfo.Distribution == discover.DistributionOpenSearch {
		ismPolicies, _ = discover.CollectISMPolicies(ctx, client)
	} else {
		ilmPolicies, _ = discover.CollectILMPolicies(ctx, client)
	}

	// 6. Collect monitoring data
	fmt.Fprintf(os.Stderr, "Checking monitoring data...\n")
	monitoring, _ := discover.CollectMonitoring(ctx, client)
	if monitoring == nil {
		monitoring = &profile.Monitoring{}
	}

	// 7. Collect deprecations
	fmt.Fprintf(os.Stderr, "Collecting deprecations...\n")
	deprecations, _ := discover.CollectDeprecations(ctx, client, clusterInfo.Version, clusterInfo.Distribution)
	if deprecations == nil {
		deprecations = &profile.Deprecations{}
	}

	// 8. Collect authentication configuration
	fmt.Fprintf(os.Stderr, "Checking authentication configuration...\n")
	authentication := discover.CollectAuthentication(ctx, client, clusterInfo.Distribution, nodes.Total)
	if strings.HasPrefix(host, "https://") {
		authentication.TLSEnabled = true
	}
	if authentication.SecurityEnabled {
		fmt.Fprintf(os.Stderr, "  Security enabled, methods: %v\n", authentication.AuthMethods)
	} else {
		fmt.Fprintf(os.Stderr, "  Security disabled\n")
	}

	// 9. Collect vector search configuration
	fmt.Fprintf(os.Stderr, "Checking vector search configuration...\n")
	vectorSearch, _ := discover.CollectVectorSearch(ctx, client, indices.Items)
	if vectorSearch == nil {
		vectorSearch = &profile.VectorSearch{}
	}
	if vectorSearch.Enabled {
		fmt.Fprintf(os.Stderr, "  k-NN plugin v%s: %d indices with vector fields\n", vectorSearch.PluginVersion, len(vectorSearch.Indices))
	}

	// 10. Collect ML workloads
	fmt.Fprintf(os.Stderr, "Checking ML workloads...\n")
	mlWorkloads, _ := discover.CollectMLWorkloads(ctx, client, clusterInfo.Distribution)
	if mlWorkloads != nil && (mlWorkloads.Summary.AnomalyDetectorCount > 0 || mlWorkloads.Summary.TrainedModelCount > 0) {
		fmt.Fprintf(os.Stderr, "  ML workloads: %d anomaly detectors, %d trained models, %d data frame jobs, %d connectors\n",
			mlWorkloads.Summary.AnomalyDetectorCount, mlWorkloads.Summary.TrainedModelCount,
			mlWorkloads.Summary.DataFrameJobCount, mlWorkloads.Summary.ConnectorCount)
	}

	// 11. Sample documents
	fmt.Fprintf(os.Stderr, "Sampling documents...\n")
	samplingCfg := discover.SamplingConfig{
		Percent: samplePercent,
		MaxDocs: sampleMax,
	}
	for i := range indices.Items {
		idx := &indices.Items[i]
		if idx.Docs > 0 && idx.PrimaryShards > 0 {
			sampling, err := discover.CollectSampling(ctx, client, idx.Name, idx.PrimaryShards, idx.Docs, samplingCfg)
			if err == nil {
				idx.Sampling = sampling
			}
		}
	}

	// 9. Observe workload continuously until Ctrl+C or --duration
	if duration > 0 {
		fmt.Fprintf(os.Stderr, "\nObserving workload for %s...\n", duration)
	} else {
		fmt.Fprintf(os.Stderr, "\nObserving workload (Ctrl+C to finalize)...\n")
	}
	workload := observeWorkload(ctx, client, replayFile != "")

	// 10. Classify workload
	if burstFactor != 0 && burstFactor < 1.0 {
		return fmt.Errorf("--burst-factor must be >= 1.0")
	}
	if burstFactor >= 1.0 {
		workload.Classification = profile.ClassifyWorkload(workload, monitoring, burstFactor)
	} else {
		workload.Classification = profile.ClassifyWorkload(workload, monitoring)
	}
	fmt.Fprintf(os.Stderr, "  Workload pattern: %s (read %.0f%% / write %.0f%%)\n",
		workload.Classification.Pattern,
		workload.Classification.ReadRatio*100,
		workload.Classification.WriteRatio*100)

	// 11. Assess provisioning
	fmt.Fprintf(os.Stderr, "Assessing provisioning...\n")
	provAssessment := profile.AssessProvisioning(nodes, indices, workload, monitoring)

	// 12. Build profile
	clusterProfile := profile.ClusterProfile{
		Version:     "1.0",
		GeneratedAt: time.Now().UTC().Format(time.RFC3339),
		ToolVersion: toolVersion,
		Source: profile.Source{
			Type:         string(detection.ClusterType),
			Distribution: string(clusterInfo.Distribution),
			Version:      clusterInfo.Version,
			ClusterName:  clusterInfo.Name,
			ClusterUUID:  clusterInfo.UUID,
			Environment: profile.SourceEnvironment{
				Reported: environment,
				Inferred: string(detection.Environment),
			},
		},
		Nodes:   *nodes,
		Indices: *indices,
		ClusterSettings: profile.ClusterSettings{
			Persistent: clusterInfo.Settings.Persistent,
			Transient:  clusterInfo.Settings.Transient,
		},
		Workload:               *workload,
		Monitoring:             *monitoring,
		Deprecations:           *deprecations,
		ProvisioningAssessment: provAssessment,
	}

	if templates != nil {
		clusterProfile.Templates = *templates
	}
	if ilmPolicies != nil {
		clusterProfile.ILMPolicies = ilmPolicies
	}
	if ismPolicies != nil {
		clusterProfile.ISMPolicies = ismPolicies
	}
	if pipelines != nil {
		clusterProfile.IngestPipelines = pipelines
	}
	if plugins != nil {
		clusterProfile.Plugins = plugins
	}
	if vectorSearch != nil && vectorSearch.Enabled {
		clusterProfile.VectorSearch = *vectorSearch
	}
	if mlWorkloads != nil {
		clusterProfile.MLWorkloads = *mlWorkloads
	}
	clusterProfile.Authentication = *authentication

	// 13. Anonymize profile and write mapping file
	fmt.Fprintf(os.Stderr, "Anonymizing profile...\n")
	profile.CountILMPolicyUsage(&clusterProfile)
	anonMap := profile.Anonymize(&clusterProfile)
	mapJSON, _ := json.MarshalIndent(anonMap, "", "  ")
	mapPath := "profile_idx_map.json"
	if output != "" && output != "-" {
		base := strings.TrimSuffix(output, ".json")
		mapPath = base + "_idx_map.json"
	}
	if err := os.WriteFile(mapPath, mapJSON, 0600); err != nil {
		fmt.Fprintf(os.Stderr, "  Warning: could not write anonymization map: %v\n", err)
	} else {
		fmt.Fprintf(os.Stderr, "  Anonymization map written to %s\n", mapPath)
	}

	// 14. Sign the profile
	fmt.Fprintf(os.Stderr, "Signing profile...\n")
	profileJSON, err := json.Marshal(clusterProfile)
	if err != nil {
		return fmt.Errorf("marshaling profile: %w", err)
	}

	signedProfile, err := signing.Sign(profileJSON)
	if err != nil {
		return fmt.Errorf("signing profile: %w", err)
	}

	signedJSON, err := json.MarshalIndent(signedProfile, "", "  ")
	if err != nil {
		return fmt.Errorf("marshaling signed profile: %w", err)
	}

	// 15. Upload if requested
	if uploadEmail != "" {
		fmt.Fprintf(os.Stderr, "Uploading profile for %s...\n", uploadEmail)
		// TODO: implement upload endpoint
		fmt.Fprintf(os.Stderr, "  Upload endpoint not yet configured — writing locally instead.\n")
	}

	if output != "" {
		if err := os.WriteFile(output, append(signedJSON, '\n'), 0644); err != nil {
			return fmt.Errorf("writing output: %w", err)
		}
		fmt.Fprintf(os.Stderr, "Profile written to %s\n", output)
	} else {
		fmt.Println(string(signedJSON))
	}

	fmt.Fprintf(os.Stderr, "Done.\n")
	return nil
}

// observeWorkload continuously collects workload snapshots until the context is cancelled.
// In replay mode, skips sleeps and processes all recorded responses immediately.
func observeWorkload(ctx context.Context, client *discover.Client, replayMode bool) *profile.Workload {
	const sampleInterval = 5 * time.Second

	workload := &profile.Workload{
		SnapshotTimestamp:    time.Now().UTC().Format(time.RFC3339),
		ThreadPoolRejections: make(map[string]int64),
	}

	// Take first snapshot
	prev, err := getNodeStatsSnapshot(ctx, client)
	if err != nil || ctx.Err() != nil {
		return workload
	}

	var (
		observations     int
		totalDocsPerSec  float64
		totalQueryPerSec float64
		totalFetchPerSec float64
		peakDocsPerSec   float64
		peakQueryPerSec  float64
		totalHeapPercent float64
		maxHeapPercent   float64
		totalYoungGCRate float64
		totalOldGCRate   float64
		totalYoungGCTime float64
		totalOldGCTime   float64
		observeStart     = time.Now()
	)

	// In replay mode, consume all recorded stats without sleeping
	if replayMode {
		for {
			curr, err := getNodeStatsSnapshot(ctx, client)
			if err != nil || len(curr) == 0 {
				break
			}

			elapsed := sampleInterval.Seconds()
			var docsPerSec, queryPerSec, fetchPerSec float64
			var heapUsed, heapMax int64
			var youngGCRate, oldGCRate, youngGCTime, oldGCTime float64

			for nodeID, currNode := range curr {
				prevNode, ok := prev[nodeID]
				if !ok {
					continue
				}
				docsPerSec += float64(currNode.Indices.Indexing.IndexTotal-prevNode.Indices.Indexing.IndexTotal) / elapsed
				queryPerSec += float64(currNode.Indices.Search.QueryTotal-prevNode.Indices.Search.QueryTotal) / elapsed
				fetchPerSec += float64(currNode.Indices.Search.FetchTotal-prevNode.Indices.Search.FetchTotal) / elapsed
				heapUsed += currNode.JVM.Mem.HeapUsedInBytes
				heapMax += currNode.JVM.Mem.HeapMaxInBytes

				for pool, stats := range currNode.ThreadPool {
					if prevStats, ok := prevNode.ThreadPool[pool]; ok {
						if delta := stats.Rejected - prevStats.Rejected; delta > 0 {
							workload.ThreadPoolRejections[pool] += delta
						}
					}
				}

				yCount, oCount, yTime, oTime := gcDeltas(prevNode, currNode)
				youngGCRate += float64(yCount) / elapsed
				oldGCRate += float64(oCount) / elapsed
				youngGCTime += float64(yTime) / elapsed
				oldGCTime += float64(oTime) / elapsed
			}

			observations++
			totalDocsPerSec += docsPerSec
			totalQueryPerSec += queryPerSec
			totalFetchPerSec += fetchPerSec
			totalYoungGCRate += youngGCRate
			totalOldGCRate += oldGCRate
			totalYoungGCTime += youngGCTime
			totalOldGCTime += oldGCTime
			if docsPerSec > peakDocsPerSec {
				peakDocsPerSec = docsPerSec
			}
			if queryPerSec > peakQueryPerSec {
				peakQueryPerSec = queryPerSec
			}
			heapPercent := 0.0
			if heapMax > 0 {
				heapPercent = float64(heapUsed) / float64(heapMax) * 100
			}
			totalHeapPercent += heapPercent
			if heapPercent > maxHeapPercent {
				maxHeapPercent = heapPercent
			}
			prev = curr
		}

		if observations > 0 {
			workload.Indexing.DocsPerSec = math.Round(totalDocsPerSec / float64(observations))
			workload.Search.QueriesPerSec = math.Round(totalQueryPerSec / float64(observations))
			workload.Search.FetchPerSec = math.Round(totalFetchPerSec / float64(observations))
			workload.MemoryPressure.AvgHeapUsedPercent = math.Round(totalHeapPercent / float64(observations))
			workload.MemoryPressure.MaxHeapUsedPercent = math.Round(maxHeapPercent)
			workload.GC.YoungCollectionsPerSec = math.Round(totalYoungGCRate/float64(observations)*100) / 100
			workload.GC.OldCollectionsPerSec = math.Round(totalOldGCRate/float64(observations)*100) / 100
			workload.GC.YoungTimeMsPerSec = math.Round(totalYoungGCTime / float64(observations))
			workload.GC.OldTimeMsPerSec = math.Round(totalOldGCTime / float64(observations))
		}
		fmt.Fprintf(os.Stderr, "  Replayed %d observations (peak write: %.0f docs/s, peak read: %.0f q/s)\n",
			observations, peakDocsPerSec, peakQueryPerSec)
		return workload
	}

	ticker := time.NewTicker(sampleInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			// Finalize with accumulated data
			if observations > 0 {
				workload.Indexing.DocsPerSec = math.Round(totalDocsPerSec / float64(observations))
				workload.Search.QueriesPerSec = math.Round(totalQueryPerSec / float64(observations))
				workload.Search.FetchPerSec = math.Round(totalFetchPerSec / float64(observations))
				workload.MemoryPressure.AvgHeapUsedPercent = math.Round(totalHeapPercent / float64(observations))
				workload.MemoryPressure.MaxHeapUsedPercent = math.Round(maxHeapPercent)
				workload.GC.YoungCollectionsPerSec = math.Round(totalYoungGCRate/float64(observations)*100) / 100
				workload.GC.OldCollectionsPerSec = math.Round(totalOldGCRate/float64(observations)*100) / 100
				workload.GC.YoungTimeMsPerSec = math.Round(totalYoungGCTime / float64(observations))
				workload.GC.OldTimeMsPerSec = math.Round(totalOldGCTime / float64(observations))
			}
			return workload

		case <-ticker.C:
			curr, err := getNodeStatsSnapshot(ctx, client)
			if err != nil {
				continue
			}

			elapsed := sampleInterval.Seconds()

			// Compute rates from deltas
			var docsPerSec, queryPerSec, fetchPerSec float64
			var heapUsed, heapMax int64
			var scrollOpen int
			var youngGCRate, oldGCRate, youngGCTime, oldGCTime float64

			for nodeID, currNode := range curr {
				prevNode, ok := prev[nodeID]
				if !ok {
					continue
				}

				docsDelta := currNode.Indices.Indexing.IndexTotal - prevNode.Indices.Indexing.IndexTotal
				queryDelta := currNode.Indices.Search.QueryTotal - prevNode.Indices.Search.QueryTotal
				fetchDelta := currNode.Indices.Search.FetchTotal - prevNode.Indices.Search.FetchTotal

				docsPerSec += float64(docsDelta) / elapsed
				queryPerSec += float64(queryDelta) / elapsed
				fetchPerSec += float64(fetchDelta) / elapsed
				scrollOpen += currNode.Indices.Search.ScrollCurrent

				heapUsed += currNode.JVM.Mem.HeapUsedInBytes
				heapMax += currNode.JVM.Mem.HeapMaxInBytes

				// Accumulate thread pool rejections
				for pool, stats := range currNode.ThreadPool {
					if prevStats, ok := prevNode.ThreadPool[pool]; ok {
						delta := stats.Rejected - prevStats.Rejected
						if delta > 0 {
							workload.ThreadPoolRejections[pool] += delta
						}
					}
				}

				yCount, oCount, yTime, oTime := gcDeltas(prevNode, currNode)
				youngGCRate += float64(yCount) / elapsed
				oldGCRate += float64(oCount) / elapsed
				youngGCTime += float64(yTime) / elapsed
				oldGCTime += float64(oTime) / elapsed
			}

			// Track peaks and totals
			observations++
			totalDocsPerSec += docsPerSec
			totalQueryPerSec += queryPerSec
			totalFetchPerSec += fetchPerSec
			totalYoungGCRate += youngGCRate
			totalOldGCRate += oldGCRate
			totalYoungGCTime += youngGCTime
			totalOldGCTime += oldGCTime

			if docsPerSec > peakDocsPerSec {
				peakDocsPerSec = docsPerSec
			}
			if queryPerSec > peakQueryPerSec {
				peakQueryPerSec = queryPerSec
			}

			heapPercent := 0.0
			if heapMax > 0 {
				heapPercent = float64(heapUsed) / float64(heapMax) * 100
			}
			totalHeapPercent += heapPercent
			if heapPercent > maxHeapPercent {
				maxHeapPercent = heapPercent
			}

			workload.Search.ScrollOpen = scrollOpen

			// Print status
			duration := time.Since(observeStart).Round(time.Second)
			fmt.Fprintf(os.Stderr, "\r  [%s] write: %.0f docs/s (peak %.0f) | read: %.0f q/s (peak %.0f) | heap: %.0f%%",
				duration, docsPerSec, peakDocsPerSec, queryPerSec, peakQueryPerSec, heapPercent)

			prev = curr
		}
	}
}

// getNodeStatsSnapshot returns the current _nodes/stats for rate computation.
func getNodeStatsSnapshot(ctx context.Context, client *discover.Client) (map[string]discover.NodeStats, error) {
	var resp discover.NodesStatsResponse
	if err := client.GetJSON(ctx, "/_nodes/stats/indices,jvm,thread_pool,os", &resp); err != nil {
		return nil, err
	}
	return resp.Nodes, nil
}

// gcDeltas computes the young and old GC collection count and time deltas between two snapshots.
// Collector names vary by JVM (e.g., "young", "G1 Young Generation", "ParNew" for young;
// "old", "G1 Old Generation", "ConcurrentMarkSweep" for old).
func gcDeltas(prev, curr discover.NodeStats) (youngCount, oldCount, youngTimeMs, oldTimeMs int64) {
	for name, currCol := range curr.JVM.GC.Collectors {
		prevCol, ok := prev.JVM.GC.Collectors[name]
		if !ok {
			continue
		}
		countDelta := currCol.CollectionCount - prevCol.CollectionCount
		timeDelta := currCol.CollectionTime - prevCol.CollectionTime
		if isYoungGC(name) {
			youngCount += countDelta
			youngTimeMs += timeDelta
		} else {
			oldCount += countDelta
			oldTimeMs += timeDelta
		}
	}
	return
}

// isYoungGC returns true if the collector name indicates a young generation collector.
func isYoungGC(name string) bool {
	switch name {
	case "young", "ParNew", "PS Scavenge", "G1 Young Generation", "Copy":
		return true
	}
	return false
}

func humanBytes(b int64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}
	div, exp := int64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(b)/float64(div), "KMGTPE"[exp])
}

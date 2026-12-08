package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/aiven/cluster-assess/internal/discover"
	"github.com/aiven/cluster-assess/internal/workload"
	"github.com/spf13/cobra"
)

func main() {
	cmd := &cobra.Command{
		Use:   "cluster-simulate",
		Short: "Simulate realistic traffic against a cluster.",
		Long:  "Simulate production workload patterns against a cluster using data derived from existing indices. Use before cluster-assess to capture meaningful workload metrics.",
		RunE:  runWorkload,
	}

	cmd.Flags().String("host", "http://localhost:9200", "Cluster host URL")
	cmd.Flags().String("auth", "basic", "Authentication method (basic|apikey|cert|none)")
	cmd.Flags().String("user", "", "Username for basic auth")
	cmd.Flags().String("pass", "", "Password for basic auth")
	cmd.Flags().String("apikey", "", "API key for apikey auth")
	cmd.Flags().String("cert", "", "Path to client certificate for cert auth")
	cmd.Flags().String("key", "", "Path to client private key for cert auth")
	cmd.Flags().String("ca", "", "Path to CA certificate")
	cmd.Flags().Bool("insecure", false, "Skip TLS certificate verification")

	cmd.Flags().String("mode", "balanced", "Workload mode: write-heavy, read-heavy, balanced")
	cmd.Flags().Int("write-rate", 1000, "Target indexing rate (docs/sec)")
	cmd.Flags().Int("read-rate", 100, "Target search rate (queries/sec)")
	cmd.Flags().String("index", "", "Target index for writes (auto-detected if empty)")
	cmd.Flags().Int("workers", 4, "Number of concurrent workers")
	cmd.Flags().Int("burst-multiplier", 0, "Burst rate multiplier (0 = no bursting, e.g., 3 = 3x baseline during bursts)")
	cmd.Flags().Duration("duration", 0, "Run duration (0 = run until Ctrl+C)")
	cmd.Flags().String("id-prefix", "", "Prefix for written doc IDs, <prefix>-<n> (default sim-<UTC start time>)")
	cmd.Flags().Bool("auto-ids", false, "Omit _id and let the cluster auto-generate it, like a source that indexes without explicit IDs")

	// Source-generated-ID scenarios, for testing a replayer that preserves IDs the source generated
	cmd.Flags().Float64("single-write-ratio", 0, "Fraction of docs (0-1) written with single POST /<index>/_doc requests without an ID, instead of bulk")
	cmd.Flags().Float64("beats-bulk-ratio", 0, "Fraction of bulk requests (0-1) sent like Beats: create lines without _id, with a filter_path that leaves no _id in the response")
	cmd.Flags().Float64("mixed-bulk-ratio", 0, "Fraction of bulk requests (0-1) mixing index and create lines with and without _id, plus update and delete lines for due follow-ups")
	cmd.Flags().Float64("update-ratio", 0, "Fraction of cluster-generated _ids (0-1) the client received that later get an update (POST /<index>/_update/<id> or a bulk update line)")
	cmd.Flags().Float64("delete-ratio", 0, "Fraction of cluster-generated _ids (0-1) the client received that later get a delete (DELETE /<index>/_doc/<id> or a bulk delete line)")
	cmd.Flags().Duration("followup-delay", 10*time.Second, "Minimum time between a write and its update or delete, so the follow-up is captured in a later record")
	cmd.Flags().String("ground-truth", "", "Write one JSON line per request sent, with the replayer outcome it predicts, to this file (input for cluster-verify)")
	cmd.Flags().Float64("failure-ratio", 0, "Fraction of docs (0-1) written with a value that conflicts with a mapped number, date or boolean field, so the source rejects them")
	cmd.Flags().Float64("single-write-query-ratio", 0, "Fraction of single writes (0-1) with refresh, routing, op_type and (with --pipeline) pipeline query parameters")
	cmd.Flags().String("pipeline", "", "Ingest pipeline single writes may name in their query; must already exist on source and target")
	cmd.Flags().Float64("gzip-bulk-ratio", 0, "Fraction of bulk requests (0-1) with a gzip-compressed body (Content-Encoding: gzip)")
	cmd.Flags().Float64("new-connection-ratio", 0, "Fraction of requests (0-1) sent with Connection: close instead of on a reused connection")
	cmd.Flags().String("data-stream", "", "Existing data stream to also write to (single writes and bulk create lines; no updates or deletes)")
	cmd.Flags().Float64("data-stream-ratio", 0.5, "Fraction of write requests (0-1) sent to --data-stream instead of the write index")

	if err := cmd.Execute(); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

func runWorkload(cmd *cobra.Command, args []string) error {
	host, _ := cmd.Flags().GetString("host")
	auth, _ := cmd.Flags().GetString("auth")
	user, _ := cmd.Flags().GetString("user")
	pass, _ := cmd.Flags().GetString("pass")
	apikey, _ := cmd.Flags().GetString("apikey")
	certFile, _ := cmd.Flags().GetString("cert")
	keyFile, _ := cmd.Flags().GetString("key")
	caFile, _ := cmd.Flags().GetString("ca")
	insecure, _ := cmd.Flags().GetBool("insecure")

	mode, _ := cmd.Flags().GetString("mode")
	writeRate, _ := cmd.Flags().GetInt("write-rate")
	readRate, _ := cmd.Flags().GetInt("read-rate")
	index, _ := cmd.Flags().GetString("index")
	workers, _ := cmd.Flags().GetInt("workers")
	burstMultiplier, _ := cmd.Flags().GetInt("burst-multiplier")
	duration, _ := cmd.Flags().GetDuration("duration")
	idPrefix, _ := cmd.Flags().GetString("id-prefix")
	autoIDs, _ := cmd.Flags().GetBool("auto-ids")
	if autoIDs && idPrefix != "" {
		return fmt.Errorf("--auto-ids and --id-prefix are mutually exclusive")
	}
	defaultPrefix := "sim-" + time.Now().UTC().Format("20060102T150405Z")
	mixedIDPrefix := idPrefix
	if autoIDs {
		idPrefix = ""
		mixedIDPrefix = defaultPrefix
	} else if idPrefix == "" {
		idPrefix = defaultPrefix
		mixedIDPrefix = defaultPrefix
	}

	singleWriteRatio, _ := cmd.Flags().GetFloat64("single-write-ratio")
	beatsBulkRatio, _ := cmd.Flags().GetFloat64("beats-bulk-ratio")
	mixedBulkRatio, _ := cmd.Flags().GetFloat64("mixed-bulk-ratio")
	updateRatio, _ := cmd.Flags().GetFloat64("update-ratio")
	deleteRatio, _ := cmd.Flags().GetFloat64("delete-ratio")
	followupDelay, _ := cmd.Flags().GetDuration("followup-delay")
	groundTruthPath, _ := cmd.Flags().GetString("ground-truth")
	failureRatio, _ := cmd.Flags().GetFloat64("failure-ratio")
	singleWriteQueryRatio, _ := cmd.Flags().GetFloat64("single-write-query-ratio")
	pipeline, _ := cmd.Flags().GetString("pipeline")
	gzipBulkRatio, _ := cmd.Flags().GetFloat64("gzip-bulk-ratio")
	newConnectionRatio, _ := cmd.Flags().GetFloat64("new-connection-ratio")
	dataStream, _ := cmd.Flags().GetString("data-stream")
	dataStreamRatio, _ := cmd.Flags().GetFloat64("data-stream-ratio")
	for name, v := range map[string]float64{
		"--single-write-ratio": singleWriteRatio, "--beats-bulk-ratio": beatsBulkRatio, "--mixed-bulk-ratio": mixedBulkRatio,
		"--update-ratio": updateRatio, "--delete-ratio": deleteRatio, "--failure-ratio": failureRatio,
		"--single-write-query-ratio": singleWriteQueryRatio, "--gzip-bulk-ratio": gzipBulkRatio,
		"--new-connection-ratio": newConnectionRatio, "--data-stream-ratio": dataStreamRatio,
	} {
		if v < 0 || v > 1 {
			return fmt.Errorf("%s must be between 0 and 1", name)
		}
	}
	if beatsBulkRatio+mixedBulkRatio > 1 {
		return fmt.Errorf("--beats-bulk-ratio plus --mixed-bulk-ratio must not exceed 1")
	}
	if updateRatio+deleteRatio > 1 {
		return fmt.Errorf("--update-ratio plus --delete-ratio must not exceed 1")
	}
	if followupDelay < 0 {
		return fmt.Errorf("--followup-delay must not be negative")
	}
	if pipeline != "" && singleWriteQueryRatio == 0 {
		return fmt.Errorf("--pipeline needs --single-write-query-ratio")
	}

	// Build client
	cfg := discover.ClientConfig{
		Host:       host,
		Auth:       discover.AuthMethod(auth),
		Username:   user,
		Password:   pass,
		APIKey:     apikey,
		CertFile:   certFile,
		KeyFile:    keyFile,
		CAFile:             caFile,
		InsecureSkipVerify: insecure,
		MaxRetries:         1,
	}

	client, err := discover.NewClient(cfg)
	if err != nil {
		return fmt.Errorf("creating client: %w", err)
	}

	// Adjust rates based on mode
	switch mode {
	case "write-heavy":
		if !cmd.Flags().Changed("read-rate") {
			readRate = writeRate / 10
		}
	case "read-heavy":
		if !cmd.Flags().Changed("write-rate") {
			writeRate = readRate / 10
		}
	case "balanced":
		// use provided rates as-is
	default:
		return fmt.Errorf("invalid mode %q: use write-heavy, read-heavy, or balanced", mode)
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
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigCh
		fmt.Fprintf(os.Stderr, "\nStopping workload...\n")
		cancel()
	}()

	// Introspect cluster to build realistic workload
	fmt.Fprintf(os.Stderr, "Introspecting cluster...\n")
	plan, err := workload.Introspect(ctx, client, index)
	if err != nil {
		return fmt.Errorf("introspecting cluster: %w", err)
	}

	fmt.Fprintf(os.Stderr, "  Write target: %s (%d fields)\n", plan.WriteIndex, len(plan.WriteGroup.Fields))
	fmt.Fprintf(os.Stderr, "  Index groups: %d\n", len(plan.IndexGroups))
	for _, g := range plan.IndexGroups {
		fmt.Fprintf(os.Stderr, "    %s: %d indices, %d searchable fields\n", g.Prefix, len(g.Indices), len(g.SearchableFields))
	}
	fmt.Fprintf(os.Stderr, "\nStarting workload: mode=%s, write=%d docs/sec, read=%d queries/sec, workers=%d (Ctrl+C to stop)\n",
		mode, writeRate, readRate, workers)

	failureField := ""
	if failureRatio > 0 {
		failureField = workload.ConflictField(plan)
		if failureField == "" && dataStream == "" {
			return fmt.Errorf("--failure-ratio needs a top-level number, date or boolean field in the mapping of %s", plan.WriteIndex)
		}
		if failureField != "" {
			fmt.Fprintf(os.Stderr, "  Type conflicts:  %q set on %s docs\n", "sim-type-conflict", failureField)
		}
	}
	if dataStream != "" {
		if _, err := client.Get(ctx, "/_data_stream/"+dataStream); err != nil {
			return fmt.Errorf("--data-stream %s: %w", dataStream, err)
		}
	}

	var groundTruth *workload.GroundTruth
	if groundTruthPath != "" {
		groundTruth, err = workload.CreateGroundTruth(groundTruthPath, plan.WriteIndex, dataStream, time.Now())
		if err != nil {
			return err
		}
	}

	// Run the workload
	config := workload.Config{
		WriteRate:        writeRate,
		ReadRate:         readRate,
		Workers:          workers,
		BurstMultiplier:  burstMultiplier,
		IDPrefix:         idPrefix,
		Plan:             plan,
		SingleWriteRatio: singleWriteRatio,
		BeatsBulkRatio:   beatsBulkRatio,
		MixedBulkRatio:   mixedBulkRatio,
		MixedIDPrefix:    mixedIDPrefix,
		UpdateRatio:      updateRatio,
		DeleteRatio:      deleteRatio,
		FollowupDelay:    followupDelay,
		GroundTruth:      groundTruth,

		FailureRatio:          failureRatio,
		FailureField:          failureField,
		SingleWriteQueryRatio: singleWriteQueryRatio,
		Pipeline:              pipeline,
		GzipBulkRatio:         gzipBulkRatio,
		NewConnectionRatio:    newConnectionRatio,
		DataStream:            dataStream,
		DataStreamRatio:       dataStreamRatio,
	}

	stats, err := workload.Run(ctx, client, config)
	if closeErr := groundTruth.Close(); closeErr != nil {
		return fmt.Errorf("writing ground-truth log: %w", closeErr)
	}
	if err != nil && ctx.Err() == nil {
		return fmt.Errorf("workload error: %w", err)
	}

	// Print summary
	fmt.Fprintf(os.Stderr, "\n")
	fmt.Fprintf(os.Stderr, "═══════════════════════════════════════════════════════════\n")
	fmt.Fprintf(os.Stderr, "  Workload Summary\n")
	fmt.Fprintf(os.Stderr, "═══════════════════════════════════════════════════════════\n")
	fmt.Fprintf(os.Stderr, "  Duration:          %s\n", stats.Duration.Round(time.Second))
	fmt.Fprintf(os.Stderr, "  Docs Indexed:      %d (%.0f docs/sec)\n", stats.DocsIndexed, stats.ActualWriteRate)
	if autoIDs {
		fmt.Fprintf(os.Stderr, "  Doc IDs:           auto-generated by cluster\n")
	} else {
		fmt.Fprintf(os.Stderr, "  Doc IDs:           %s-1 .. %s\n", idPrefix, stats.LastID)
	}
	if singleWriteRatio > 0 {
		fmt.Fprintf(os.Stderr, "  Single Writes:     %d\n", stats.SingleWrites)
	}
	if updateRatio > 0 || deleteRatio > 0 {
		fmt.Fprintf(os.Stderr, "  Updates/Deletes:   %d / %d (%d errors, %d not sent before the run ended)\n",
			stats.Updates, stats.Deletes, stats.FollowupErrors, stats.FollowupsPending)
	}
	if failureRatio > 0 {
		fmt.Fprintf(os.Stderr, "  Type Conflicts:    %d sent, %d rejected by the source\n", stats.ConflictsSent, stats.ConflictsRejected)
	}
	fmt.Fprintf(os.Stderr, "  Queries Executed:  %d (%.0f queries/sec)\n", stats.QueriesExecuted, stats.ActualReadRate)
	fmt.Fprintf(os.Stderr, "  Write Errors:      %d\n", stats.WriteErrors)
	fmt.Fprintf(os.Stderr, "  Read Errors:       %d\n", stats.ReadErrors)
	fmt.Fprintf(os.Stderr, "  Avg Write Latency: %s\n", stats.AvgWriteLatency.Round(time.Millisecond))
	fmt.Fprintf(os.Stderr, "  Avg Read Latency:  %s\n", stats.AvgReadLatency.Round(time.Millisecond))
	if groundTruthPath != "" {
		fmt.Fprintf(os.Stderr, "  Ground Truth:      %s\n", groundTruthPath)
	}
	fmt.Fprintf(os.Stderr, "═══════════════════════════════════════════════════════════\n")

	return nil
}

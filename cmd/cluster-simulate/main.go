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
	if autoIDs {
		idPrefix = ""
	} else if idPrefix == "" {
		idPrefix = "sim-" + time.Now().UTC().Format("20060102T150405Z")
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

	// Run the workload
	config := workload.Config{
		WriteRate:       writeRate,
		ReadRate:        readRate,
		Workers:         workers,
		BurstMultiplier: burstMultiplier,
		IDPrefix:        idPrefix,
		Plan:            plan,
	}

	stats, err := workload.Run(ctx, client, config)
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
	fmt.Fprintf(os.Stderr, "  Queries Executed:  %d (%.0f queries/sec)\n", stats.QueriesExecuted, stats.ActualReadRate)
	fmt.Fprintf(os.Stderr, "  Write Errors:      %d\n", stats.WriteErrors)
	fmt.Fprintf(os.Stderr, "  Read Errors:       %d\n", stats.ReadErrors)
	fmt.Fprintf(os.Stderr, "  Avg Write Latency: %s\n", stats.AvgWriteLatency.Round(time.Millisecond))
	fmt.Fprintf(os.Stderr, "  Avg Read Latency:  %s\n", stats.AvgReadLatency.Round(time.Millisecond))
	fmt.Fprintf(os.Stderr, "═══════════════════════════════════════════════════════════\n")

	return nil
}

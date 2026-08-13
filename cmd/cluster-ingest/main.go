package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"time"

	"github.com/aiven/cluster-assess/internal/discover"
	"github.com/aiven/cluster-assess/internal/ingest"
	"github.com/spf13/cobra"
)

func main() {
	cmd := &cobra.Command{
		Use:   "cluster-ingest",
		Short: "Bulk load data into a cluster.",
		Long:  "Bulk load JSON and gzipped JSON files into a cluster with high-performance parallel workers. Supports routing, time bucketing, and field extraction via config file.",
		RunE:  runIngest,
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

	// Source: local files or URL streaming (mutually exclusive)
	cmd.Flags().String("source-pattern", "", "Glob pattern for local data files (e.g., /path/to/data/*.json.gz). With --start/--end, supports {date}, {hour}, and {hh} (zero-padded) placeholders.")
	cmd.Flags().String("url-pattern", "", "URL template with {date} and {hour} placeholders (stream mode)")
	cmd.Flags().String("start", "", "Start date YYYY-MM-DD (stream mode)")
	cmd.Flags().String("end", "", "End date YYYY-MM-DD (stream mode)")
	cmd.Flags().String("require-validation", "", "Require checksum validation of remote files: 'md5' or 'crc32c' (aborts on any missing checksum or mismatch). Only valid with --url-pattern.")

	cmd.Flags().String("config", "", "Ingest config file (JSON) for routing and transforms (required)")
	cmd.MarkFlagRequired("config")
	cmd.Flags().Int("batch-size", 5000, "Documents per bulk request")
	cmd.Flags().Int("workers", 4, "Concurrent bulk request workers")
	cmd.Flags().Duration("timeout", 0, "Maximum time to run (0 = no limit)")
	cmd.Flags().String("error-log", "", "Path to write rejected document errors (one JSON object per line)")
	cmd.Flags().Bool("disable-replicas", false, "")
	cmd.Flags().MarkHidden("disable-replicas")

	if err := cmd.Execute(); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

// validateValidationFlag checks the --require-validation value and that it is
// only used in remote (stream) mode.
func validateValidationFlag(value string, streamMode bool) error {
	if value == "" {
		return nil
	}
	if value != "md5" && value != "crc32c" {
		return fmt.Errorf("invalid --require-validation %q: only 'md5' or 'crc32c' is supported", value)
	}
	if !streamMode {
		return fmt.Errorf("--require-validation only applies to --url-pattern (remote) ingestion")
	}
	return nil
}

func runIngest(cmd *cobra.Command, args []string) error {
	host, _ := cmd.Flags().GetString("host")
	auth, _ := cmd.Flags().GetString("auth")
	user, _ := cmd.Flags().GetString("user")
	pass, _ := cmd.Flags().GetString("pass")
	apikey, _ := cmd.Flags().GetString("apikey")
	certFile, _ := cmd.Flags().GetString("cert")
	keyFile, _ := cmd.Flags().GetString("key")
	caFile, _ := cmd.Flags().GetString("ca")
	insecure, _ := cmd.Flags().GetBool("insecure")

	sourcePattern, _ := cmd.Flags().GetString("source-pattern")
	urlPattern, _ := cmd.Flags().GetString("url-pattern")
	startDate, _ := cmd.Flags().GetString("start")
	endDate, _ := cmd.Flags().GetString("end")
	requireValidation, _ := cmd.Flags().GetString("require-validation")
	configPath, _ := cmd.Flags().GetString("config")
	batchSize, _ := cmd.Flags().GetInt("batch-size")
	workers, _ := cmd.Flags().GetInt("workers")
	timeout, _ := cmd.Flags().GetDuration("timeout")
	errorLogPath, _ := cmd.Flags().GetString("error-log")
	disableReplicas, _ := cmd.Flags().GetBool("disable-replicas")

	// Validate: need one of --source-pattern or --url-pattern (mutually exclusive)
	streamMode := urlPattern != ""
	if !streamMode && sourcePattern == "" {
		return fmt.Errorf("either --source-pattern or --url-pattern is required")
	}
	if streamMode && sourcePattern != "" {
		return fmt.Errorf("--source-pattern and --url-pattern are mutually exclusive")
	}
	if streamMode && (startDate == "" || endDate == "") {
		return fmt.Errorf("--start and --end are required with --url-pattern")
	}
	// In local mode, --start/--end enable {date}/{hour}/{hh} expansion of --source-pattern.
	if !streamMode && (startDate != "") != (endDate != "") {
		return fmt.Errorf("--start and --end must be provided together")
	}
	if err := validateValidationFlag(requireValidation, streamMode); err != nil {
		return err
	}

	// Open error log if requested
	var errorLog *os.File
	if errorLogPath != "" {
		var err error
		errorLog, err = os.Create(errorLogPath)
		if err != nil {
			return fmt.Errorf("creating error log: %w", err)
		}
		defer errorLog.Close()
		fmt.Fprintf(os.Stderr, "Error log: %s\n", errorLogPath)
	}

	// Build client
	clientCfg := discover.ClientConfig{
		Host:               host,
		Auth:               discover.AuthMethod(auth),
		Username:           user,
		Password:           pass,
		APIKey:             apikey,
		CertFile:           certFile,
		KeyFile:            keyFile,
		CAFile:             caFile,
		InsecureSkipVerify: insecure,
		MaxRetries:         2,
		Timeout:            60 * time.Second,
	}

	client, err := discover.NewClient(clientCfg)
	if err != nil {
		return fmt.Errorf("creating client: %w", err)
	}

	// Load ingest config
	ingestCfg, err := ingest.LoadConfig(configPath)
	if err != nil {
		return fmt.Errorf("loading config: %w", err)
	}
	fmt.Fprintf(os.Stderr, "Config loaded: routing by %q, %d type mappings\n", ingestCfg.RouteField, len(ingestCfg.Mappings))
	fmt.Fprintf(os.Stderr, "  Index pattern: %s\n", ingestCfg.IndexPattern)
	fmt.Fprintf(os.Stderr, "  Types: %v\n", ingestCfg.IncludeTypes)

	// Context with optional timeout and SIGINT handling
	var ctx context.Context
	var cancel context.CancelFunc
	if timeout > 0 {
		ctx, cancel = context.WithTimeout(context.Background(), timeout)
	} else {
		ctx, cancel = context.WithCancel(context.Background())
	}
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt)
	go func() {
		<-sigCh
		fmt.Fprintf(os.Stderr, "\nInterrupted — finishing in-flight batches...\n")
		cancel()
	}()

	// Create index templates if configured
	if ingestCfg.Template != nil {
		fmt.Fprintf(os.Stderr, "Creating index templates (%d shards, %d replicas)...\n",
			ingestCfg.Template.Shards, ingestCfg.Template.Replicas)
		if err := ingestCfg.CreateTemplates(ctx, client); err != nil {
			return fmt.Errorf("creating templates: %w", err)
		}
	}

	// Disable replicas for faster ingestion if requested
	var originalReplicas map[string]string
	if disableReplicas {
		originalReplicas, err = ingest.DisableReplicas(ctx, client)
		if err != nil {
			fmt.Fprintf(os.Stderr, "  Warning: could not disable replicas: %v\n", err)
		} else {
			fmt.Fprintf(os.Stderr, "  Replicas disabled for faster ingestion\n")
		}
	}

	var stats *ingest.Stats

	if streamMode {
		fmt.Fprintf(os.Stderr, "Streaming from %s (%s to %s)\n", urlPattern, startDate, endDate)
		fmt.Fprintf(os.Stderr, "  Batch size: %d, Workers: %d\n\n", batchSize, workers)

		streamCfg := ingest.StreamConfig{
			URLPattern:        urlPattern,
			StartDate:         startDate,
			EndDate:           endDate,
			BatchSize:         batchSize,
			Workers:           workers,
			Ingest:            ingestCfg,
			ErrorLog:          errorLog,
			RequireValidation: requireValidation,
		}
		stats, err = ingest.RunStream(ctx, client, streamCfg)
	} else {
		fmt.Fprintf(os.Stderr, "Loading data from %s\n", sourcePattern)
		fmt.Fprintf(os.Stderr, "  Batch size: %d, Workers: %d\n\n", batchSize, workers)

		cfg := ingest.Config{
			SourcePattern: sourcePattern,
			StartDate:     startDate,
			EndDate:       endDate,
			BatchSize:     batchSize,
			Workers:       workers,
			Ingest:        ingestCfg,
			ErrorLog:      errorLog,
		}
		stats, err = ingest.Run(ctx, client, cfg)
	}

	// Restore replicas regardless of ingest outcome
	if disableReplicas && originalReplicas != nil {
		fmt.Fprintf(os.Stderr, "\n  Restoring replicas...\n")
		if restoreErr := ingest.RestoreReplicas(ctx, client, originalReplicas); restoreErr != nil {
			fmt.Fprintf(os.Stderr, "  Warning: could not restore replicas: %v\n", restoreErr)
		}
	}

	if err != nil {
		return err
	}

	fmt.Fprintf(os.Stderr, "\n")
	fmt.Fprintf(os.Stderr, "═══════════════════════════════════════════════════════════\n")
	fmt.Fprintf(os.Stderr, "  Ingest Complete\n")
	fmt.Fprintf(os.Stderr, "═══════════════════════════════════════════════════════════\n")
	fmt.Fprintf(os.Stderr, "  Duration:      %s\n", stats.Duration.Round(time.Second))
	fmt.Fprintf(os.Stderr, "  Files Read:    %d\n", stats.FilesRead)
	fmt.Fprintf(os.Stderr, "  Docs Indexed:  %d\n", stats.DocsIndexed)
	fmt.Fprintf(os.Stderr, "  Docs Skipped:  %d\n", stats.DocsSkipped)
	fmt.Fprintf(os.Stderr, "  Docs Errored:  %d\n", stats.DocsErrored)
	fmt.Fprintf(os.Stderr, "  Throughput:    %.0f docs/sec\n", stats.Rate)
	fmt.Fprintf(os.Stderr, "  Data Sent:     %.1f MB\n", float64(stats.BytesSent)/(1024*1024))
	fmt.Fprintf(os.Stderr, "═══════════════════════════════════════════════════════════\n")

	return nil
}

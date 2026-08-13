package main

import (
	"fmt"
	"math/rand"
	"net/http"
	"os"

	"github.com/aiven/cluster-assess/internal/mock"
	"github.com/spf13/cobra"
)

func main() {
	cmd := &cobra.Command{
		Use:   "cluster-mock",
		Short: "Serve a configurable mock OpenSearch/Elasticsearch cluster.",
		Long:  "Serve a configurable mock OpenSearch/Elasticsearch cluster that the discover layer can assess. Supports custom topology and indices via config file, plus optional latency and error injection.",
		RunE:  runMock,
	}

	cmd.Flags().String("listen", ":9200", "Address to listen on")
	cmd.Flags().String("config", "", "Path to a JSON cluster config (topology + indices). If empty, a default 3-node cluster is served.")
	cmd.Flags().String("distribution", "", "Override distribution: opensearch|elasticsearch")
	cmd.Flags().String("version", "", "Override reported version string")
	cmd.Flags().Float64("error-rate", 0, "Probability [0,1] of injecting a 503 on each request")
	cmd.Flags().Duration("avg-latency", 0, "Average artificial latency per request")
	cmd.Flags().Duration("latency-variance", 0, "+/- jitter applied to avg-latency")
	cmd.Flags().Int64("seed", 1, "RNG seed for deterministic latency/error injection")
	cmd.Flags().Bool("knn-circuit-breaker", false, "Report the k-NN circuit breaker as triggered in /_plugins/_knn/stats")
	cmd.Flags().Float64("bulk-rejection-rate", 0, "Fraction [0,1] of bulk items rejected with a circuit_breaking_exception (HTTP 200, per-item 429)")

	if err := cmd.Execute(); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

type buildOpts struct {
	configPath   string
	distribution string
	version      string

	knnCircuitBreaker    bool
	knnCircuitBreakerSet bool
	bulkRejectionRate    float64
	bulkRejectionRateSet bool
}

// buildCluster constructs the mock cluster from the config path (if any) and
// applies overrides. distribution/version override config when non-empty; the
// circuit-breaker overrides apply only when their flag was explicitly set, so
// an unset flag preserves the config-provided value.
func buildCluster(opts buildOpts) (*mock.Cluster, error) {
	var cluster *mock.Cluster
	if opts.configPath != "" {
		cfg, err := mock.LoadConfig(opts.configPath)
		if err != nil {
			return nil, fmt.Errorf("loading config: %w", err)
		}
		cluster = cfg.BuildCluster()
	} else {
		cluster = mock.DefaultCluster()
	}
	if opts.distribution != "" {
		cluster.Distribution = mock.Distribution(opts.distribution)
	}
	if opts.version != "" {
		cluster.Version = opts.version
	}
	if opts.knnCircuitBreakerSet {
		cluster.KNNCircuitBreakerTriggered = opts.knnCircuitBreaker
	}
	if opts.bulkRejectionRateSet {
		cluster.BulkRejectionRate = opts.bulkRejectionRate
	}
	return cluster, nil
}

func runMock(cmd *cobra.Command, args []string) error {
	listen, _ := cmd.Flags().GetString("listen")
	configPath, _ := cmd.Flags().GetString("config")
	distribution, _ := cmd.Flags().GetString("distribution")
	version, _ := cmd.Flags().GetString("version")
	errorRate, _ := cmd.Flags().GetFloat64("error-rate")
	avgLatency, _ := cmd.Flags().GetDuration("avg-latency")
	latencyVar, _ := cmd.Flags().GetDuration("latency-variance")
	seed, _ := cmd.Flags().GetInt64("seed")

	switch distribution {
	case "", string(mock.OpenSearch), string(mock.Elasticsearch):
		// ok
	default:
		return fmt.Errorf("invalid --distribution %q: must be opensearch or elasticsearch", distribution)
	}

	knnCB, _ := cmd.Flags().GetBool("knn-circuit-breaker")
	bulkRate, _ := cmd.Flags().GetFloat64("bulk-rejection-rate")

	cluster, err := buildCluster(buildOpts{
		configPath:           configPath,
		distribution:         distribution,
		version:              version,
		knnCircuitBreaker:    knnCB,
		knnCircuitBreakerSet: cmd.Flags().Changed("knn-circuit-breaker"),
		bulkRejectionRate:    bulkRate,
		bulkRejectionRateSet: cmd.Flags().Changed("bulk-rejection-rate"),
	})
	if err != nil {
		return err
	}

	var handler http.Handler = mock.NewRouter(cluster)
	rng := rand.New(rand.NewSource(seed))
	handler = mock.WithErrorInjection(handler, errorRate, rng)
	handler = mock.WithLatency(handler, avgLatency, latencyVar, rng)

	fmt.Fprintf(os.Stderr, "cluster-mock: %s %s, %d nodes, %d indices, listening on %s\n",
		cluster.Distribution, cluster.Version, len(cluster.Nodes), len(cluster.Indices), listen)

	return http.ListenAndServe(listen, handler)
}

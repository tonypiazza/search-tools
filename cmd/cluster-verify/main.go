package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/aiven/cluster-assess/internal/discover"
	"github.com/aiven/cluster-assess/internal/verify"
	"github.com/spf13/cobra"
)

// errDifferences means the clusters differ unexpectedly; other errors mean verification couldn't run.
var errDifferences = errors.New("verification failed: unexpected differences")

func main() {
	cmd := &cobra.Command{
		Use:   "cluster-verify",
		Short: "Verify a replayed index against its source.",
		Long: `Compare an index on a source and target cluster after a Migration Assistant replay has drained,
using the ground-truth log cluster-simulate --ground-truth wrote. Checks that the _ids the source
generated were preserved on the target, that updates and deletes were applied on both, and prints
the replayer counter totals the ground truth predicts.

Point --source-host at the source cluster itself, not the capture proxy.

Exit status: 0 on pass, 1 on unexpected differences, 2 if verification could not run.`,
		RunE:          runVerify,
		SilenceUsage:  true,
		SilenceErrors: true,
	}

	addClusterFlags(cmd, "source", "http://localhost:9200")
	addClusterFlags(cmd, "target", "")
	cmd.MarkFlagRequired("target-host")
	cmd.Flags().String("ground-truth", "", "Ground-truth log written by cluster-simulate --ground-truth (required)")
	cmd.MarkFlagRequired("ground-truth")
	cmd.Flags().String("index", "", "Index or data stream to compare (default: the write index named in the ground-truth log)")
	cmd.Flags().Int("allow-unpreserved", 0, "Docs allowed on the target under a different _id than on the source; set to the replayer's SOURCE_RESPONSE_UNAVAILABLE count")

	if err := cmd.Execute(); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		if errors.Is(err, errDifferences) {
			os.Exit(1)
		}
		os.Exit(2)
	}
}

func addClusterFlags(cmd *cobra.Command, side, defaultHost string) {
	f := cmd.Flags()
	f.String(side+"-host", defaultHost, "Cluster host URL for the "+side)
	f.String(side+"-auth", "basic", "Authentication method for the "+side+" (basic|apikey|cert|none)")
	f.String(side+"-user", "", "Username for basic auth to the "+side)
	f.String(side+"-pass", "", "Password for basic auth to the "+side)
	f.String(side+"-apikey", "", "API key for apikey auth to the "+side)
	f.String(side+"-cert", "", "Path to client certificate for cert auth to the "+side)
	f.String(side+"-key", "", "Path to client private key for cert auth to the "+side)
	f.String(side+"-ca", "", "Path to CA certificate for the "+side)
	f.Bool(side+"-insecure", false, "Skip TLS certificate verification for the "+side)
}

func clusterClient(cmd *cobra.Command, side string) (*discover.Client, error) {
	f := cmd.Flags()
	get := func(name string) string { v, _ := f.GetString(side + "-" + name); return v }
	insecure, _ := f.GetBool(side + "-insecure")
	client, err := discover.NewClient(discover.ClientConfig{
		Host:               get("host"),
		Auth:               discover.AuthMethod(get("auth")),
		Username:           get("user"),
		Password:           get("pass"),
		APIKey:             get("apikey"),
		CertFile:           get("cert"),
		KeyFile:            get("key"),
		CAFile:             get("ca"),
		InsecureSkipVerify: insecure,
		MaxRetries:         3,
	})
	if err != nil {
		return nil, fmt.Errorf("%s client: %w", side, err)
	}
	return client, nil
}

func runVerify(cmd *cobra.Command, args []string) error {
	path, _ := cmd.Flags().GetString("ground-truth")
	index, _ := cmd.Flags().GetString("index")
	allowUnpreserved, _ := cmd.Flags().GetInt("allow-unpreserved")

	source, err := clusterClient(cmd, "source")
	if err != nil {
		return err
	}
	target, err := clusterClient(cmd, "target")
	if err != nil {
		return err
	}

	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("opening ground truth: %w", err)
	}
	defer f.Close()
	exp, err := verify.LoadGroundTruth(f, index)
	if err != nil {
		return err
	}
	if exp.DataStream != "" && index == "" {
		fmt.Fprintf(os.Stderr, "The run also wrote to data stream %s; verify it with --index %s.\n", exp.DataStream, exp.DataStream)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	fmt.Fprintf(os.Stderr, "Comparing %s: %d written docs tracked, %d deleted, %d filter_path, %d unanswered writes...\n",
		exp.Index, len(exp.Live), len(exp.Deleted), len(exp.Filtered), len(exp.Unanswered))
	report, err := verify.Verify(ctx, exp, verify.ClientCluster{Client: source}, verify.ClientCluster{Client: target},
		verify.Options{AllowUnpreserved: allowUnpreserved})
	if err != nil {
		return err
	}
	report.Print(os.Stdout)
	if !report.Passed() {
		return errDifferences
	}
	return nil
}

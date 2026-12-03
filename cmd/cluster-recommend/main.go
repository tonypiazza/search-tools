package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/aiven/cluster-assess/internal/profile"
	"github.com/aiven/cluster-assess/internal/recommend"
	"github.com/aiven/cluster-assess/internal/report"
	"github.com/aiven/cluster-assess/internal/signing"
	"github.com/spf13/cobra"
)

func main() {
	cmd := &cobra.Command{
		Use:   "cluster-recommend",
		Short: "Generate migration recommendations from a cluster profile.",
		Long:  "Read a signed cluster profile JSON and produce Aiven for OpenSearch sizing and configuration recommendations. Supports text, JSON, and PDF output formats.",
		RunE:  runRecommend,
	}

	cmd.Flags().String("profile", "", "Path to cluster profile JSON file (required)")
	cmd.Flags().String("cloud", "", "Target Aiven cloud name (e.g., aws-us-east-1, google-europe-west1)")
	cmd.Flags().String("project", "", "Aiven project name (required for plan lookup)")
	cmd.Flags().String("token", "", "Aiven API token (or set AIVEN_TOKEN env var)")
	cmd.Flags().String("strategy", "workload", "Sizing strategy: workload (size to observed throughput) or resources (replicate source capacity)")
	cmd.Flags().Bool("explain", false, "Include Claude commentary explaining recommendations")
	cmd.Flags().Bool("json", false, "Output as JSON (default is human-readable)")
	cmd.Flags().String("pdf", "", "Output PDF report to file path")
	cmd.Flags().String("page-size", "A4", "PDF page size (A4 or letter)")
	cmd.Flags().Bool("skip-verify", false, "Skip profile signature verification (for profiles from development builds)")
	cmd.MarkFlagRequired("profile")
	cmd.MarkFlagRequired("cloud")
	cmd.MarkFlagRequired("project")

	if err := cmd.Execute(); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

func runRecommend(cmd *cobra.Command, args []string) error {
	profilePath, _ := cmd.Flags().GetString("profile")
	cloud, _ := cmd.Flags().GetString("cloud")
	project, _ := cmd.Flags().GetString("project")
	token, _ := cmd.Flags().GetString("token")
	strategy, _ := cmd.Flags().GetString("strategy")
	explain, _ := cmd.Flags().GetBool("explain")
	jsonOutput, _ := cmd.Flags().GetBool("json")
	pdfOutput, _ := cmd.Flags().GetString("pdf")
	pageSize, _ := cmd.Flags().GetString("page-size")
	skipVerify, _ := cmd.Flags().GetBool("skip-verify")

	// Validate strategy
	sizingStrategy := recommend.Strategy(strategy)
	switch sizingStrategy {
	case recommend.StrategyWorkload, recommend.StrategyResourceMatch:
		// valid
	default:
		return fmt.Errorf("invalid strategy %q: use 'workload' or 'resources'", strategy)
	}

	// Token from flag or environment
	if token == "" {
		token = os.Getenv("AIVEN_TOKEN")
	}
	if token == "" {
		return fmt.Errorf("Aiven API token required: use --token or set AIVEN_TOKEN env var")
	}

	// 1. Load profile
	var data []byte
	var err error
	if profilePath == "-" {
		fmt.Fprintf(os.Stderr, "Loading profile from stdin...\n")
		data, err = io.ReadAll(os.Stdin)
	} else {
		fmt.Fprintf(os.Stderr, "Loading profile from %s...\n", profilePath)
		data, err = os.ReadFile(profilePath)
	}
	if err != nil {
		return fmt.Errorf("reading profile: %w", err)
	}

	var signed signing.SignedProfile
	if err := json.Unmarshal(data, &signed); err != nil {
		return fmt.Errorf("parsing profile: %w", err)
	}

	// 2. Verify signature
	if !skipVerify {
		if signed.Integrity.KeyID == signing.DevKeyID {
			return fmt.Errorf("profile was produced by a development build of cluster-assess and its signature cannot be verified; use --skip-verify")
		}
		pubKey := signing.GetPublicKey(signed.Integrity.KeyID)
		if pubKey == nil {
			fmt.Fprintf(os.Stderr, "Warning: unknown key_id %q — cannot verify signature\n", signed.Integrity.KeyID)
			fmt.Fprintf(os.Stderr, "  Use --skip-verify to proceed without verification\n")
			return fmt.Errorf("unknown signing key; use --skip-verify for development profiles")
		}
		if err := signing.VerifyWithTimestamp(&signed, pubKey, 30*24*time.Hour); err != nil {
			return fmt.Errorf("%w (the profile was modified after signing, or was produced by a cluster-assess build without an embedded signing key, which older builds labelled %q; use --skip-verify for those)", err, signing.KeyID)
		}
		fmt.Fprintf(os.Stderr, "Signature verified (signed at %s)\n", signed.Integrity.SignedAt)
	} else {
		fmt.Fprintf(os.Stderr, "Skipping signature verification\n")
	}

	// 3. Parse the profile payload
	var clusterProfile profile.ClusterProfile
	if err := json.Unmarshal(signed.Profile, &clusterProfile); err != nil {
		return fmt.Errorf("parsing profile payload: %w", err)
	}
	profile.CountILMPolicyUsage(&clusterProfile)

	fmt.Fprintf(os.Stderr, "Profile: %s v%s (%d nodes, %d indices)\n",
		clusterProfile.Source.ClusterName,
		clusterProfile.Source.Version,
		clusterProfile.Nodes.Total,
		clusterProfile.Indices.TotalCount)

	// 4. Fetch available plans from Aiven API
	fmt.Fprintf(os.Stderr, "Fetching plans for project %q in cloud %q...\n", project, cloud)

	aivenClient, err := recommend.NewAivenClient(recommend.AivenClientConfig{Token: token})
	if err != nil {
		return fmt.Errorf("creating Aiven client: %w", err)
	}

	ctx := context.Background()
	plans, err := aivenClient.FetchPlans(ctx, project, cloud)
	if err != nil {
		return fmt.Errorf("fetching plans: %w", err)
	}

	fmt.Fprintf(os.Stderr, "  Found %d available plans\n", len(plans))

	// 5. Generate recommendation
	fmt.Fprintf(os.Stderr, "Generating recommendation (strategy: %s)...\n", sizingStrategy)
	rec, err := recommend.Generate(&clusterProfile, cloud, "", plans, sizingStrategy)
	if err != nil {
		return fmt.Errorf("generating recommendation: %w", err)
	}

	// 6. Optional Claude explanation
	if explain {
		fmt.Fprintf(os.Stderr, "Generating explanation...\n")
		// TODO: integrate with Claude API for commentary
		rec.Explanation = "Claude explanation not yet implemented. Use --explain once the Claude API integration is complete."
	}

	// 7. Output
	if pdfOutput != "" {
		meta := report.PDFMetadata{
			ClusterUUID:    clusterProfile.Source.ClusterUUID,
			GeneratedAt:    clusterProfile.GeneratedAt,
			ProfileVersion: clusterProfile.Version,
			PageSize:       pageSize,
			SourceType:     clusterProfile.Source.Type,
			Distribution:   clusterProfile.Source.Distribution,
			SourceVersion:  clusterProfile.Source.Version,
			ClusterName:    clusterProfile.Source.ClusterName,
			Environment:    clusterProfile.Source.Environment.Inferred,
		}
		if err := report.FormatPDF(rec, pdfOutput, meta); err != nil {
			return fmt.Errorf("generating PDF: %w", err)
		}
		fmt.Fprintf(os.Stderr, "PDF report written to %s\n", pdfOutput)
	} else if jsonOutput {
		out, err := report.FormatJSON(rec)
		if err != nil {
			return fmt.Errorf("formatting JSON: %w", err)
		}
		fmt.Println(string(out))
	} else {
		fmt.Print(report.FormatHuman(rec))
	}

	return nil
}

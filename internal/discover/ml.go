package discover

import (
	"context"
	"strings"

	"github.com/aiven/cluster-assess/internal/profile"
)

// CollectMLWorkloads gathers machine learning workload information from the cluster.
// Errors are non-fatal; partial data is returned on failure.
func CollectMLWorkloads(ctx context.Context, client *Client, dist Distribution) (*profile.MLWorkloads, error) {
	ml := &profile.MLWorkloads{}

	if dist == DistributionOpenSearch {
		collectOpenSearchML(ctx, client, ml)
	} else {
		collectElasticsearchML(ctx, client, ml)
	}

	// Compute summary
	ml.Summary = computeMLSummary(ml)

	return ml, nil
}

func collectElasticsearchML(ctx context.Context, client *Client, ml *profile.MLWorkloads) {
	// Anomaly detectors
	var adResp struct {
		Count int `json:"count"`
		Jobs  []struct {
			JobID          string `json:"job_id"`
			State          string `json:"state"`
			ModelSizeStats struct {
				ModelBytes int64 `json:"model_bytes"`
			} `json:"model_size_stats"`
		} `json:"jobs"`
	}
	if err := client.GetJSON(ctx, "/_ml/anomaly_detectors", &adResp); err == nil {
		for _, job := range adResp.Jobs {
			ml.AnomalyDetectors = append(ml.AnomalyDetectors, profile.MLAnomalyDetector{
				JobID:      job.JobID,
				State:      job.State,
				ModelBytes: job.ModelSizeStats.ModelBytes,
			})
		}
	}

	// Trained models
	var tmResp struct {
		Count                int `json:"count"`
		TrainedModelConfigs []struct {
			ModelID        string `json:"model_id"`
			ModelType      string `json:"model_type"`
			ModelSizeBytes int64  `json:"model_size_bytes"`
		} `json:"trained_model_configs"`
	}
	if err := client.GetJSON(ctx, "/_ml/trained_models", &tmResp); err == nil {
		for _, model := range tmResp.TrainedModelConfigs {
			ml.TrainedModels = append(ml.TrainedModels, profile.MLTrainedModel{
				ModelID:   model.ModelID,
				ModelType: model.ModelType,
				ModelSize: model.ModelSizeBytes,
			})
		}
	}

	// Data frame analytics
	var dfResp struct {
		Count              int `json:"count"`
		DataFrameAnalytics []struct {
			ID       string                 `json:"id"`
			Analysis map[string]interface{} `json:"analysis"`
			State    string                 `json:"state"`
		} `json:"data_frame_analytics"`
	}
	if err := client.GetJSON(ctx, "/_ml/data_frame/analytics", &dfResp); err == nil {
		for _, job := range dfResp.DataFrameAnalytics {
			analysisType := ""
			for key := range job.Analysis {
				analysisType = key
				break
			}
			ml.DataFrameAnalytics = append(ml.DataFrameAnalytics, profile.MLDataFrameJob{
				ID:           job.ID,
				AnalysisType: analysisType,
				State:        job.State,
			})
		}
	}
}

func collectOpenSearchML(ctx context.Context, client *Client, ml *profile.MLWorkloads) {
	// Models
	var modelsResp struct {
		Hits struct {
			Hits []struct {
				Source struct {
					Name                    string `json:"name"`
					ModelFormat              string `json:"model_format"`
					ModelContentSizeInBytes int64  `json:"model_content_size_in_bytes"`
				} `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}
	body := strings.NewReader(`{"query":{"match_all":{}},"size":100}`)
	if err := client.PostJSON(ctx, "/_plugins/_ml/models/_search", body, &modelsResp); err == nil {
		for _, hit := range modelsResp.Hits.Hits {
			ml.TrainedModels = append(ml.TrainedModels, profile.MLTrainedModel{
				ModelID:   hit.Source.Name,
				ModelType: hit.Source.ModelFormat,
				ModelSize: hit.Source.ModelContentSizeInBytes,
			})
		}
	}

	// Anomaly detectors
	var adResp struct {
		Hits struct {
			Hits []struct {
				ID     string `json:"_id"`
				Source struct {
					Name  string `json:"name"`
					State string `json:"state"`
				} `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}
	body = strings.NewReader(`{"query":{"match_all":{}},"size":100}`)
	if err := client.PostJSON(ctx, "/_plugins/_anomaly_detection/detectors/_search", body, &adResp); err == nil {
		for _, hit := range adResp.Hits.Hits {
			ml.AnomalyDetectors = append(ml.AnomalyDetectors, profile.MLAnomalyDetector{
				JobID: hit.ID,
				State: hit.Source.State,
			})
		}
	}

	// Connectors
	var connResp struct {
		Hits struct {
			Hits []struct {
				Source struct {
					Name     string `json:"name"`
					Protocol string `json:"protocol"`
				} `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}
	body = strings.NewReader(`{"query":{"match_all":{}},"size":100}`)
	if err := client.PostJSON(ctx, "/_plugins/_ml/connectors/_search", body, &connResp); err == nil {
		for _, hit := range connResp.Hits.Hits {
			ml.Connectors = append(ml.Connectors, profile.MLConnector{
				Name:     hit.Source.Name,
				Protocol: hit.Source.Protocol,
			})
		}
	}
}

func computeMLSummary(ml *profile.MLWorkloads) profile.MLSummary {
	summary := profile.MLSummary{
		AnomalyDetectorCount: len(ml.AnomalyDetectors),
		TrainedModelCount:    len(ml.TrainedModels),
		DataFrameJobCount:    len(ml.DataFrameAnalytics),
		ConnectorCount:       len(ml.Connectors),
	}

	for _, ad := range ml.AnomalyDetectors {
		summary.TotalModelSizeBytes += ad.ModelBytes
		if ad.State == "opened" || ad.State == "RUNNING" {
			summary.HasActiveJobs = true
		}
	}

	for _, tm := range ml.TrainedModels {
		summary.TotalModelSizeBytes += tm.ModelSize
	}

	return summary
}

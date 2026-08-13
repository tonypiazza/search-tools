package discover

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"github.com/aiven/cluster-assess/internal/profile"
)

// SamplingConfig controls document sampling behavior.
type SamplingConfig struct {
	Percent float64 // Percentage of docs to sample per shard (default 1)
	MaxDocs int     // Maximum docs to sample per shard (default 1000)
}

// CollectSampling performs per-shard document sampling for an index.
func CollectSampling(ctx context.Context, client *Client, indexName string, shardCount int, docCount int64, cfg SamplingConfig) (profile.Sampling, error) {
	if cfg.Percent <= 0 {
		cfg.Percent = 1
	}
	if cfg.MaxDocs <= 0 {
		cfg.MaxDocs = 1000
	}

	sampling := profile.Sampling{}

	for shard := 0; shard < shardCount; shard++ {
		shardDocs := docCount / int64(shardCount) // approximate
		sampleSize := int(math.Min(
			float64(shardDocs)*cfg.Percent/100,
			float64(cfg.MaxDocs),
		))
		if sampleSize < 1 {
			sampleSize = 1
		}

		shardSampling, err := sampleShard(ctx, client, indexName, shard, sampleSize)
		if err != nil {
			// Best effort — skip shards that fail
			continue
		}
		sampling.Shards = append(sampling.Shards, *shardSampling)
	}

	return sampling, nil
}

func sampleShard(ctx context.Context, client *Client, indexName string, shardID, size int) (*profile.ShardSampling, error) {
	// Use random_score for uniform sampling, with preference for specific shard
	query := map[string]interface{}{
		"size": size,
		"query": map[string]interface{}{
			"function_score": map[string]interface{}{
				"query":     map[string]interface{}{"match_all": map[string]interface{}{}},
				"random_score": map[string]interface{}{},
			},
		},
	}

	body, err := json.Marshal(query)
	if err != nil {
		return nil, err
	}

	path := fmt.Sprintf("/%s/_search?preference=_shards:%d", indexName, shardID)

	var searchResp struct {
		Hits struct {
			Hits []struct {
				Source json.RawMessage `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}

	if err := client.PostJSON(ctx, path, bytes.NewReader(body), &searchResp); err != nil {
		return nil, err
	}

	if len(searchResp.Hits.Hits) == 0 {
		return nil, fmt.Errorf("no documents sampled from shard %d", shardID)
	}

	// Analyze sampled documents
	var docSizes []int64
	fieldCounts := make(map[string]int) // field path -> count of docs containing it
	var maxNesting int
	var totalNesting int
	var maxArrayLen int
	var totalArrayLen int
	var arrayCount int
	fieldByteSizes := make(map[string][]int) // field path -> byte sizes

	totalFields := 0

	for _, hit := range searchResp.Hits.Hits {
		docSizes = append(docSizes, int64(len(hit.Source)))

		var doc map[string]interface{}
		if err := json.Unmarshal(hit.Source, &doc); err != nil {
			continue
		}

		fields := countFields(doc, "", fieldCounts, fieldByteSizes, 0, &maxNesting, &maxArrayLen, &totalArrayLen, &arrayCount)
		totalFields += fields
		depth := measureDepth(doc, 0)
		totalNesting += depth
	}

	numDocs := len(searchResp.Hits.Hits)

	// Compute size distribution
	sort.Slice(docSizes, func(i, j int) bool { return docSizes[i] < docSizes[j] })
	sizeDistrib := computeSizeDistribution(docSizes)

	// Field density
	avgDensity := 0.0
	minDensity := 1.0
	uniqueFieldCount := len(fieldCounts)
	if uniqueFieldCount > 0 {
		for _, count := range fieldCounts {
			density := float64(count) / float64(numDocs)
			if density < minDensity {
				minDensity = density
			}
		}
		avgDensity = float64(totalFields) / float64(numDocs) / float64(uniqueFieldCount)
	}

	// Sparsity
	absentFields := 0
	for _, count := range fieldCounts {
		if float64(count)/float64(numDocs) < 0.5 {
			absentFields++
		}
	}
	sparsityRatio := 0.0
	if uniqueFieldCount > 0 {
		sparsityRatio = float64(absentFields) / float64(uniqueFieldCount)
	}

	// Field value sizes
	var fieldValueSizes []profile.FieldValueSize
	for path, sizes := range fieldByteSizes {
		if len(sizes) > 0 {
			total := 0
			for _, s := range sizes {
				total += s
			}
			fieldValueSizes = append(fieldValueSizes, profile.FieldValueSize{
				Path:     path,
				AvgBytes: float64(total) / float64(len(sizes)),
			})
		}
	}

	avgArrayLen := 0.0
	if arrayCount > 0 {
		avgArrayLen = float64(totalArrayLen) / float64(arrayCount)
	}

	return &profile.ShardSampling{
		ShardID:      shardID,
		DocsSampled:  numDocs,
		DocSizeBytes: sizeDistrib,
		FieldDensity: profile.FieldDensity{
			Avg: avgDensity,
			Min: minDensity,
		},
		Sparsity: profile.Sparsity{
			TotalFields:            uniqueFieldCount,
			FrequentlyAbsentFields: absentFields,
			FrequentlyAbsentRatio:  sparsityRatio,
		},
		NestingDepth: profile.NestingDepth{
			Max: maxNesting,
			Avg: float64(totalNesting) / float64(numDocs),
		},
		ArrayLengths: profile.ArrayLengths{
			Max: maxArrayLen,
			Avg: avgArrayLen,
		},
		FieldValueSizes: fieldValueSizes,
	}, nil
}

func countFields(obj map[string]interface{}, prefix string, fieldCounts map[string]int, fieldBytes map[string][]int, depth int, maxNesting *int, maxArrayLen *int, totalArrayLen *int, arrayCount *int) int {
	count := 0
	for key, val := range obj {
		path := key
		if prefix != "" {
			path = prefix + "." + key
		}
		count++
		fieldCounts[path]++

		switch v := val.(type) {
		case map[string]interface{}:
			if depth+1 > *maxNesting {
				*maxNesting = depth + 1
			}
			count += countFields(v, path, fieldCounts, fieldBytes, depth+1, maxNesting, maxArrayLen, totalArrayLen, arrayCount)
		case []interface{}:
			arrLen := len(v)
			if arrLen > *maxArrayLen {
				*maxArrayLen = arrLen
			}
			*totalArrayLen += arrLen
			*arrayCount++
		case string:
			fieldBytes[path] = append(fieldBytes[path], len(v))
		default:
			raw, _ := json.Marshal(v)
			fieldBytes[path] = append(fieldBytes[path], len(raw))
		}
	}
	return count
}

func measureDepth(obj map[string]interface{}, current int) int {
	max := current
	for _, val := range obj {
		if nested, ok := val.(map[string]interface{}); ok {
			d := measureDepth(nested, current+1)
			if d > max {
				max = d
			}
		}
	}
	return max
}

func computeSizeDistribution(sizes []int64) profile.SizeDistribution {
	if len(sizes) == 0 {
		return profile.SizeDistribution{}
	}

	var sum int64
	for _, s := range sizes {
		sum += s
	}

	return profile.SizeDistribution{
		Min: sizes[0],
		Max: sizes[len(sizes)-1],
		Avg: float64(sum) / float64(len(sizes)),
		P50: float64(percentile(sizes, 50)),
		P95: float64(percentile(sizes, 95)),
	}
}

func percentile(sorted []int64, p int) int64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(float64(p)/100*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}


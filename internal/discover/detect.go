package discover

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// ClusterType indicates the source cluster type.
type ClusterType string

const (
	ClusterTypeSelfManaged           ClusterType = "self-managed"
	ClusterTypeElasticCloud          ClusterType = "elastic-cloud"
	ClusterTypeOpenSearchSelfManaged ClusterType = "opensearch-self-managed"
	ClusterTypeOpenSearchAWSManaged  ClusterType = "opensearch-aws-managed"
	ClusterTypeOpenSearchAiven       ClusterType = "opensearch-aiven"
)

// Distribution indicates the software distribution.
type Distribution string

const (
	DistributionElasticsearch Distribution = "elasticsearch"
	DistributionOpenSearch    Distribution = "opensearch"
)

// Environment indicates the cloud provider or on-prem.
type Environment string

const (
	EnvAWS    Environment = "aws"
	EnvGCP    Environment = "gcp"
	EnvAzure  Environment = "azure"
	EnvAiven  Environment = "aiven"
	EnvOnPrem Environment = "on-prem"
)

// DetectionResult holds the results of cluster type and environment detection.
type DetectionResult struct {
	ClusterType  ClusterType
	Distribution Distribution
	Environment  Environment
	Confidence   string // "high", "medium", "low"
}

// RootResponse represents the fields we care about from the "/" endpoint.
type RootResponse struct {
	Version struct {
		Number       string `json:"number"`
		Distribution string `json:"distribution"` // "opensearch" if OS; absent for ES
	} `json:"version"`
}

// DetectCluster determines the cluster type, distribution, and environment.
// If ipInfoToken is provided, uses ipinfo.io for more reliable cloud detection.
func DetectCluster(ctx context.Context, client *Client, nodes []NodeInfo, explicitEnv string, ipInfoToken ...string) (*DetectionResult, error) {
	result := &DetectionResult{
		ClusterType:  ClusterTypeSelfManaged,
		Distribution: DistributionElasticsearch,
		Environment:  EnvOnPrem,
		Confidence:   "medium",
	}

	// Use explicit environment if provided
	if explicitEnv != "" {
		result.Environment = Environment(explicitEnv)
		result.Confidence = "high"
	} else {
		// Try ipinfo.io lookup first (if token provided)
		// Use node IPs first; if private, try the host IP from the client connection
		token := ""
		if len(ipInfoToken) > 0 {
			token = ipInfoToken[0]
		}
		if token != "" {
			detected := false
			// Try each node's IP
			for _, node := range nodes {
				if node.IP != "" && !isPrivateIP(node.IP) {
					if env, _ := LookupIPInfo(node.IP, token); env != "" {
						result.Environment = env
						result.Confidence = "high"
						detected = true
						break
					}
				}
			}
			// If all node IPs are private, try the client's target host
			if !detected && client != nil {
				hostIP := extractHostIP(client.baseURL)
				if hostIP != "" && !isPrivateIP(hostIP) {
					if env, _ := LookupIPInfo(hostIP, token); env != "" {
						result.Environment = env
						result.Confidence = "high"
						detected = true
					}
				}
			}
			_ = detected
		}

		// Fall back to hostname-based detection
		if result.Environment == EnvOnPrem && result.Confidence != "high" {
			result.Environment = detectEnvironment(nodes)
		}
	}

	// Detect distribution from root endpoint
	if client != nil {
		var root RootResponse
		if err := client.GetJSON(ctx, "/", &root); err == nil {
			if root.Version.Distribution == "opensearch" {
				result.Distribution = DistributionOpenSearch
				result.ClusterType = ClusterTypeOpenSearchSelfManaged

				// Check for Aiven-managed OpenSearch
				if isAivenManaged(nodes) {
					result.ClusterType = ClusterTypeOpenSearchAiven
					result.Confidence = "high"
				} else if isAWSManagedOpenSearch(nodes) {
					// Check for AWS Managed OpenSearch
					result.ClusterType = ClusterTypeOpenSearchAWSManaged
					result.Confidence = "high"
				}
			} else {
				// Elasticsearch — check for Elastic Cloud
				if isElasticCloud(ctx, client, nodes) {
					result.ClusterType = ClusterTypeElasticCloud
					result.Confidence = "high"
				}
			}
		}
	}

	return result, nil
}

func isAivenManaged(nodes []NodeInfo) bool {
	for _, node := range nodes {
		host := strings.ToLower(node.Host)
		if strings.Contains(host, ".aiven.local") || strings.Contains(host, ".aivencloud.com") {
			return true
		}
	}
	return false
}

func isAWSManagedOpenSearch(nodes []NodeInfo) bool {
	for _, node := range nodes {
		// AWS Managed OpenSearch uses specific node attributes
		if _, ok := node.Attributes["aws_availability_zone"]; ok {
			return true
		}
		// AWS managed nodes typically have .es.amazonaws.com or .aos.* hostnames
		host := strings.ToLower(node.Host)
		if strings.Contains(host, "amazonaws.com") || strings.Contains(host, ".es.") || strings.Contains(host, ".aos.") {
			return true
		}
	}
	return false
}

func isElasticCloud(_ context.Context, client *Client, nodes []NodeInfo) bool {
	// Check node attributes for Elastic Cloud-specific indicators
	// Elastic Cloud sets region + availability_zone + data attributes together
	for _, node := range nodes {
		if _, ok := node.Attributes["region"]; ok {
			if _, ok2 := node.Attributes["availability_zone"]; ok2 {
				if _, ok3 := node.Attributes["data"]; ok3 {
					return true
				}
			}
		}
	}

	// Try the _license API — Elastic Cloud typically has enterprise license
	var license struct {
		License struct {
			Type string `json:"type"`
		} `json:"license"`
	}
	if err := client.GetJSON(context.Background(), "/_license", &license); err == nil {
		if license.License.Type == "enterprise" {
			return true
		}
	}

	return false
}

// IPInfoResponse represents the response from the ipinfo.io lite API.
type IPInfoResponse struct {
	IP            string `json:"ip"`
	ASN           string `json:"asn"`
	ASName        string `json:"as_name"`
	ASDomain      string `json:"as_domain"`
	CountryCode   string `json:"country_code"`
	Country       string `json:"country"`
	ContinentCode string `json:"continent_code"`
	Continent     string `json:"continent"`
}

// LookupIPInfo queries the ipinfo.io API to identify cloud provider from an IP address.
// Returns the detected environment or empty string if lookup fails/inconclusive.
func LookupIPInfo(ip, token string) (Environment, *IPInfoResponse) {
	if token == "" || ip == "" {
		return "", nil
	}

	client := &http.Client{Timeout: 5 * time.Second}
	url := fmt.Sprintf("https://api.ipinfo.io/lite/%s?token=%s", ip, token)

	resp, err := client.Get(url)
	if err != nil {
		return "", nil
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		return "", nil
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", nil
	}

	var info IPInfoResponse
	if err := json.Unmarshal(body, &info); err != nil {
		return "", nil
	}

	// Map AS name to environment
	asName := strings.ToLower(info.ASName)
	switch {
	case strings.Contains(asName, "google"):
		return EnvGCP, &info
	case strings.Contains(asName, "amazon"):
		return EnvAWS, &info
	case strings.Contains(asName, "microsoft"):
		return EnvAzure, &info
	}

	return "", &info
}

func isPrivateIP(ip string) bool {
	return strings.HasPrefix(ip, "10.") ||
		strings.HasPrefix(ip, "172.16.") || strings.HasPrefix(ip, "172.17.") ||
		strings.HasPrefix(ip, "172.18.") || strings.HasPrefix(ip, "172.19.") ||
		strings.HasPrefix(ip, "172.2") || strings.HasPrefix(ip, "172.3") ||
		strings.HasPrefix(ip, "192.168.") ||
		strings.HasPrefix(ip, "127.") ||
		strings.HasPrefix(ip, "fd") || strings.HasPrefix(ip, "fe80")
}

func extractHostIP(baseURL string) string {
	// Extract host from URL like "http://203.0.113.10:9200"
	url := baseURL
	url = strings.TrimPrefix(url, "http://")
	url = strings.TrimPrefix(url, "https://")
	// Remove port
	if idx := strings.LastIndex(url, ":"); idx > 0 {
		url = url[:idx]
	}
	// Only return if it looks like an IP (not a hostname)
	if len(url) > 0 && url[0] >= '0' && url[0] <= '9' {
		return url
	}
	return ""
}

func detectEnvironment(nodes []NodeInfo) Environment {
	for _, node := range nodes {
		host := strings.ToLower(node.Host)
		if strings.Contains(host, ".aiven.local") || strings.Contains(host, ".aivencloud.com") {
			return EnvAiven
		}
	}

	for _, node := range nodes {
		host := strings.ToLower(node.Host)

		// AWS indicators
		if strings.Contains(host, "ec2") || strings.Contains(host, "amazonaws") ||
			strings.Contains(host, "compute.internal") {
			return EnvAWS
		}

		// GCP indicators
		if strings.Contains(host, "google") || strings.Contains(host, "googleusercontent") ||
			strings.HasSuffix(host, ".internal") && strings.Contains(host, "c.") {
			return EnvGCP
		}

		// Azure indicators
		if strings.Contains(host, "azure") || strings.Contains(host, "cloudapp") ||
			strings.Contains(host, "internal.cloudapp.net") {
			return EnvAzure
		}

		// Check node attributes for zone information
		if az, ok := node.Attributes["availability_zone"]; ok {
			azLower := strings.ToLower(az)
			if strings.HasPrefix(azLower, "us-") || strings.HasPrefix(azLower, "eu-") ||
				strings.HasPrefix(azLower, "ap-") {
				if len(azLower) > 0 && azLower[len(azLower)-1] >= 'a' && azLower[len(azLower)-1] <= 'f' {
					return EnvAWS
				}
			}
			if strings.Contains(azLower, "europe-") || strings.Contains(azLower, "us-central") ||
				strings.Contains(azLower, "us-east") {
				parts := strings.Split(azLower, "-")
				if len(parts) >= 3 {
					return EnvGCP
				}
			}
		}

		// AWS managed OpenSearch zone attribute
		if _, ok := node.Attributes["aws_availability_zone"]; ok {
			return EnvAWS
		}
	}

	return EnvOnPrem
}

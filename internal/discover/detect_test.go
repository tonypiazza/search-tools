package discover

import (
	"testing"
)

func TestDetectEnvironment_AWS(t *testing.T) {
	nodes := []NodeInfo{
		{Host: "ip-10-0-1-42.ec2.internal"},
	}
	env := detectEnvironment(nodes)
	if env != EnvAWS {
		t.Errorf("expected aws, got %s", env)
	}
}

func TestDetectEnvironment_GCP(t *testing.T) {
	nodes := []NodeInfo{
		{Host: "es-node-1.c.my-project.internal"},
	}
	env := detectEnvironment(nodes)
	if env != EnvGCP {
		t.Errorf("expected gcp, got %s", env)
	}
}

func TestDetectEnvironment_Azure(t *testing.T) {
	nodes := []NodeInfo{
		{Host: "es-node.internal.cloudapp.net"},
	}
	env := detectEnvironment(nodes)
	if env != EnvAzure {
		t.Errorf("expected azure, got %s", env)
	}
}

func TestDetectEnvironment_OnPrem(t *testing.T) {
	nodes := []NodeInfo{
		{Host: "192.168.1.10"},
	}
	env := detectEnvironment(nodes)
	if env != EnvOnPrem {
		t.Errorf("expected on-prem, got %s", env)
	}
}

func TestDetectEnvironment_AWSFromZoneAttribute(t *testing.T) {
	nodes := []NodeInfo{
		{
			Host:       "10.0.1.5",
			Attributes: map[string]string{"availability_zone": "us-east-1a"},
		},
	}
	env := detectEnvironment(nodes)
	if env != EnvAWS {
		t.Errorf("expected aws from AZ attribute, got %s", env)
	}
}

func TestDetectEnvironment_GCPFromZoneAttribute(t *testing.T) {
	nodes := []NodeInfo{
		{
			Host:       "10.0.1.5",
			Attributes: map[string]string{"availability_zone": "europe-west1-b"},
		},
	}
	env := detectEnvironment(nodes)
	if env != EnvGCP {
		t.Errorf("expected gcp from zone attribute, got %s", env)
	}
}

func TestDetectEnvironment_AWSManagedOpenSearch(t *testing.T) {
	nodes := []NodeInfo{
		{
			Host:       "10.0.1.5",
			Attributes: map[string]string{"aws_availability_zone": "us-east-1a"},
		},
	}
	env := detectEnvironment(nodes)
	if env != EnvAWS {
		t.Errorf("expected aws for AWS managed OpenSearch, got %s", env)
	}
}

func TestIsAWSManagedOpenSearch(t *testing.T) {
	tests := []struct {
		name  string
		nodes []NodeInfo
		want  bool
	}{
		{
			"aws attribute",
			[]NodeInfo{{Attributes: map[string]string{"aws_availability_zone": "us-east-1a"}}},
			true,
		},
		{
			"amazonaws hostname",
			[]NodeInfo{{Host: "vpc-my-domain.us-east-1.es.amazonaws.com"}},
			true,
		},
		{
			"not aws",
			[]NodeInfo{{Host: "10.0.0.1", Attributes: map[string]string{}}},
			false,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := isAWSManagedOpenSearch(tc.nodes)
			if got != tc.want {
				t.Errorf("isAWSManagedOpenSearch() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestDetectCluster_ExplicitEnvOverrides(t *testing.T) {
	nodes := []NodeInfo{
		{Host: "ip-10-0-1-42.ec2.internal"},
	}
	result, err := DetectCluster(nil, nil, nodes, "azure")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.Environment != EnvAzure {
		t.Errorf("expected explicit azure to override, got %s", result.Environment)
	}
	if result.Confidence != "high" {
		t.Errorf("expected high confidence for explicit env, got %s", result.Confidence)
	}
}

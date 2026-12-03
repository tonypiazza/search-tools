package profile

import "testing"

func TestKeyedHash(t *testing.T) {
	result := keyedHash("my-uuid", "production")
	if len(result) != 12 {
		t.Errorf("expected 12 chars, got %d: %s", len(result), result)
	}
	// Deterministic
	if keyedHash("my-uuid", "production") != result {
		t.Error("hash is not deterministic")
	}
	// Different inputs produce different outputs
	if keyedHash("my-uuid", "staging") == result {
		t.Error("different inputs produced same hash")
	}
	// Different keys produce different outputs
	if keyedHash("other-uuid", "production") == result {
		t.Error("different keys should produce different hash")
	}
}

func TestKeyedHash_Empty(t *testing.T) {
	if keyedHash("key", "") != "" {
		t.Error("empty input should return empty string")
	}
}

func TestHashFieldPath(t *testing.T) {
	result := hashFieldPath("my-uuid", "host.name")
	dots := 0
	for _, c := range result {
		if c == '.' {
			dots++
		}
	}
	if dots != 1 {
		t.Errorf("expected 1 dot in hashed path, got %d: %s", dots, result)
	}

	// Each segment is 12 chars
	if len(result) != 25 { // 12 + 1 + 12
		t.Errorf("expected 25 chars (12.12), got %d: %s", len(result), result)
	}
}

func TestHashFieldPath_Deep(t *testing.T) {
	result := hashFieldPath("key", "a.b.c.d")
	dots := 0
	for _, c := range result {
		if c == '.' {
			dots++
		}
	}
	if dots != 3 {
		t.Errorf("expected 3 dots preserved, got %d", dots)
	}
}

func TestAnonymize(t *testing.T) {
	p := &ClusterProfile{
		Source: Source{
			ClusterName: "production",
			ClusterUUID: "test-uuid-123",
		},
		Indices: Indices{
			Items: []Index{
				{
					Name: "logs-2026.05.01",
					Mapping: IndexMapping{
						Fields: []MappingField{
							{Path: "host.name", Type: "keyword"},
							{Path: "message", Type: "text", Fields: map[string]string{"raw": "keyword"}},
						},
					},
					Settings: IndexSettings{ILMPolicy: "hot-warm-delete"},
				},
			},
		},
		Templates: Templates{
			IndexTemplates: []IndexTemplate{
				{Name: "logs-template", IndexPatterns: []string{"logs-*"}, ComposedOf: []string{"logs-mappings"}},
			},
			ComponentTemplates: []ComponentTemplate{
				{Name: "logs-mappings", UsedBy: []string{"logs-template"}},
			},
		},
		ILMPolicies:     []ILMPolicy{{Name: "hot-warm-delete"}},
		IngestPipelines: []IngestPipeline{{Name: "geoip-enrich"}},
	}

	anonMap := Anonymize(p)

	// Cluster name should be hashed
	if p.Source.ClusterName == "production" {
		t.Error("cluster name was not anonymized")
	}
	if len(p.Source.ClusterName) != 12 {
		t.Errorf("expected 12-char hash, got %d: %s", len(p.Source.ClusterName), p.Source.ClusterName)
	}

	// Mapping should contain the original
	if anonMap.ClusterName != "production" {
		t.Errorf("expected mapping to contain original cluster name, got %s", anonMap.ClusterName)
	}

	// Index name
	if p.Indices.Items[0].Name == "logs-2026.05.01" {
		t.Error("index name was not anonymized")
	}
	if anonMap.Indices[p.Indices.Items[0].Name] != "logs-2026.05.01" {
		t.Error("index mapping is incorrect")
	}

	// Field path structure preserved
	idx := p.Indices.Items[0]
	hostField := idx.Mapping.Fields[0]
	if hostField.Path == "host.name" {
		t.Error("field path was not anonymized")
	}
	if hostField.Type != "keyword" {
		t.Errorf("field type was changed: %s", hostField.Type)
	}

	// Multi-field keys hashed
	msgField := idx.Mapping.Fields[1]
	if _, ok := msgField.Fields["raw"]; ok {
		t.Error("multi-field key 'raw' was not anonymized")
	}
	if len(msgField.Fields) != 1 {
		t.Errorf("expected 1 multi-field, got %d", len(msgField.Fields))
	}

	// Template name
	if p.Templates.IndexTemplates[0].Name == "logs-template" {
		t.Error("template name was not anonymized")
	}
	if anonMap.Templates[p.Templates.IndexTemplates[0].Name] != "logs-template" {
		t.Error("template mapping is incorrect")
	}

	// ILM policy name
	if p.ILMPolicies[0].Name == "hot-warm-delete" {
		t.Error("ILM policy name was not anonymized")
	}

	// ILM reference in index settings
	if idx.Settings.ILMPolicy == "hot-warm-delete" {
		t.Error("ILM policy reference in settings was not anonymized")
	}

	// Different runs produce different hashes (random salt)
	p2 := &ClusterProfile{
		Source: Source{
			ClusterName: "production",
			ClusterUUID: "test-uuid-123",
		},
		Indices: Indices{
			Items: []Index{{Name: "logs-2026.05.01"}},
		},
	}
	Anonymize(p2)
	if p2.Indices.Items[0].Name == p.Indices.Items[0].Name {
		t.Error("different runs should produce different anonymized names (random salt)")
	}
}

func TestAnonymize_KeepsBuiltInILMPolicyNames(t *testing.T) {
	p := &ClusterProfile{
		ILMPolicies: []ILMPolicy{{Name: "logs", BuiltIn: true}, {Name: "app-retention"}},
		Indices: Indices{Items: []Index{
			{Name: "logs-app-default", Settings: IndexSettings{ILMPolicy: "logs"}},
			{Name: "app-2026.11", Settings: IndexSettings{ILMPolicy: "app-retention"}},
		}},
	}
	Anonymize(p)

	if p.ILMPolicies[0].Name != "logs" || p.Indices.Items[0].Settings.ILMPolicy != "logs" {
		t.Errorf("built-in policy name should stay readable, got %q / %q", p.ILMPolicies[0].Name, p.Indices.Items[0].Settings.ILMPolicy)
	}
	if p.ILMPolicies[1].Name == "app-retention" {
		t.Error("custom policy name should be anonymized")
	}
	if p.ILMPolicies[1].Name != p.Indices.Items[1].Settings.ILMPolicy {
		t.Error("custom policy and index reference should hash identically")
	}
}

func TestCountILMPolicyUsage_SameBeforeAndAfterAnonymize(t *testing.T) {
	p := &ClusterProfile{
		ILMPolicies: []ILMPolicy{{Name: "logs", BuiltIn: true}, {Name: "app-retention"}, {Name: "unused"}},
		Indices: Indices{Items: []Index{
			{Name: "a", Settings: IndexSettings{ILMPolicy: "app-retention"}},
			{Name: "b", Settings: IndexSettings{ILMPolicy: "app-retention"}},
			{Name: "c", Settings: IndexSettings{ILMPolicy: "logs"}},
			{Name: "d"},
		}},
	}
	CountILMPolicyUsage(p)
	before := []int{p.ILMPolicies[0].UsedByIndices, p.ILMPolicies[1].UsedByIndices, p.ILMPolicies[2].UsedByIndices}
	if before[0] != 1 || before[1] != 2 || before[2] != 0 {
		t.Fatalf("unexpected counts %v", before)
	}

	Anonymize(p)
	CountILMPolicyUsage(p)
	for i, want := range before {
		if got := p.ILMPolicies[i].UsedByIndices; got != want {
			t.Errorf("policy %d: count after anonymize = %d, want %d", i, got, want)
		}
	}
}

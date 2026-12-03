package profile

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
)

// AnonymizationMap holds the mapping from anonymized names to original names.
type AnonymizationMap struct {
	ClusterName string            `json:"cluster_name"`
	Indices     map[string]string `json:"indices"`
	Templates   map[string]string `json:"templates"`
	Pipelines   map[string]string `json:"pipelines"`
	Policies    map[string]string `json:"policies"`
}

// Anonymize applies keyed SHA-256 hashing to identifying fields using a random salt.
// Returns a mapping from anonymized names to originals for local reference.
func Anonymize(p *ClusterProfile) AnonymizationMap {
	salt := make([]byte, 16)
	rand.Read(salt)
	key := hex.EncodeToString(salt)

	m := AnonymizationMap{
		Indices:   make(map[string]string),
		Templates: make(map[string]string),
		Pipelines: make(map[string]string),
		Policies:  make(map[string]string),
	}

	// Cluster name
	original := p.Source.ClusterName
	p.Source.ClusterName = keyedHash(key, original)
	m.ClusterName = original

	// Index names and field paths
	for i := range p.Indices.Items {
		idx := &p.Indices.Items[i]
		originalName := idx.Name
		idx.Name = keyedHash(key, originalName)
		m.Indices[idx.Name] = originalName

		for j := range idx.Mapping.Fields {
			idx.Mapping.Fields[j].Path = hashFieldPath(key, idx.Mapping.Fields[j].Path)
			if idx.Mapping.Fields[j].Fields != nil {
				hashed := make(map[string]string)
				for k, v := range idx.Mapping.Fields[j].Fields {
					hashed[keyedHash(key, k)] = v
				}
				idx.Mapping.Fields[j].Fields = hashed
			}
		}
		// Hash field value size paths in sampling
		for s := range idx.Sampling.Shards {
			for f := range idx.Sampling.Shards[s].FieldValueSizes {
				idx.Sampling.Shards[s].FieldValueSizes[f].Path = hashFieldPath(key, idx.Sampling.Shards[s].FieldValueSizes[f].Path)
			}
		}
	}

	// Index templates
	for i := range p.Templates.IndexTemplates {
		t := &p.Templates.IndexTemplates[i]
		originalName := t.Name
		t.Name = keyedHash(key, originalName)
		m.Templates[t.Name] = originalName
		for j := range t.IndexPatterns {
			t.IndexPatterns[j] = keyedHash(key, t.IndexPatterns[j])
		}
		for j := range t.ComposedOf {
			t.ComposedOf[j] = keyedHash(key, t.ComposedOf[j])
		}
	}

	// Component templates
	for i := range p.Templates.ComponentTemplates {
		ct := &p.Templates.ComponentTemplates[i]
		originalName := ct.Name
		ct.Name = keyedHash(key, originalName)
		m.Templates[ct.Name] = originalName
		for j := range ct.UsedBy {
			ct.UsedBy[j] = keyedHash(key, ct.UsedBy[j])
		}
	}

	// ILM policies. Built-in names identify Elastic, not the user, so they stay readable.
	builtIn := make(map[string]bool)
	for i := range p.ILMPolicies {
		if p.ILMPolicies[i].BuiltIn {
			builtIn[p.ILMPolicies[i].Name] = true
			continue
		}
		originalName := p.ILMPolicies[i].Name
		p.ILMPolicies[i].Name = keyedHash(key, originalName)
		m.Policies[p.ILMPolicies[i].Name] = originalName
	}

	// ISM policies
	for i := range p.ISMPolicies {
		originalName := p.ISMPolicies[i].Name
		p.ISMPolicies[i].Name = keyedHash(key, originalName)
		m.Policies[p.ISMPolicies[i].Name] = originalName
	}

	// Ingest pipelines
	for i := range p.IngestPipelines {
		originalName := p.IngestPipelines[i].Name
		p.IngestPipelines[i].Name = keyedHash(key, originalName)
		m.Pipelines[p.IngestPipelines[i].Name] = originalName
	}

	// Index settings ILM policy references
	for i := range p.Indices.Items {
		if p.Indices.Items[i].Settings.ILMPolicy != "" && !builtIn[p.Indices.Items[i].Settings.ILMPolicy] {
			p.Indices.Items[i].Settings.ILMPolicy = keyedHash(key, p.Indices.Items[i].Settings.ILMPolicy)
		}
	}

	return m
}

// keyedHash produces a 12-char hex hash of the input keyed with a salt.
func keyedHash(key, name string) string {
	if name == "" {
		return ""
	}
	h := sha256.Sum256([]byte(key + ":" + name))
	return fmt.Sprintf("%.12s", fmt.Sprintf("%x", h[:8]))
}

// hashFieldPath hashes each segment of a dot-separated field path independently,
// preserving the structure (e.g., "host.name" -> "a1b2c3d4.e5f6a7b8").
func hashFieldPath(key, path string) string {
	if path == "" {
		return ""
	}
	parts := strings.Split(path, ".")
	for i, part := range parts {
		parts[i] = keyedHash(key, part)
	}
	return strings.Join(parts, ".")
}

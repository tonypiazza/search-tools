package discover

import (
	"context"
	"fmt"
	"strings"

	"github.com/aiven/cluster-assess/internal/profile"
)

// IndexTemplateResponse represents the _index_template API response.
type IndexTemplateResponse struct {
	IndexTemplates []struct {
		Name          string `json:"name"`
		IndexTemplate struct {
			IndexPatterns []string `json:"index_patterns"`
			Priority      int      `json:"priority"`
			ComposedOf    []string `json:"composed_of"`
			Template      struct {
				Settings struct {
					Index map[string]interface{} `json:"index"`
				} `json:"settings"`
			} `json:"template"`
		} `json:"index_template"`
	} `json:"index_templates"`
}

// ComponentTemplateResponse represents the _component_template API response.
type ComponentTemplateResponse struct {
	ComponentTemplates []struct {
		Name              string `json:"name"`
		ComponentTemplate struct {
			Template struct{} `json:"template"`
		} `json:"component_template"`
	} `json:"component_templates"`
}

// ILMPolicyResponse represents the _ilm/policy API response.
type ILMPolicyResponse map[string]struct {
	Policy struct {
		Meta   map[string]interface{} `json:"_meta"`
		Phases map[string]struct {
			MinAge  string                 `json:"min_age"`
			Actions map[string]interface{} `json:"actions"`
		} `json:"phases"`
	} `json:"policy"`
}

// IngestPipelineResponse represents a single pipeline from _ingest/pipeline.
type IngestPipelineResponse map[string]struct {
	Processors []map[string]interface{} `json:"processors"`
}

// CollectTemplates gathers index templates and component templates.
func CollectTemplates(ctx context.Context, client *Client) (*profile.Templates, error) {
	templates := &profile.Templates{}

	// Index templates
	var itResp IndexTemplateResponse
	if err := client.GetJSON(ctx, "/_index_template", &itResp); err == nil {
		for _, it := range itResp.IndexTemplates {
			pt := profile.IndexTemplate{
				Name:          it.Name,
				IndexPatterns: it.IndexTemplate.IndexPatterns,
				Priority:      it.IndexTemplate.Priority,
				ComposedOf:    it.IndexTemplate.ComposedOf,
			}
			if len(it.IndexTemplate.Template.Settings.Index) > 0 {
				pt.Settings = it.IndexTemplate.Template.Settings.Index
			}
			templates.IndexTemplates = append(templates.IndexTemplates, pt)
		}
	}

	// Component templates
	var ctResp ComponentTemplateResponse
	if err := client.GetJSON(ctx, "/_component_template", &ctResp); err == nil {
		for _, ct := range ctResp.ComponentTemplates {
			templates.ComponentTemplates = append(templates.ComponentTemplates, profile.ComponentTemplate{
				Name: ct.Name,
			})
		}
	}

	return templates, nil
}

// CollectILMPolicies gathers ILM policies (Elasticsearch only).
func CollectILMPolicies(ctx context.Context, client *Client) ([]profile.ILMPolicy, error) {
	var resp ILMPolicyResponse
	if err := client.GetJSON(ctx, "/_ilm/policy", &resp); err != nil {
		// ILM may not be available (e.g., basic license)
		if IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("collecting ILM policies: %w", err)
	}

	var policies []profile.ILMPolicy
	for name, raw := range resp {
		p := profile.ILMPolicy{
			Name:    name,
			Phases:  make(map[string]profile.ILMPhase),
			BuiltIn: isBuiltInILMPolicy(name, raw.Policy.Meta),
		}
		for phaseName, phase := range raw.Policy.Phases {
			var actions []string
			for actionName := range phase.Actions {
				actions = append(actions, actionName)
			}
			p.Phases[phaseName] = profile.ILMPhase{
				MinAge:  phase.MinAge,
				Actions: actions,
			}
		}
		policies = append(policies, p)
	}

	return policies, nil
}

// CollectISMPolicies gathers ISM policies (OpenSearch only).
func CollectISMPolicies(ctx context.Context, client *Client) ([]profile.ISMPolicy, error) {
	var resp struct {
		Policies []struct {
			ID     string `json:"_id"`
			Policy struct {
				PolicyID    string `json:"policy_id"`
				States      []struct {
					Name string `json:"name"`
				} `json:"states"`
				ISMTemplate []struct {
					IndexPatterns []string `json:"index_patterns"`
				} `json:"ism_template"`
			} `json:"policy"`
		} `json:"policies"`
	}

	if err := client.GetJSON(ctx, "/_plugins/_ism/policies", &resp); err != nil {
		if IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("collecting ISM policies: %w", err)
	}

	var policies []profile.ISMPolicy
	for _, raw := range resp.Policies {
		p := profile.ISMPolicy{
			Name: raw.Policy.PolicyID,
		}
		for _, state := range raw.Policy.States {
			p.States = append(p.States, state.Name)
		}
		for _, tmpl := range raw.Policy.ISMTemplate {
			p.ISMTemplate = append(p.ISMTemplate, tmpl.IndexPatterns...)
		}
		policies = append(policies, p)
	}

	return policies, nil
}

// CollectIngestPipelines gathers ingest pipelines.
func CollectIngestPipelines(ctx context.Context, client *Client) ([]profile.IngestPipeline, error) {
	var resp IngestPipelineResponse
	if err := client.GetJSON(ctx, "/_ingest/pipeline", &resp); err != nil {
		return nil, fmt.Errorf("collecting ingest pipelines: %w", err)
	}

	var pipelines []profile.IngestPipeline
	for name, raw := range resp {
		var processors []string
		for _, proc := range raw.Processors {
			for procType := range proc {
				processors = append(processors, procType)
			}
		}
		pipelines = append(pipelines, profile.IngestPipeline{
			Name:       name,
			Processors: processors,
		})
	}

	return pipelines, nil
}

// CollectPlugins gathers installed plugins from the cluster.
func CollectPlugins(ctx context.Context, client *Client) ([]string, error) {
	var resp struct {
		Nodes map[string]struct {
			Plugins []struct {
				Name string `json:"name"`
			} `json:"plugins"`
		} `json:"nodes"`
	}
	if err := client.GetJSON(ctx, "/_nodes/plugins", &resp); err != nil {
		return nil, fmt.Errorf("collecting plugins: %w", err)
	}

	seen := make(map[string]bool)
	var plugins []string
	for _, node := range resp.Nodes {
		for _, p := range node.Plugins {
			if !seen[p.Name] {
				seen[p.Name] = true
				plugins = append(plugins, p.Name)
			}
		}
	}

	return plugins, nil
}

// builtInILMPolicies are policies Elasticsearch and Kibana install in 7.x, which predates
// the _meta.managed marker. Beats policies (metricbeat, filebeat, ...) are deliberately
// absent: they are created by the user's Beats setup and carry the user's retention.
var builtInILMPolicies = map[string]bool{
	"ilm-history-ilm-policy":   true,
	"slm-history-ilm-policy":   true,
	"watch-history-ilm-policy": true,
	"ml-size-based-ilm-policy": true,
	"kibana-event-log-policy":  true,
	"kibana-reporting":         true,
	"logs":                     true,
	"metrics":                  true,
	"synthetics":               true,
	"7-days-default":           true,
	"30-days-default":          true,
	"90-days-default":          true,
	"180-days-default":         true,
	"365-days-default":         true,
}

// isBuiltInILMPolicy reports whether a policy was installed by Elasticsearch or Kibana.
// 8.x marks these with _meta.managed; dot-prefixed and @lifecycle names are reserved
// for system use.
func isBuiltInILMPolicy(name string, meta map[string]interface{}) bool {
	if managed, _ := meta["managed"].(bool); managed {
		return true
	}
	return strings.HasPrefix(name, ".") || strings.HasSuffix(name, "@lifecycle") || builtInILMPolicies[name]
}

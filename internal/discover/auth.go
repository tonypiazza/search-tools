package discover

import (
	"context"
	"strings"

	"github.com/aiven/cluster-assess/internal/profile"
)

// CollectAuthentication detects the security and authentication configuration of the cluster.
func CollectAuthentication(ctx context.Context, client *Client, dist Distribution, nodeCount int) *profile.Authentication {
	auth := &profile.Authentication{}

	if dist == DistributionOpenSearch {
		collectOpenSearchAuth(ctx, client, auth)
	} else {
		collectElasticsearchAuth(ctx, client, auth)
	}

	// Detect external transport clients
	auth.TransportClientsDetected = detectTransportClients(ctx, client, nodeCount)

	return auth
}

func detectTransportClients(ctx context.Context, client *Client, nodeCount int) bool {
	var resp struct {
		Nodes map[string]struct {
			Transport struct {
				ServerOpen int `json:"server_open"`
			} `json:"transport"`
		} `json:"nodes"`
	}

	if err := client.GetJSON(ctx, "/_nodes/stats/transport", &resp); err != nil {
		return false
	}

	// Each node has inter-node connections (nodeCount - 1 per node).
	// If server_open exceeds that, external transport clients are connected.
	totalOpen := 0
	for _, node := range resp.Nodes {
		totalOpen += node.Transport.ServerOpen
	}

	// Expected inter-node connections: each node connects to every other node
	expectedInterNode := nodeCount * (nodeCount - 1)

	return totalOpen > expectedInterNode
}

func collectElasticsearchAuth(ctx context.Context, client *Client, auth *profile.Authentication) {
	// Check X-Pack security features
	var xpack struct {
		Features struct {
			Security struct {
				Enabled   bool `json:"enabled"`
				Available bool `json:"available"`
			} `json:"security"`
		} `json:"features"`
	}

	if err := client.GetJSON(ctx, "/_xpack", &xpack); err == nil {
		auth.SecurityEnabled = xpack.Features.Security.Enabled
	}

	if !auth.SecurityEnabled {
		return
	}

	// Check configured auth realms from cluster settings
	var settings struct {
		Defaults map[string]interface{} `json:"defaults"`
	}

	if err := client.GetJSON(ctx, "/_cluster/settings?include_defaults=true&flat_settings=true", &settings); err == nil {
		if settings.Defaults != nil {
			detectESRealms(settings.Defaults, auth)
		}
	}

	// Check if TLS is enabled (we connected, so check if the host is https)
	// This is inferred from the connection rather than an API call
	// The caller should set this based on the host URL

	// Try to detect API key support
	var resp struct {
		Enabled bool `json:"enabled"`
	}
	if err := client.GetJSON(ctx, "/_security/_authenticate", &resp); err == nil {
		// If we can authenticate, security is working
		// Check if api_key realm is configured
	}
}

func detectESRealms(settings map[string]interface{}, auth *profile.Authentication) {
	realmTypes := map[string]bool{}

	for key := range settings {
		// Settings like: xpack.security.authc.realms.native.native1.order
		if strings.HasPrefix(key, "xpack.security.authc.realms.") {
			parts := strings.Split(key, ".")
			if len(parts) >= 5 {
				realmType := parts[4] // native, ldap, saml, oidc, pki, kerberos, etc.
				realmTypes[realmType] = true
			}
		}

		// Check TLS
		if key == "xpack.security.http.ssl.enabled" {
			if val, ok := settings[key].(string); ok && val == "true" {
				auth.TLSEnabled = true
			}
		}
	}

	for realmType := range realmTypes {
		auth.AuthMethods = append(auth.AuthMethods, realmType)
	}

	// If no realms found but security is enabled, native is the default
	if len(auth.AuthMethods) == 0 && auth.SecurityEnabled {
		auth.AuthMethods = []string{"native"}
	}
}

func collectOpenSearchAuth(ctx context.Context, client *Client, auth *profile.Authentication) {
	// Check if security plugin is active by trying the security API
	var secConfig map[string]interface{}
	if err := client.GetJSON(ctx, "/_plugins/_security/authinfo", &secConfig); err == nil {
		auth.SecurityEnabled = true
	} else {
		// If security API returns 401/403, security is enabled but we lack perms
		if apiErr, ok := err.(*APIError); ok {
			if apiErr.StatusCode == 401 || apiErr.StatusCode == 403 {
				auth.SecurityEnabled = true
			}
		}
	}

	if !auth.SecurityEnabled {
		return
	}

	// Try to get security config for auth backends
	var config struct {
		Config struct {
			Dynamic struct {
				HTTP struct {
					AuthenticatorEnabled bool `json:"anonymous_auth_enabled"`
				} `json:"http"`
				Authc struct {
					Domains map[string]struct {
						HTTPEnabled       bool `json:"http_enabled"`
						TransportEnabled  bool `json:"transport_enabled"`
						HTTPAuthenticator struct {
							Type string `json:"type"`
						} `json:"http_authenticator"`
						AuthenticationBackend struct {
							Type string `json:"type"`
						} `json:"authentication_backend"`
					} `json:"domains"`
				} `json:"authc"`
			} `json:"dynamic"`
		} `json:"config"`
	}

	if err := client.GetJSON(ctx, "/_plugins/_security/api/securityconfig", &config); err == nil {
		methods := map[string]bool{}
		for _, domain := range config.Config.Dynamic.Authc.Domains {
			authType := strings.ToLower(domain.HTTPAuthenticator.Type)
			backendType := strings.ToLower(domain.AuthenticationBackend.Type)

			switch authType {
			case "basic":
				methods["native"] = true
			case "saml":
				methods["saml"] = true
			case "openid":
				methods["oidc"] = true
			case "jwt":
				methods["jwt"] = true
			case "clientcert":
				methods["pki"] = true
			}

			switch backendType {
			case "ldap":
				methods["ldap"] = true
			case "internal", "intern":
				methods["native"] = true
			}
		}

		for method := range methods {
			auth.AuthMethods = append(auth.AuthMethods, method)
		}
	}

	// Default if we can't read config but security is enabled
	if len(auth.AuthMethods) == 0 && auth.SecurityEnabled {
		auth.AuthMethods = []string{"native"}
	}

	// Check TLS from cluster settings
	var settings struct {
		Defaults map[string]interface{} `json:"defaults"`
	}
	if err := client.GetJSON(ctx, "/_cluster/settings?include_defaults=true&flat_settings=true", &settings); err == nil {
		if settings.Defaults != nil {
			for key, val := range settings.Defaults {
				if key == "plugins.security.ssl.http.enabled" {
					if v, ok := val.(string); ok && v == "true" {
						auth.TLSEnabled = true
					}
				}
			}
		}
	}
}

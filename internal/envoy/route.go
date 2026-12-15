// Package envoy builds and reconciles Atlas Tier-1 Envoy Gateway resources
// (HTTPRoute/Backend/BackendTLSPolicy) completely separate from Guardian's
// Tier-2 rollout routes.
package envoy

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
)

const (
	HopHeader         = "X-Strata-Atlas-Hop"
	DefaultTier2Port  = 8080
	DefaultTLSPort    = 443
	HeaderExact       = "Exact"
	BackendGroupEnvoy = "gateway.envoyproxy.io"
	BackendKind       = "Backend"
	HTTPRouteAPIVer   = "gateway.networking.k8s.io/v1"
	BackendAPIVersion = "gateway.envoyproxy.io/v1alpha1"
	TLSPolicyAPIVer   = "gateway.networking.k8s.io/v1alpha3"
)

type BackendTarget struct {
	Pool            string `yaml:"pool" json:"pool"`
	ClusterName     string `yaml:"clusterName" json:"clusterName"`
	IngressEndpoint string `yaml:"ingressEndpoint" json:"ingressEndpoint"`
	TLSSAN          string `yaml:"tlsSAN" json:"tlsSAN"`
	Weight          int    `yaml:"weight" json:"weight"`
	Port            int    `yaml:"port,omitempty" json:"port,omitempty"`
	Local           bool   `yaml:"local,omitempty" json:"local,omitempty"`
}

type RouteSpec struct {
	WorkloadKey       string          `yaml:"workloadKey" json:"workloadKey"`
	Epoch             int64           `yaml:"epoch" json:"epoch"`
	Namespace         string          `yaml:"namespace" json:"namespace"`
	Service           string          `yaml:"service" json:"service"`
	GatewayName       string          `yaml:"gatewayName" json:"gatewayName"`
	GatewayNamespace  string          `yaml:"gatewayNamespace" json:"gatewayNamespace"`
	LocalTier2Service string          `yaml:"localTier2Service" json:"localTier2Service"`
	LocalTier2Port    int             `yaml:"localTier2Port,omitempty" json:"localTier2Port,omitempty"`
	CAConfigMap       string          `yaml:"caConfigMap" json:"caConfigMap"`
	Backends          []BackendTarget `yaml:"backends" json:"backends"`
}

func HTTPRouteName(service string) string { return service + "-atlas-tier1" }
func BackendName(service, pool string) string {
	return service + "-" + sanitizeName(pool) + "-spill"
}
func BackendTLSPolicyName(service, pool string) string {
	return service + "-" + sanitizeName(pool) + "-spill-mtls"
}

func sanitizeName(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	var b strings.Builder
	prevDash := false
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
			b.WriteRune(r)
			prevDash = r == '-'
		} else if !prevDash {
			b.WriteByte('-')
			prevDash = true
		}
	}
	return strings.Trim(b.String(), "-")
}

// IsHopped reports whether a request already crossed an Atlas Tier-1 hop and
// must stay local to avoid routing loops.
func IsHopped(headers map[string]string) bool {
	for k, v := range headers {
		if strings.EqualFold(k, HopHeader) && strings.TrimSpace(v) == "1" {
			return true
		}
	}
	return false
}

func AddHopHeader(headers map[string]string) map[string]string {
	if headers == nil {
		headers = map[string]string{}
	}
	headers[HopHeader] = "1"
	return headers
}

func normalizeEndpoint(raw string) (host string, port int, err error) {
	if !strings.Contains(raw, "://") {
		raw = "https://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", 0, err
	}
	host = u.Hostname()
	if host == "" {
		return "", 0, fmt.Errorf("empty host in endpoint %q", raw)
	}
	port = DefaultTLSPort
	if p := u.Port(); p != "" {
		if _, err := fmt.Sscanf(p, "%d", &port); err != nil || port <= 0 || port > 65535 {
			return "", 0, fmt.Errorf("invalid port %q", p)
		}
	}
	return host, port, nil
}

// BuildTier1Objects renders the Tier-1 HTTPRoute plus remote Backend and
// BackendTLSPolicy objects for a placement plan.
func BuildTier1Objects(spec RouteSpec) ([]map[string]any, error) {
	if strings.TrimSpace(spec.Namespace) == "" {
		return nil, errors.New("envoy: namespace is required")
	}
	if strings.TrimSpace(spec.Service) == "" {
		return nil, errors.New("envoy: service is required")
	}
	if spec.LocalTier2Port == 0 {
		spec.LocalTier2Port = DefaultTier2Port
	}
	if spec.LocalTier2Service == "" {
		spec.LocalTier2Service = spec.Service + "-tier2"
	}
	if spec.GatewayName == "" {
		return nil, errors.New("envoy: gatewayName is required")
	}
	if spec.CAConfigMap == "" {
		spec.CAConfigMap = "strata-tlsx-ca"
	}
	if len(spec.Backends) == 0 {
		return nil, errors.New("envoy: at least one backend target is required")
	}
	routeName := HTTPRouteName(spec.Service)
	parentRef := map[string]any{"name": spec.GatewayName}
	if spec.GatewayNamespace != "" {
		parentRef["namespace"] = spec.GatewayNamespace
	}

	localRuleRefs := []any{map[string]any{
		"name":   spec.LocalTier2Service,
		"port":   spec.LocalTier2Port,
		"weight": 1,
	}}
	weightedRefs := []any{}
	var objects []map[string]any
	haveLocal := false

	for _, b := range spec.Backends {
		if b.Local || (b.Weight > 0 && b.IngressEndpoint == "") {
			haveLocal = true
			weight := b.Weight
			if weight <= 0 {
				weight = 10000
			}
			weightedRefs = append(weightedRefs, map[string]any{
				"name":   spec.LocalTier2Service,
				"port":   spec.LocalTier2Port,
				"weight": weight,
			})
			continue
		}
		if strings.TrimSpace(b.IngressEndpoint) == "" {
			return nil, fmt.Errorf("envoy: remote backend %q requires ingressEndpoint", b.Pool)
		}
		if strings.TrimSpace(b.TLSSAN) == "" {
			return nil, fmt.Errorf("envoy: remote backend %q requires tlsSAN", b.Pool)
		}
		host, port, err := normalizeEndpoint(b.IngressEndpoint)
		if err != nil {
			return nil, fmt.Errorf("envoy: backend %q endpoint: %w", b.Pool, err)
		}
		if b.Port > 0 {
			port = b.Port
		}
		backendName := BackendName(spec.Service, b.Pool)
		backend := map[string]any{
			"apiVersion": BackendAPIVersion,
			"kind":       BackendKind,
			"metadata": map[string]any{
				"name":      backendName,
				"namespace": spec.Namespace,
				"labels": map[string]any{
					"atlas.strata.io/managed": "true",
					"atlas.strata.io/pool":    b.Pool,
					"atlas.strata.io/tier":    "tier1",
				},
			},
			"spec": map[string]any{
				"endpoints": []any{
					map[string]any{"fqdn": host, "port": port},
				},
			},
		}
		objects = append(objects, backend)

		policy := map[string]any{
			"apiVersion": TLSPolicyAPIVer,
			"kind":       "BackendTLSPolicy",
			"metadata": map[string]any{
				"name":      BackendTLSPolicyName(spec.Service, b.Pool),
				"namespace": spec.Namespace,
				"labels": map[string]any{
					"atlas.strata.io/managed": "true",
					"atlas.strata.io/pool":    b.Pool,
				},
			},
			"spec": map[string]any{
				"targetRefs": []any{
					map[string]any{"group": BackendGroupEnvoy, "kind": BackendKind, "name": backendName},
				},
				"validation": map[string]any{
					"caCertificateRefs": []any{
						map[string]any{"group": "", "kind": "ConfigMap", "name": spec.CAConfigMap},
					},
					"subjectAltNames": []any{
						map[string]any{"type": "URI", "uri": b.TLSSAN},
					},
				},
			},
		}
		objects = append(objects, policy)

		weightedRefs = append(weightedRefs, map[string]any{
			"group":  BackendGroupEnvoy,
			"kind":   BackendKind,
			"name":   backendName,
			"port":   port,
			"weight": b.Weight,
			"filters": []any{
				map[string]any{
					"type": "RequestHeaderModifier",
					"requestHeaderModifier": map[string]any{
						"set": []any{
							map[string]any{"name": HopHeader, "value": "1"},
						},
					},
				},
			},
		})
	}
	if !haveLocal && len(weightedRefs) > 0 {
		weightedRefs = append([]any{map[string]any{
			"name":   spec.LocalTier2Service,
			"port":   spec.LocalTier2Port,
			"weight": 0,
		}}, weightedRefs...)
	}

	route := map[string]any{
		"apiVersion": HTTPRouteAPIVer,
		"kind":       "HTTPRoute",
		"metadata": map[string]any{
			"name":      routeName,
			"namespace": spec.Namespace,
			"labels": map[string]any{
				"atlas.strata.io/managed":  "true",
				"atlas.strata.io/tier":     "tier1",
				"atlas.strata.io/workload": spec.WorkloadKey,
			},
			"annotations": map[string]any{
				"atlas.strata.io/epoch": fmt.Sprintf("%d", spec.Epoch),
			},
		},
		"spec": map[string]any{
			"parentRefs": []any{parentRef},
			"rules": []any{
				map[string]any{
					"matches": []any{
						map[string]any{
							"headers": []any{
								map[string]any{
									"type":  HeaderExact,
									"name":  HopHeader,
									"value": "1",
								},
							},
						},
					},
					"backendRefs": localRuleRefs,
				},
				map[string]any{
					"backendRefs": weightedRefs,
				},
			},
		},
	}
	// Route first so controllers see the parent before backends? Order doesn't
	// matter for tests; put HTTPRoute first then backends/policies.
	out := []map[string]any{route}
	out = append(out, objects...)
	return out, nil
}

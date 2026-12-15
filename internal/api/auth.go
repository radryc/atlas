package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/coreos/go-oidc/v3/oidc"
)

const (
	ScopeRead    = "atlas.read"
	ScopeOperate = "atlas.operate"
	ScopeAdmin   = "atlas.admin"
)

var (
	ErrUnauthorized = errors.New("unauthorized")
	ErrForbidden    = errors.New("forbidden")
)

type Principal struct {
	ID         string          `json:"id"`
	Scopes     map[string]bool `json:"scopes"`
	Tenant     string          `json:"tenant,omitempty"`
	Partitions map[string]bool `json:"partitions,omitempty"`
	AllTenants bool            `json:"allTenants,omitempty"`
}

func (p Principal) HasScope(scope string) bool {
	if p.Scopes == nil {
		return false
	}
	return p.Scopes[scope] || p.Scopes[ScopeAdmin]
}

func (p Principal) Allows(tenant, partition string) bool {
	if p.AllTenants || p.Scopes[ScopeAdmin] {
		return true
	}
	if p.Tenant != "" && tenant != "" && p.Tenant != tenant {
		return false
	}
	if partition != "" && len(p.Partitions) > 0 && !p.Partitions[partition] {
		return false
	}
	return true
}

func AdminPrincipal(id string) Principal {
	return Principal{
		ID:         id,
		AllTenants: true,
		Scopes: map[string]bool{
			ScopeRead:    true,
			ScopeOperate: true,
			ScopeAdmin:   true,
		},
	}
}

type Authenticator interface {
	Authenticate(ctx context.Context, r *http.Request) (Principal, error)
}

// AllowAllAuthenticator is used only when ATLAS_AUTH_DISABLED=true for local
// development; production gateways must configure OIDC or static tokens.
type AllowAllAuthenticator struct{ Principal Principal }

func (a AllowAllAuthenticator) Authenticate(context.Context, *http.Request) (Principal, error) {
	if a.Principal.ID == "" {
		return AdminPrincipal("local-admin"), nil
	}
	return a.Principal, nil
}

type StaticAuthenticator struct {
	Tokens map[string]Principal
}

func (a StaticAuthenticator) Authenticate(_ context.Context, r *http.Request) (Principal, error) {
	token := bearerToken(r)
	if token == "" {
		return Principal{}, ErrUnauthorized
	}
	p, ok := a.Tokens[token]
	if !ok {
		return Principal{}, ErrUnauthorized
	}
	return p, nil
}

// OIDCAuthenticator validates bearer JWTs against an OIDC issuer and maps
// atlas_scopes/atlas_tenant/atlas_partitions claims into a Principal.
type OIDCAuthenticator struct {
	verifier *oidc.IDTokenVerifier
}

func NewOIDCAuthenticator(ctx context.Context, issuer, clientID string) (*OIDCAuthenticator, error) {
	if strings.TrimSpace(issuer) == "" {
		return nil, errors.New("oidc issuer is required")
	}
	provider, err := oidc.NewProvider(ctx, issuer)
	if err != nil {
		return nil, fmt.Errorf("discover oidc provider: %w", err)
	}
	cfg := &oidc.Config{ClientID: clientID, SkipClientIDCheck: clientID == ""}
	return &OIDCAuthenticator{verifier: provider.Verifier(cfg)}, nil
}

func (a *OIDCAuthenticator) Authenticate(ctx context.Context, r *http.Request) (Principal, error) {
	raw := bearerToken(r)
	if raw == "" {
		return Principal{}, ErrUnauthorized
	}
	tok, err := a.verifier.Verify(ctx, raw)
	if err != nil {
		return Principal{}, fmt.Errorf("%w: %v", ErrUnauthorized, err)
	}
	var claims map[string]any
	if err := tok.Claims(&claims); err != nil {
		return Principal{}, fmt.Errorf("%w: %v", ErrUnauthorized, err)
	}
	sub, _ := claims["sub"].(string)
	if sub == "" {
		sub = tok.Subject
	}
	p := Principal{ID: sub, Scopes: map[string]bool{}, Partitions: map[string]bool{}}
	parseScopes := func(v any) {
		switch t := v.(type) {
		case string:
			for _, s := range strings.Fields(t) {
				if strings.HasPrefix(s, "atlas.") {
					p.Scopes[s] = true
				}
			}
		case []any:
			for _, item := range t {
				if s, ok := item.(string); ok && strings.HasPrefix(s, "atlas.") {
					p.Scopes[s] = true
				}
			}
		case []string:
			for _, s := range t {
				if strings.HasPrefix(s, "atlas.") {
					p.Scopes[s] = true
				}
			}
		}
	}
	parseScopes(claims["atlas_scopes"])
	parseScopes(claims["scope"])
	parseScopes(claims["scp"])
	parseScopes(claims["atlas_roles"])
	if roles, ok := claims["roles"].([]any); ok {
		for _, item := range roles {
			if s, ok := item.(string); ok {
				switch s {
				case "atlas-admin":
					p.Scopes[ScopeAdmin] = true
				case "atlas-operate":
					p.Scopes[ScopeOperate] = true
				case "atlas-read":
					p.Scopes[ScopeRead] = true
				}
			}
		}
	}
	if tenant, ok := claims["atlas_tenant"].(string); ok {
		p.Tenant = tenant
	}
	if partitions, ok := claims["atlas_partitions"].([]any); ok {
		for _, item := range partitions {
			if s, ok := item.(string); ok {
				p.Partitions[s] = true
			}
		}
	}
	if all, ok := claims["atlas_all_tenants"].(bool); ok {
		p.AllTenants = all
	}
	if len(p.Scopes) == 0 {
		return Principal{}, ErrForbidden
	}
	return p, nil
}

func bearerToken(r *http.Request) string {
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if auth == "" {
		return ""
	}
	parts := strings.Fields(auth)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "bearer") {
		return ""
	}
	return strings.TrimSpace(parts[1])
}

package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/radryc/atlas/internal/control"
	"github.com/radryc/atlas/internal/domain"
	"github.com/radryc/atlas/internal/store"
)

func apiTestResources(now time.Time) map[string]any {
	gib := int64(1 << 30)
	pool := domain.CapacityPool{
		APIVersion: domain.APIVersionV1Alpha1, Kind: "CapacityPool",
		Metadata: domain.ObjectMeta{Name: "aws-eu"},
		Spec: domain.CapacityPoolSpec{
			Kind: domain.PoolKindKubernetes, Cloud: "aws", Region: "eu-west-1", MarketTier: domain.TierReserved, Enabled: true,
			Kubernetes: &domain.K8sPoolSpec{PusherRef: "k8s-aws", ClusterName: "cluster-aws", IngressEndpoint: "https://aws:443", TLSSAN: "spiffe://strata/cluster/cluster-aws/pool/aws-eu"},
		},
	}
	poolset := domain.CapacityPoolSet{
		APIVersion: domain.APIVersionV1Alpha1, Kind: "CapacityPoolSet",
		Metadata: domain.ObjectMeta{Name: "prod-eu"},
		Spec:     domain.CapacityPoolSetSpec{Tenant: "acme", Pools: []string{"aws-eu"}, PoolPriority: []domain.MarketTier{domain.TierReserved}},
	}
	rate := domain.PoolRate{
		APIVersion: domain.APIVersionV1Alpha1, Kind: "PoolRate",
		Metadata: domain.ObjectMeta{Name: "rate-aws"},
		Spec:     domain.PoolRateSpec{Pool: "aws-eu", Currency: "USD", VCPUHourlyUSD: 0.05, MemoryGiBHourlyUSD: 0.005, Source: "bootstrap", UpdatedAt: now},
	}
	workload := domain.WorkloadCapacity{
		APIVersion: domain.APIVersionV1Alpha1, Kind: "WorkloadCapacity",
		Metadata: domain.ObjectMeta{Name: "checkout"},
		Spec: domain.WorkloadCapacitySpec{
			Tenant: "acme", Partition: "prod", Intent: "serve", Service: "checkout", Namespace: "commerce", DeploymentName: "checkout",
			PoolSet: "prod-eu", HomePool: "aws-eu", Shape: domain.ResourceShape{CPUMillicores: 1000, MemoryBytes: gib},
			Bounds:      domain.CapacityBounds{MinReplicas: 1, MaxReplicas: 5},
			Triggers:    domain.SpilloverTriggers{UtilizationWatermark: 0.7, PendingPodTimeoutSec: 75},
			Constraints: domain.PlacementConstraints{MaxCrossCloudRTTMs: 500},
			Hysteresis:  domain.HysteresisPolicy{MinSavingsRatio: 0.15, DwellSeconds: 900, DrainTimeoutSec: 60},
		},
	}
	return map[string]any{"pool": pool, "poolset": poolset, "rate": rate, "workload": workload}
}

type extraPathStore struct {
	store.Store
	extra []string
}

func (s extraPathStore) List(ctx context.Context, prefix string) ([]string, error) {
	paths, err := s.Store.List(ctx, prefix)
	if err != nil {
		return nil, err
	}
	return append(paths, s.extra...), nil
}

func TestHandleKeysListSkipsMissingObjects(t *testing.T) {
	ctx := context.Background()
	fs := store.NewFS(t.TempDir())
	key := domain.VirtualKey{
		KeyID: "key-live", Tenant: "acme", Partition: "prod",
		KeyHashSHA256: strings.Repeat("a", 64), Enabled: true,
	}
	if _, err := store.PutYAML(ctx, fs, "keys/acme/key-live.yaml", key, "", store.MutationContext{
		PrincipalID: "test", Reason: "seed test key",
	}); err != nil {
		t.Fatalf("seed key: %v", err)
	}
	st := extraPathStore{Store: fs, extra: []string{"keys/acme/key-stale.yaml"}}
	srv := &Server{
		Store: st,
		Auth: StaticAuthenticator{Tokens: map[string]Principal{
			"admin": AdminPrincipal("admin@example.com"),
		}},
		Version: "dev",
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	req, err := http.NewRequest(http.MethodGet, ts.URL+"/v1/keys", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer admin")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/keys = %d body=%s", resp.StatusCode, body)
	}
	var keys []domain.VirtualKey
	if err := json.Unmarshal(body, &keys); err != nil {
		t.Fatalf("decode keys: %v (%s)", err, body)
	}
	if len(keys) != 1 || keys[0].KeyID != "key-live" {
		t.Fatalf("keys = %+v, want only key-live", keys)
	}
}

func TestHTTPAPIACLCRUDAndAudit(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	st := store.NewFS(t.TempDir())
	ctrl := control.New(st)
	ctrl.SetNow(func() time.Time { return now })
	auth := StaticAuthenticator{Tokens: map[string]Principal{
		"admin": AdminPrincipal("admin@example.com"),
		"viewer": {
			ID: "viewer@example.com", Tenant: "acme", Partitions: map[string]bool{"prod": true},
			Scopes: map[string]bool{ScopeRead: true},
		},
		"operator": {
			ID: "ops@example.com", Tenant: "acme", Partitions: map[string]bool{"prod": true},
			Scopes: map[string]bool{ScopeRead: true, ScopeOperate: true},
		},
		"other": {
			ID: "other@example.com", Tenant: "other",
			Scopes: map[string]bool{ScopeRead: true},
		},
	}}
	srv := httptest.NewServer(NewServer(ctrl, auth).Handler())
	defer srv.Close()

	req := func(method, path, token string, body any, headers map[string]string) (*http.Response, []byte) {
		t.Helper()
		var r io.Reader
		if body != nil {
			data, err := json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
			r = bytes.NewReader(data)
		}
		httpReq, err := http.NewRequest(method, srv.URL+path, r)
		if err != nil {
			t.Fatal(err)
		}
		if token != "" {
			httpReq.Header.Set("Authorization", "Bearer "+token)
		}
		for k, v := range headers {
			httpReq.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(httpReq)
		if err != nil {
			t.Fatal(err)
		}
		data, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		return resp, data
	}

	// Public health endpoints need no auth.
	if resp, _ := req("GET", "/healthz", "", nil, nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("healthz = %d", resp.StatusCode)
	}
	if resp, _ := req("GET", "/readyz", "", nil, nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("readyz = %d", resp.StatusCode)
	}
	if resp, _ := req("GET", "/v1/pools", "", nil, nil); resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated pools = %d, want 401", resp.StatusCode)
	}

	resources := apiTestResources(now)
	// Admin creates pool through REST API.
	resp, data := req("PUT", "/v1/pools/aws-eu", "admin", resources["pool"], nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("put pool = %d: %s", resp.StatusCode, data)
	}
	version := resp.Header.Get("X-Atlas-VersionId")
	if version == "" {
		t.Fatal("missing X-Atlas-VersionId")
	}
	if resp, _ := req("PUT", "/v1/pools/aws-eu", "admin", resources["pool"], nil); resp.StatusCode != http.StatusConflict {
		t.Fatalf("put without If-Match should conflict, got %d", resp.StatusCode)
	}
	if resp, _ := req("PUT", "/v1/pools/aws-eu", "admin", resources["pool"], map[string]string{"If-Match": version}); resp.StatusCode != http.StatusOK {
		t.Fatalf("put with If-Match failed: %d", resp.StatusCode)
	}
	// Viewer can read but not mutate.
	if resp, _ := req("GET", "/v1/pools/aws-eu", "viewer", nil, nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("viewer get pool = %d", resp.StatusCode)
	}
	if resp, _ := req("PUT", "/v1/pools/aws-eu", "viewer", resources["pool"], nil); resp.StatusCode != http.StatusForbidden {
		t.Fatalf("viewer put pool = %d, want 403", resp.StatusCode)
	}

	if resp, data := req("PUT", "/v1/poolsets/prod-eu", "admin", resources["poolset"], nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("put poolset = %d: %s", resp.StatusCode, data)
	}
	if resp, data := req("PUT", "/v1/rates/aws-eu", "admin", resources["rate"], nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("put rate = %d: %s", resp.StatusCode, data)
	}
	if resp, data := req("PUT", "/v1/workloads/acme/prod/checkout", "operator", resources["workload"], nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("put workload = %d: %s", resp.StatusCode, data)
	}
	// Tenant-scoped operator cannot write another tenant.
	if resp, _ := req("PUT", "/v1/workloads/other/prod/checkout", "operator", resources["workload"], nil); resp.StatusCode != http.StatusBadRequest && resp.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-tenant workload put = %d, want 400/403", resp.StatusCode)
	}

	// Seed supply and reconcile.
	supply := domain.SupplySnapshot{
		Pool: "aws-eu", ClusterName: "cluster-aws", ObservedAt: now,
		AllocatableCPU: 5000, RequestedCPU: 1000, AllocatableMemBytes: 5 << 30, RequestedMemBytes: 1 << 30,
		Workloads: []domain.WorkloadSupply{{Tenant: "acme", Partition: "prod", Service: "checkout", DesiredReplicas: 3, ReadyReplicas: 1, ObservedReleases: []string{"v1"}}},
	}
	if err := ctrl.UpsertSupply(ctx, supply); err != nil {
		t.Fatal(err)
	}
	if _, err := ctrl.ReconcileAll(ctx); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if resp, data := req("GET", "/v1/plans/acme/prod/checkout", "viewer", nil, nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("get plan = %d: %s", resp.StatusCode, data)
	}
	if resp, _ := req("GET", "/v1/plans/acme/prod/checkout", "other", nil, nil); resp.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-tenant plan read = %d, want 403", resp.StatusCode)
	}
	if resp, data := req("GET", "/v1/decisions/acme/prod/checkout?epoch=1", "viewer", nil, nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("get decision = %d: %s", resp.StatusCode, data)
	}
	simReq := map[string]any{"tenant": "acme", "partition": "prod", "service": "checkout", "failPools": []string{"aws-eu"}}
	if resp, data := req("POST", "/v1/simulate", "viewer", simReq, nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("simulate = %d: %s", resp.StatusCode, data)
	} else {
		var plan domain.PlacementPlan
		if err := json.Unmarshal(data, &plan); err != nil {
			t.Fatal(err)
		}
		foundReject := false
		for _, c := range plan.Trace.Candidates {
			if c.Pool == "aws-eu" && c.RejectionReason == domain.RejectUnreachable {
				foundReject = true
			}
		}
		if !foundReject {
			t.Fatalf("simulate did not reject failed pool: %+v", plan.Trace.Candidates)
		}
	}

	// Drain/freeze require operate/admin.
	if resp, _ := req("POST", "/v1/pools/aws-eu/drain", "viewer", map[string]any{"reason": "maint"}, nil); resp.StatusCode != http.StatusForbidden {
		t.Fatalf("viewer drain = %d, want 403", resp.StatusCode)
	}
	if resp, data := req("POST", "/v1/pools/aws-eu/drain", "operator", map[string]any{"reason": "maint", "ttl": "2h"}, nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("operator drain = %d: %s", resp.StatusCode, data)
	}
	if resp, _ := req("POST", "/v1/freeze", "operator", map[string]any{"reason": "global"}, nil); resp.StatusCode != http.StatusForbidden {
		t.Fatalf("operator global freeze = %d, want 403", resp.StatusCode)
	}
	if resp, data := req("POST", "/v1/freeze", "admin", map[string]any{"reason": "release window"}, nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("admin freeze = %d: %s", resp.StatusCode, data)
	}
	if resp, data := req("POST", "/v1/unfreeze", "admin", nil, nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("admin unfreeze = %d: %s", resp.StatusCode, data)
	}

	// Virtual key create/list/delete.
	keyReq := map[string]any{"tenant": "acme", "partition": "prod", "rawKey": "sk-strata-test", "allowedPoolSets": []string{"prod-eu"}, "allowedModels": []string{"*"}, "rpmLimit": 60, "enabled": true}
	resp, data = req("POST", "/v1/keys", "operator", keyReq, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create key = %d: %s", resp.StatusCode, data)
	}
	var key domain.VirtualKey
	if err := json.Unmarshal(data, &key); err != nil {
		t.Fatal(err)
	}
	if key.KeyHashSHA256 != hashVirtualKey("sk-strata-test") {
		t.Fatalf("unexpected key hash: %s", key.KeyHashSHA256)
	}
	if resp, data := req("GET", "/v1/keys", "operator", nil, nil); resp.StatusCode != http.StatusOK || !bytes.Contains(data, []byte(key.KeyID)) {
		t.Fatalf("list keys = %d: %s", resp.StatusCode, data)
	}
	if resp, data := req("DELETE", "/v1/keys/acme/"+key.KeyID, "operator", nil, nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("delete key = %d: %s", resp.StatusCode, data)
	}

	// Audit trail carries the authenticated principal.
	audit, err := st.AuditLog(ctx, 0)
	if err != nil || len(audit) == 0 {
		t.Fatalf("audit log: len=%d err=%v", len(audit), err)
	}
	foundAdmin := false
	for _, rec := range audit {
		if rec.PrincipalID == "admin@example.com" && rec.Reason != "" {
			foundAdmin = true
		}
	}
	if !foundAdmin {
		t.Fatalf("audit log missing admin mutation: %+v", audit)
	}
}

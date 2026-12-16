package agent

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/radryc/atlas/internal/domain"
	"github.com/radryc/atlas/internal/envoy"
	"github.com/radryc/atlas/internal/store"
	"github.com/radryc/atlas/internal/supply"
)

type fakeSource struct{ obs supply.Observation }

func (f fakeSource) Collect(context.Context) (supply.Observation, error) { return f.obs, nil }

type fakeScaler struct {
	calls []struct {
		ns, name string
		replicas int
	}
	err error
}

func (f *fakeScaler) Scale(_ context.Context, namespace, deployment string, replicas int) error {
	f.calls = append(f.calls, struct {
		ns, name string
		replicas int
	}{namespace, deployment, replicas})
	return f.err
}

type fakeRoutes struct {
	specs []envoy.RouteSpec
	err   error
}

func (f *fakeRoutes) Reconcile(_ context.Context, spec envoy.RouteSpec) error {
	f.specs = append(f.specs, spec)
	return f.err
}

func (f *fakeRoutes) LoadCache() (*envoy.CachedRoute, error) { return nil, errors.New("none") }

func validPlan(epoch int64, homeTarget, remoteTarget int, homeWeight, remoteWeight int) *domain.PlacementPlan {
	now := time.Now().UTC()
	return &domain.PlacementPlan{
		Epoch: epoch, WorkloadKey: "acme/prod/checkout",
		GeneratedAt: now, DwellUntil: now.Add(15 * time.Minute),
		State: domain.PlacementStateSpillingActive,
		Allocations: []domain.PoolAllocation{
			{Pool: "aws-eu", TargetReplicas: homeTarget, TrafficWeight: homeWeight, State: domain.PoolHealthy, EstHourlyUSD: 0.1},
			{Pool: "gcp-eu", TargetReplicas: remoteTarget, TrafficWeight: remoteWeight, State: domain.PoolHealthy, EstHourlyUSD: 0.2},
		},
		Trace: domain.DecisionTrace{Epoch: epoch, Timestamp: now, Trigger: "utilization", Summary: "test"},
	}
}

func TestAgentHandlePlanScalingRouteAndMonotonicEpoch(t *testing.T) {
	cache := store.NewPlanCache(t.TempDir() + "/last-plan.json")
	scaler := &fakeScaler{}
	routes := &fakeRoutes{}
	cfg := Config{
		Pool: "aws-eu", ClusterName: "prod-aws-eu-1", Namespace: "commerce",
		OwnedPools: map[string]bool{"aws-eu": true},
		Deployments: map[string]DeploymentTarget{
			"acme/prod/checkout": {Namespace: "commerce", DeploymentName: "checkout"},
		},
		Route: &RouteConfig{
			GatewayName: "strata-gateway", GatewayNamespace: "envoy-edge",
			LocalTier2Service: "checkout-tier2", LocalTier2Port: 8080,
			Pools: map[string]envoy.BackendTarget{
				"gcp-eu": {ClusterName: "prod-gcp-eu-1", IngressEndpoint: "https://spill.gcp.example:443", TLSSAN: "spiffe://strata/cluster/prod-gcp-eu-1/pool/gcp-eu"},
			},
		},
	}
	ag := New(cfg, fakeSource{}, nil, scaler, routes, cache)
	plan := validPlan(1, 4, 2, 6000, 4000)
	if err := ag.HandlePlan(context.Background(), plan); err != nil {
		t.Fatalf("HandlePlan: %v", err)
	}
	if len(scaler.calls) != 1 || scaler.calls[0].replicas != 4 || scaler.calls[0].name != "checkout" || scaler.calls[0].ns != "commerce" {
		t.Fatalf("unexpected scaler calls: %+v", scaler.calls)
	}
	if len(routes.specs) != 1 {
		t.Fatalf("route specs = %+v", routes.specs)
	}
	spec := routes.specs[0]
	if spec.Epoch != 1 || len(spec.Backends) != 2 || !spec.Backends[0].Local || spec.Backends[0].Weight != 6000 {
		t.Fatalf("route spec local backend wrong: %+v", spec)
	}
	if spec.Backends[1].Pool != "gcp-eu" || spec.Backends[1].Weight != 4000 || spec.Backends[1].IngressEndpoint == "" {
		t.Fatalf("route spec remote backend wrong: %+v", spec.Backends[1])
	}
	cached, err := cache.Load()
	if err != nil || cached.Epoch != 1 {
		t.Fatalf("cache load = %+v err=%v", cached, err)
	}

	// Exact replay of the current decision is an idempotent no-op.
	if err := ag.HandlePlan(context.Background(), validPlan(1, 4, 2, 6000, 4000)); err != nil {
		t.Fatalf("idempotent replay: %v", err)
	}
	if len(scaler.calls) != 1 || len(routes.specs) != 1 {
		t.Fatalf("idempotent replay mutated cluster: scaler=%d routes=%d", len(scaler.calls), len(routes.specs))
	}

	// Stale replay with a conflicting decision must be rejected before mutation.
	if err := ag.HandlePlan(context.Background(), validPlan(1, 1, 5, 2000, 8000)); !errors.Is(err, store.ErrStaleEpoch) {
		t.Fatalf("stale epoch error = %v", err)
	}
	if len(scaler.calls) != 1 || len(routes.specs) != 1 {
		t.Fatalf("stale plan mutated cluster: scaler=%d routes=%d", len(scaler.calls), len(routes.specs))
	}

	// New epoch applies.
	if err := ag.HandlePlan(context.Background(), validPlan(2, 5, 1, 8000, 2000)); err != nil {
		t.Fatalf("epoch 2: %v", err)
	}
	if len(scaler.calls) != 2 || scaler.calls[1].replicas != 5 {
		t.Fatalf("epoch 2 scale not applied: %+v", scaler.calls)
	}
	// Fail-static reads the last cached plan without changing cluster state.
	planFS, err := ag.FailStatic()
	if err != nil || planFS.Epoch != 2 {
		t.Fatalf("FailStatic = %+v err=%v", planFS, err)
	}
	if !ag.FailStaticActive() {
		t.Fatal("FailStaticActive should be true")
	}
	if len(scaler.calls) != 2 || len(routes.specs) != 2 {
		t.Fatal("FailStatic must not mutate cluster state")
	}
}

func TestAgentObserveModeDoesNotMutateCluster(t *testing.T) {
	cache := store.NewPlanCache(t.TempDir() + "/last-plan.json")
	scaler := &fakeScaler{}
	routes := &fakeRoutes{}
	cfg := Config{
		Pool: "aws-eu", ClusterName: "prod-aws-eu-1", Namespace: "commerce", Mode: "observe",
		OwnedPools:  map[string]bool{"aws-eu": true},
		Deployments: map[string]DeploymentTarget{"acme/prod/checkout": {Namespace: "commerce", DeploymentName: "checkout"}},
		Route: &RouteConfig{GatewayName: "gw", Pools: map[string]envoy.BackendTarget{
			"gcp-eu": {IngressEndpoint: "https://x:443", TLSSAN: "spiffe://x"},
		}},
	}
	ag := New(cfg, fakeSource{}, nil, scaler, routes, cache)
	if err := ag.HandlePlan(context.Background(), validPlan(1, 4, 2, 6000, 4000)); err != nil {
		t.Fatalf("observe HandlePlan: %v", err)
	}
	if len(scaler.calls) != 0 || len(routes.specs) != 0 {
		t.Fatalf("observe mode mutated cluster: scaler=%+v routes=%+v", scaler.calls, routes.specs)
	}
	cached, err := cache.Load()
	if err != nil || cached.Epoch != 1 {
		t.Fatalf("observe mode should cache plan: %+v err=%v", cached, err)
	}
	if ag.LastPlan() == nil || ag.LastPlan().Epoch != 1 {
		t.Fatalf("observe mode should remember last plan: %+v", ag.LastPlan())
	}
	// Invalid mode fails closed.
	cfg.Mode = "bogus"
	bad := New(cfg, fakeSource{}, nil, scaler, routes, store.NewPlanCache(t.TempDir()+"/p.json"))
	if err := bad.HandlePlan(context.Background(), validPlan(1, 1, 0, 10000, 0)); err == nil {
		t.Fatal("invalid mode should be rejected")
	}
}

func TestAgentSnapshotPersistsStockoutCooldownAcrossTicks(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	src := &mutableSource{obs: supply.Observation{
		Pool: "aws-eu", ClusterName: "prod-aws-eu-1",
		Nodes:          []supply.Node{{Name: "n1", AllocatableCPU: 4000, AllocatableMem: 4 << 30}},
		CapacityEvents: []supply.CapacityEvent{{Pool: "aws-eu", Kind: "NodeClaim", Reason: "InsufficientInstanceCapacity", Message: "no capacity"}},
	}}
	ag := New(Config{Pool: "aws-eu", ClusterName: "prod-aws-eu-1"}, src, nil, nil, nil, nil)
	ag.SetNow(func() time.Time { return now })
	snap1, err := ag.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(snap1.StockoutSignals) == 0 {
		t.Fatal("expected stockout signal")
	}
	// Next tick has no fresh event but the exponential cooldown is still active.
	src.obs.CapacityEvents = nil
	now = now.Add(30 * time.Second)
	snap2, err := ag.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	foundActive := false
	for _, sig := range snap2.StockoutSignals {
		if sig == "STOCKOUT_COOLDOWN_ACTIVE" {
			foundActive = true
		}
	}
	if !foundActive {
		t.Fatalf("stockout cooldown did not persist across ticks: %v", snap2.StockoutSignals)
	}
	// After the first 2m cooldown expires the pool becomes healthy again.
	now = now.Add(3 * time.Minute)
	snap3, err := ag.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, sig := range snap3.StockoutSignals {
		if sig == "STOCKOUT_COOLDOWN_ACTIVE" {
			t.Fatalf("cooldown should expire after 2m: %v", snap3.StockoutSignals)
		}
	}
}

type mutableSource struct{ obs supply.Observation }

func (m *mutableSource) Collect(context.Context) (supply.Observation, error) { return m.obs, nil }

func TestAgentSnapshotAndRouteErrorKeepsCacheStatic(t *testing.T) {
	cache := store.NewPlanCache(t.TempDir() + "/last-plan.json")
	routes := &fakeRoutes{err: errors.New("api down")}
	cfg := Config{Pool: "aws-eu", ClusterName: "prod-aws-eu-1", OwnedPools: map[string]bool{"aws-eu": true}, Namespace: "commerce"}
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	src := fakeSource{obs: supply.Observation{
		Nodes: []supply.Node{{Name: "n1", AllocatableCPU: 4000, AllocatableMem: 4 << 30}},
		Pods: []supply.Pod{{Name: "p1", Namespace: "commerce", Phase: "Running", Ready: true,
			Labels:      map[string]string{"strata.io/tenant": "acme", "guardian.strata.io/partition": "prod", "strata.io/service": "checkout"},
			RequestsCPU: 500, RequestsMem: 512 << 20}},
	}}
	ag := New(cfg, src, nil, &fakeScaler{}, routes, cache)
	ag.SetNow(func() time.Time { return now })
	snap, err := ag.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if snap.Pool != "aws-eu" || snap.ClusterName != "prod-aws-eu-1" || len(snap.Workloads) != 1 {
		t.Fatalf("snapshot = %+v", snap)
	}

	// Route failure returns error and does not persist plan epoch.
	ag2 := New(Config{Pool: "aws-eu", ClusterName: "prod-aws-eu-1", OwnedPools: map[string]bool{"aws-eu": true},
		Route: &RouteConfig{GatewayName: "gw", Pools: map[string]envoy.BackendTarget{"gcp-eu": {IngressEndpoint: "https://x:443", TLSSAN: "spiffe://x"}}}}, src, nil, &fakeScaler{}, routes, cache)
	if err := ag2.HandlePlan(context.Background(), validPlan(1, 2, 1, 5000, 5000)); err == nil {
		t.Fatal("expected route error")
	}
	if _, err := cache.Load(); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("failed route apply should not write plan cache, got %v", err)
	}
}

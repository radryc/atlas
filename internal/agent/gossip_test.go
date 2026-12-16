package agent

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/radryc/atlas/internal/domain"
	"github.com/radryc/atlas/internal/store"
)

func TestGossipNodeExchangesSupplyAcrossPeers(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	a := NewGossipNode("atlasd-a", nil)
	b := NewGossipNode("atlasd-b", nil)
	a.Now = func() time.Time { return now }
	b.Now = func() time.Time { return now }
	a.UpdateLocal(domain.SupplySnapshot{Pool: "aws-eu", ClusterName: "aws", ObservedAt: now})
	b.UpdateLocal(domain.SupplySnapshot{Pool: "gcp-eu", ClusterName: "gcp", ObservedAt: now})
	srvA := httptest.NewServer(a.Handler())
	defer srvA.Close()
	srvB := httptest.NewServer(b.Handler())
	defer srvB.Close()
	a.Peers = []string{srvB.URL}
	b.Peers = []string{srvA.URL}

	if err := a.BroadcastLocal(context.Background()); err != nil {
		t.Fatalf("BroadcastLocal: %v", err)
	}
	if err := b.BroadcastLocal(context.Background()); err != nil {
		t.Fatalf("BroadcastLocal b: %v", err)
	}
	got, err := a.FetchPeers(context.Background())
	if err != nil || len(got) != 1 || got[0].Pool != "gcp-eu" {
		t.Fatalf("FetchPeers = %+v err=%v", got, err)
	}
	supply := a.CollectSupply(context.Background())
	if _, ok := supply["aws-eu"]; !ok {
		t.Fatalf("local supply missing: %+v", supply)
	}
	if _, ok := supply["gcp-eu"]; !ok {
		t.Fatalf("peer supply missing: %+v", supply)
	}
	// Broadcast from a should now give b the aws snapshot via cache fallback or POST.
	supplyB := b.CollectSupply(context.Background())
	if _, ok := supplyB["aws-eu"]; !ok {
		t.Fatalf("b missing peer supply: %+v", supplyB)
	}
}

func TestGossipPartialPeerFailureAndFallbackPlan(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	home := NewGossipNode("home", nil)
	spill := NewGossipNode("spill", nil)
	home.Now = func() time.Time { return now }
	spill.Now = func() time.Time { return now }
	home.UpdateLocal(domain.SupplySnapshot{
		Pool: "aws-eu", ClusterName: "cluster-aws", ObservedAt: now,
		AllocatableCPU: 2000, RequestedCPU: 1000, AllocatableMemBytes: 2 << 30, RequestedMemBytes: 1 << 30,
		StockoutSignals: []string{"InsufficientInstanceCapacity"},
	})
	// Add workload entry on home snapshot.
	homeSnap, _ := home.Local()
	homeSnap.Workloads = []domain.WorkloadSupply{{Tenant: "acme", Partition: "prod", Service: "checkout", DesiredReplicas: 5, ReadyReplicas: 1, ObservedReleases: []string{"v2"}}}
	home.UpdateLocal(homeSnap)
	spill.UpdateLocal(domain.SupplySnapshot{
		Pool: "gcp-eu", ClusterName: "cluster-gcp", ObservedAt: now,
		AllocatableCPU: 100000, RequestedCPU: 1000, AllocatableMemBytes: 100 << 30, RequestedMemBytes: 1 << 30,
		Workloads: []domain.WorkloadSupply{{Tenant: "acme", Partition: "prod", Service: "checkout", DesiredReplicas: 5, ReadyReplicas: 1, ObservedReleases: []string{"v2"}}},
	})
	srvSpill := httptest.NewServer(spill.Handler())
	defer srvSpill.Close()
	home.Peers = []string{"http://127.0.0.1:1", srvSpill.URL}

	gib := int64(1 << 30)
	workload := domain.WorkloadCapacity{
		APIVersion: domain.APIVersionV1Alpha1, Kind: "WorkloadCapacity",
		Metadata: domain.ObjectMeta{Name: "checkout"},
		Spec: domain.WorkloadCapacitySpec{
			Tenant: "acme", Partition: "prod", Intent: "serve", Service: "checkout", Namespace: "commerce", DeploymentName: "checkout",
			PoolSet: "prod-eu", HomePool: "aws-eu", Shape: domain.ResourceShape{CPUMillicores: 1000, MemoryBytes: gib},
			Bounds:      domain.CapacityBounds{MinReplicas: 1, MaxReplicas: 10},
			Triggers:    domain.SpilloverTriggers{UtilizationWatermark: 0.7, PendingPodTimeoutSec: 75},
			Constraints: domain.PlacementConstraints{MaxCrossCloudRTTMs: 500},
			Hysteresis:  domain.HysteresisPolicy{MinSavingsRatio: 0.15, DwellSeconds: 900, DrainTimeoutSec: 60},
		},
	}
	cfg := FallbackConfig{
		Workload: workload,
		PoolSet: domain.CapacityPoolSet{
			APIVersion: domain.APIVersionV1Alpha1, Kind: "CapacityPoolSet", Metadata: domain.ObjectMeta{Name: "prod-eu"},
			Spec: domain.CapacityPoolSetSpec{Tenant: "acme", Pools: []string{"aws-eu", "gcp-eu"}, PoolPriority: []domain.MarketTier{domain.TierReserved, domain.TierSpot}},
		},
		Pools: []domain.CapacityPool{
			{
				APIVersion: domain.APIVersionV1Alpha1, Kind: "CapacityPool", Metadata: domain.ObjectMeta{Name: "aws-eu"},
				Spec: domain.CapacityPoolSpec{Kind: domain.PoolKindKubernetes, Cloud: "aws", Region: "eu-west-1", MarketTier: domain.TierReserved, Enabled: true,
					Kubernetes: &domain.K8sPoolSpec{PusherRef: "k8s-aws", ClusterName: "cluster-aws", IngressEndpoint: "https://aws:443", TLSSAN: "spiffe://strata/cluster/cluster-aws/pool/aws-eu"}},
			},
			{
				APIVersion: domain.APIVersionV1Alpha1, Kind: "CapacityPool", Metadata: domain.ObjectMeta{Name: "gcp-eu"},
				Spec: domain.CapacityPoolSpec{Kind: domain.PoolKindKubernetes, Cloud: "gcp", Region: "europe-west1", MarketTier: domain.TierSpot, Enabled: true,
					Kubernetes: &domain.K8sPoolSpec{PusherRef: "k8s-gcp", ClusterName: "cluster-gcp", IngressEndpoint: "https://gcp:443", TLSSAN: "spiffe://strata/cluster/cluster-gcp/pool/gcp-eu"}},
			},
		},
		Rates: map[string]domain.PoolRate{
			"aws-eu": {APIVersion: domain.APIVersionV1Alpha1, Kind: "PoolRate", Metadata: domain.ObjectMeta{Name: "r-aws"}, Spec: domain.PoolRateSpec{Pool: "aws-eu", Currency: "USD", VCPUHourlyUSD: 0.05, MemoryGiBHourlyUSD: 0.005, Source: "bootstrap", UpdatedAt: now}},
			"gcp-eu": {APIVersion: domain.APIVersionV1Alpha1, Kind: "PoolRate", Metadata: domain.ObjectMeta{Name: "r-gcp"}, Spec: domain.PoolRateSpec{Pool: "gcp-eu", Currency: "USD", VCPUHourlyUSD: 0.01, MemoryGiBHourlyUSD: 0.002, Source: "bootstrap", UpdatedAt: now}},
		},
		ExpectedRelease: "v2",
		Now:             now,
	}
	plan, err := PlanFallback(context.Background(), cfg, home)
	if err != nil {
		t.Fatalf("PlanFallback: %v", err)
	}
	if plan.Trace.Trigger != "stockout" {
		t.Fatalf("trigger = %s, want stockout", plan.Trace.Trigger)
	}
	foundSpill := false
	for _, a := range plan.Allocations {
		if a.Pool == "gcp-eu" && a.TargetReplicas > 0 {
			foundSpill = true
		}
		if a.Pool == "aws-eu" && a.TargetReplicas > 0 {
			t.Fatalf("stocked-out home received replicas: %+v", plan.Allocations)
		}
	}
	if !foundSpill {
		t.Fatalf("fallback plan did not spill to peer supply pool: %+v", plan.Allocations)
	}

	// Runtime fail-static fallback path applies the locally computed plan.
	scaler := &fakeScaler{}
	cache := store.NewPlanCache(t.TempDir() + "/last-plan.json")
	ag := New(Config{
		Pool: "aws-eu", ClusterName: "cluster-aws", Namespace: "commerce", Mode: "active",
		OwnedPools:  map[string]bool{"aws-eu": true},
		Deployments: map[string]DeploymentTarget{"acme/prod/checkout": {Namespace: "commerce", DeploymentName: "checkout"}},
	}, nil, nil, scaler, nil, cache)
	ag.Gossip = home
	fallbackPlan, err := ag.FailStaticWithFallback(context.Background(), &cfg)
	if err != nil {
		t.Fatalf("FailStaticWithFallback: %v", err)
	}
	if fallbackPlan == nil || fallbackPlan.Trace.Trigger != "stockout" {
		t.Fatalf("fallback plan = %+v", fallbackPlan)
	}
	if !ag.FailStaticActive() {
		t.Fatal("agent should remain fail-static")
	}
	if cached, err := cache.Load(); err != nil || cached.Epoch != fallbackPlan.Epoch {
		t.Fatalf("fallback plan not cached: %+v err=%v", cached, err)
	}
}

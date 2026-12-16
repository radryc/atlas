package control

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/radryc/atlas/internal/domain"
	"github.com/radryc/atlas/internal/guard"
	"github.com/radryc/atlas/internal/store"
	"github.com/radryc/atlas/internal/supply"
)

func seedControllerStore(t *testing.T, st store.Store, now time.Time) {
	t.Helper()
	ctx := context.Background()
	mc := store.MutationContext{PrincipalID: "test", Reason: "seed"}
	gib := int64(1 << 30)
	resources := []struct {
		path  string
		value any
	}{
		{store.PoolPath("aws-eu"), domain.CapacityPool{
			APIVersion: domain.APIVersionV1Alpha1, Kind: "CapacityPool",
			Metadata: domain.ObjectMeta{Name: "aws-eu"},
			Spec: domain.CapacityPoolSpec{
				Kind: domain.PoolKindKubernetes, Cloud: "aws", Region: "eu-west-1", MarketTier: domain.TierReserved, Enabled: true,
				Kubernetes: &domain.K8sPoolSpec{PusherRef: "k8s-aws", ClusterName: "cluster-aws", IngressEndpoint: "https://aws:443", TLSSAN: "spiffe://strata/cluster/cluster-aws/pool/aws-eu"},
			},
		}},
		{store.PoolSetPath("prod-eu"), domain.CapacityPoolSet{
			APIVersion: domain.APIVersionV1Alpha1, Kind: "CapacityPoolSet",
			Metadata: domain.ObjectMeta{Name: "prod-eu"},
			Spec:     domain.CapacityPoolSetSpec{Tenant: "acme", Pools: []string{"aws-eu"}, PoolPriority: []domain.MarketTier{domain.TierReserved}},
		}},
		{store.RatePath("aws-eu"), domain.PoolRate{
			APIVersion: domain.APIVersionV1Alpha1, Kind: "PoolRate",
			Metadata: domain.ObjectMeta{Name: "rate-aws"},
			Spec:     domain.PoolRateSpec{Pool: "aws-eu", Currency: "USD", VCPUHourlyUSD: 0.05, MemoryGiBHourlyUSD: 0.005, Source: "bootstrap", UpdatedAt: now},
		}},
		{store.WorkloadPath("acme", "prod", "checkout"), domain.WorkloadCapacity{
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
		}},
	}
	for _, r := range resources {
		if _, err := store.PutYAML(ctx, st, r.path, r.value, "", mc); err != nil {
			t.Fatalf("seed %s: %v", r.path, err)
		}
	}
}

func TestControllerReconcilePublishAndAudit(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	st := store.NewFS(t.TempDir())
	seedControllerStore(t, st, now)
	ctrl := New(st)
	ctrl.SetNow(func() time.Time { return now })
	ch, cancel := ctrl.Subscribe()
	defer cancel()
	supply := domain.SupplySnapshot{
		Pool: "aws-eu", ClusterName: "cluster-aws", ObservedAt: now,
		AllocatableCPU: 5000, RequestedCPU: 1000, AllocatableMemBytes: 5 << 30, RequestedMemBytes: 1 << 30,
		Workloads: []domain.WorkloadSupply{{Tenant: "acme", Partition: "prod", Service: "checkout", DesiredReplicas: 3, ReadyReplicas: 1}},
	}
	if err := ctrl.UpsertSupply(ctx, supply); err != nil {
		t.Fatal(err)
	}
	plans, err := ctrl.ReconcileAll(ctx)
	if err != nil {
		t.Fatalf("ReconcileAll: %v", err)
	}
	if len(plans) != 1 || plans[0].Epoch != 1 || len(plans[0].Allocations) != 1 {
		t.Fatalf("plans = %+v", plans)
	}
	select {
	case got := <-ch:
		if got.Epoch != 1 {
			t.Fatalf("published plan epoch = %d", got.Epoch)
		}
	case <-time.After(time.Second):
		t.Fatal("no plan published to subscriber")
	}
	if _, err := st.Get(ctx, store.PlanPath("acme", "prod", "checkout")); err != nil {
		t.Fatalf("plan not persisted: %v", err)
	}
	if _, err := st.Get(ctx, store.DecisionPath("acme", "prod", "checkout", "2026-12-15", 1)); err != nil {
		t.Fatalf("decision trace not persisted: %v", err)
	}
	trace, err := ctrl.GetDecision(ctx, "acme", "prod", "checkout", 0)
	if err != nil || trace.Epoch != 1 {
		t.Fatalf("GetDecision = %+v err=%v", trace, err)
	}
	stored, err := ctrl.GetPlan(ctx, "acme", "prod", "checkout")
	if err != nil || stored.Epoch != 1 {
		t.Fatalf("GetPlan = %+v err=%v", stored, err)
	}

	// Unchanged steady reconcile must not bump the epoch, persist a duplicate
	// decision, or publish another identical plan.
	plans, err = ctrl.ReconcileAll(ctx)
	if err != nil || len(plans) != 1 || plans[0].Epoch != 1 {
		t.Fatalf("unchanged reconcile = %+v err=%v", plans, err)
	}
	select {
	case got := <-ch:
		t.Fatalf("unchanged reconcile published duplicate plan: %+v", got)
	default:
	}
	if _, err := st.Get(ctx, store.DecisionPath("acme", "prod", "checkout", "2026-12-15", 2)); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("unchanged reconcile persisted epoch 2 decision: %v", err)
	}
	// Freeze state is a real decision change and advances the epoch.
	if _, err := store.PutYAML(ctx, st, store.FreezePath, domain.FreezeState{Global: true, Reason: "release", CreatedAt: now}, "", store.MutationContext{PrincipalID: "test", Reason: "freeze"}); err != nil {
		t.Fatal(err)
	}
	plans, err = ctrl.ReconcileAll(ctx)
	if err != nil || len(plans) != 1 || plans[0].Epoch != 2 || plans[0].State != domain.PlacementStateFrozenGuardrail || plans[0].Trace.Trigger != "guardrail_freeze" {
		t.Fatalf("frozen reconcile = %+v err=%v", plans, err)
	}
	select {
	case got := <-ch:
		if got.Epoch != 2 || got.State != domain.PlacementStateFrozenGuardrail {
			t.Fatalf("published frozen plan = %+v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("changed plan was not published")
	}
}

func TestControllerBlendsFreshDoctorCostRates(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	st := store.NewFS(t.TempDir())
	seedControllerStore(t, st, now)
	ctrl := New(st)
	ctrl.SetNow(func() time.Time { return now })
	if err := ctrl.UpsertSupply(ctx, domain.SupplySnapshot{
		Pool: "aws-eu", ClusterName: "cluster-aws", ObservedAt: now,
		AllocatableCPU: 5000, RequestedCPU: 1000, AllocatableMemBytes: 5 << 30, RequestedMemBytes: 1 << 30,
		Workloads: []domain.WorkloadSupply{{Tenant: "acme", Partition: "prod", Service: "checkout", DesiredReplicas: 3, ReadyReplicas: 1}},
	}); err != nil {
		t.Fatal(err)
	}
	// Bootstrap rate is $0.05/vCPU; fresh doctor rate halves it.
	ctrl.SetDoctorRates(map[string]supply.DoctorRate{
		"aws-eu": {Pool: "aws-eu", VCPUHourlyUSD: 0.01, MemoryGiBHourlyUSD: 0.001, UpdatedAt: now.Add(-2 * time.Hour), Source: "doctor-cost"},
	})
	plans, err := ctrl.ReconcileAll(ctx)
	if err != nil || len(plans) != 1 {
		t.Fatalf("reconcile = %+v err=%v", plans, err)
	}
	home := plans[0].Trace.Candidates[0]
	if home.ComputeCostUSD == 0 || home.ComputeCostUSD > 0.02 {
		t.Fatalf("doctor rate not blended into optimizer score: %+v", home)
	}
	// Stale doctor rate (>48h) falls back to the bootstrap cost.
	ctrl.SetDoctorRates(map[string]supply.DoctorRate{
		"aws-eu": {Pool: "aws-eu", VCPUHourlyUSD: 0.001, MemoryGiBHourlyUSD: 0.001, UpdatedAt: now.Add(-72 * time.Hour), Source: "doctor-cost"},
	})
	plans, err = ctrl.ReconcileAll(ctx)
	if err != nil || len(plans) != 1 {
		t.Fatalf("reconcile stale = %+v err=%v", plans, err)
	}
	home = plans[0].Trace.Candidates[0]
	if home.ComputeCostUSD <= 0.02 {
		t.Fatalf("stale doctor rate should not be used: %+v", home)
	}
}

func TestControllerJoinsDownstreamGateBlocksSpillover(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	st := store.NewFS(t.TempDir())
	seedControllerStore(t, st, now)
	// Add a spill pool to the poolset and rate map.
	mc := store.MutationContext{PrincipalID: "test", Reason: "extend"}
	update := func(path string, value any) {
		t.Helper()
		expected := ""
		if obj, err := st.Get(ctx, path); err == nil {
			expected = obj.VersionID
		} else if !errors.Is(err, store.ErrNotFound) {
			t.Fatal(err)
		}
		if _, err := store.PutYAML(ctx, st, path, value, expected, mc); err != nil {
			t.Fatal(err)
		}
	}
	update(store.PoolPath("gcp-spot"), domain.CapacityPool{
		APIVersion: domain.APIVersionV1Alpha1, Kind: "CapacityPool", Metadata: domain.ObjectMeta{Name: "gcp-spot"},
		Spec: domain.CapacityPoolSpec{
			Kind: domain.PoolKindKubernetes, Cloud: "gcp", Region: "europe-west1", MarketTier: domain.TierSpot, Enabled: true,
			Kubernetes: &domain.K8sPoolSpec{PusherRef: "k8s-gcp", ClusterName: "cluster-gcp", IngressEndpoint: "https://gcp:443", TLSSAN: "spiffe://strata/cluster/cluster-gcp/pool/gcp-spot"},
		},
	})
	update(store.PoolSetPath("prod-eu"), domain.CapacityPoolSet{
		APIVersion: domain.APIVersionV1Alpha1, Kind: "CapacityPoolSet", Metadata: domain.ObjectMeta{Name: "prod-eu"},
		Spec: domain.CapacityPoolSetSpec{Tenant: "acme", Pools: []string{"aws-eu", "gcp-spot"}, PoolPriority: []domain.MarketTier{domain.TierReserved, domain.TierSpot}},
	})
	update(store.RatePath("gcp-spot"), domain.PoolRate{
		APIVersion: domain.APIVersionV1Alpha1, Kind: "PoolRate", Metadata: domain.ObjectMeta{Name: "rate-gcp"},
		Spec: domain.PoolRateSpec{Pool: "gcp-spot", Currency: "USD", VCPUHourlyUSD: 0.01, MemoryGiBHourlyUSD: 0.002, Source: "bootstrap", UpdatedAt: now},
	})
	workload := domain.WorkloadCapacity{
		APIVersion: domain.APIVersionV1Alpha1, Kind: "WorkloadCapacity",
		Metadata: domain.ObjectMeta{Name: "checkout", Annotations: map[string]string{"guardian.strata.io/joins": "postgres"}},
		Spec: domain.WorkloadCapacitySpec{
			Tenant: "acme", Partition: "prod", Intent: "serve", Service: "checkout", Namespace: "commerce", DeploymentName: "checkout",
			PoolSet: "prod-eu", HomePool: "aws-eu", Shape: domain.ResourceShape{CPUMillicores: 1000, MemoryBytes: 1 << 30},
			Bounds:      domain.CapacityBounds{MinReplicas: 1, MaxReplicas: 10},
			Triggers:    domain.SpilloverTriggers{UtilizationWatermark: 0.7, PendingPodTimeoutSec: 75},
			Constraints: domain.PlacementConstraints{MaxCrossCloudRTTMs: 500},
			Hysteresis:  domain.HysteresisPolicy{MinSavingsRatio: 0.15, DwellSeconds: 900, DrainTimeoutSec: 60},
		},
	}
	update(store.WorkloadPath("acme", "prod", "checkout"), workload)
	ctrl := New(st)
	ctrl.SetNow(func() time.Time { return now })
	if err := ctrl.UpsertSupply(ctx, domain.SupplySnapshot{
		Pool: "aws-eu", ClusterName: "cluster-aws", ObservedAt: now,
		AllocatableCPU: 2000, RequestedCPU: 1000, AllocatableMemBytes: 2 << 30, RequestedMemBytes: 1 << 30,
		Workloads: []domain.WorkloadSupply{{Tenant: "acme", Partition: "prod", Service: "checkout", DesiredReplicas: 5, ReadyReplicas: 1}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := ctrl.UpsertSupply(ctx, domain.SupplySnapshot{
		Pool: "gcp-spot", ClusterName: "cluster-gcp", ObservedAt: now,
		AllocatableCPU: 100000, RequestedCPU: 0, AllocatableMemBytes: 100 << 30, RequestedMemBytes: 0,
		Workloads: []domain.WorkloadSupply{{Tenant: "acme", Partition: "prod", Service: "checkout", DesiredReplicas: 5, ReadyReplicas: 1}},
	}); err != nil {
		t.Fatal(err)
	}
	ctrl.DownstreamChecker = guard.DownstreamCheckerFunc(func(context.Context, guard.DownstreamCheckRequest) (guard.DownstreamHealth, error) {
		return guard.DownstreamHealth{Healthy: false, BreachingSLO: []string{"postgres"}, Detail: "postgres SLO breaching"}, nil
	})
	plans, err := ctrl.ReconcileAll(ctx)
	if err != nil || len(plans) != 1 {
		t.Fatalf("reconcile = %+v err=%v", plans, err)
	}
	for _, a := range plans[0].Allocations {
		if a.Pool == "gcp-spot" {
			t.Fatalf("downstream-unhealthy gate should block gcp spillover: %+v", plans[0].Allocations)
		}
	}
	found := false
	for _, c := range plans[0].Trace.Candidates {
		if c.Pool == "gcp-spot" && c.RejectionReason == domain.RejectDownstreamUnhealthy {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected DOWNSTREAM_UNHEALTHY rejection: %+v", plans[0].Trace.Candidates)
	}
}

func TestControllerGatewayCooldownsAndSimulate(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	st := store.NewFS(t.TempDir())
	seedControllerStore(t, st, now)
	ctrl := New(st)
	ctrl.SetNow(func() time.Time { return now })
	if err := ctrl.RecordGatewayUsage(ctx, []GatewayUsageEvent{
		{GatewayID: "gw1", Pool: "aws-eu", StatusCode: 429, InputTokens: 10, OutputTokens: 5},
		{GatewayID: "gw1", Pool: "gcp-eu", StatusCode: 503},
	}); err != nil {
		t.Fatal(err)
	}
	cd := ctrl.ActiveCooldowns()
	if len(cd) != 2 || cd[0] != "aws-eu" || cd[1] != "gcp-eu" {
		t.Fatalf("cooldowns = %v", cd)
	}
	now = now.Add(2 * time.Minute)
	if len(ctrl.ActiveCooldowns()) != 0 {
		t.Fatalf("cooldowns should expire: %v", ctrl.ActiveCooldowns())
	}
	if err := ctrl.UpsertSupply(ctx, domain.SupplySnapshot{
		Pool: "aws-eu", ClusterName: "cluster-aws", ObservedAt: now,
		AllocatableCPU: 5000, RequestedCPU: 1000, AllocatableMemBytes: 5 << 30, RequestedMemBytes: 1 << 30,
		Workloads: []domain.WorkloadSupply{{Tenant: "acme", Partition: "prod", Service: "checkout", DesiredReplicas: 3, ReadyReplicas: 1}},
	}); err != nil {
		t.Fatal(err)
	}
	plan, err := ctrl.Simulate(ctx, "acme/prod/checkout", []string{"aws-eu"}, 2, false)
	if err != nil {
		t.Fatalf("Simulate: %v", err)
	}
	found := false
	for _, c := range plan.Trace.Candidates {
		if c.Pool == "aws-eu" && c.RejectionReason == domain.RejectUnreachable {
			found = true
		}
	}
	if !found {
		t.Fatalf("simulate missing rejected pool: %+v", plan.Trace.Candidates)
	}
}

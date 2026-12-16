package optimizer

import (
	"testing"
	"time"

	"github.com/radryc/atlas/internal/domain"
)

func testNow() time.Time { return time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC) }

func k8sPool(name, cloud, region string, tier domain.MarketTier) domain.CapacityPool {
	return domain.CapacityPool{
		APIVersion: domain.APIVersionV1Alpha1,
		Kind:       "CapacityPool",
		Metadata:   domain.ObjectMeta{Name: name, Labels: map[string]string{"env": "prod"}},
		Spec: domain.CapacityPoolSpec{
			Kind:       domain.PoolKindKubernetes,
			Cloud:      cloud,
			Region:     region,
			MarketTier: tier,
			Kubernetes: &domain.K8sPoolSpec{
				PusherRef:       "k8s-" + name,
				ClusterName:     "cluster-" + name,
				IngressEndpoint: "https://" + name + ".strata.internal:443",
				TLSSAN:          "spiffe://strata/cluster/cluster-" + name + "/pool/" + name,
			},
			Enabled: true,
		},
	}
}

func rateFor(pool string, vcpu, mem float64, egress map[string]float64, now time.Time) domain.PoolRate {
	return domain.PoolRate{
		APIVersion: domain.APIVersionV1Alpha1,
		Kind:       "PoolRate",
		Metadata:   domain.ObjectMeta{Name: "rate-" + pool},
		Spec: domain.PoolRateSpec{
			Pool:               pool,
			Currency:           "USD",
			VCPUHourlyUSD:      vcpu,
			MemoryGiBHourlyUSD: mem,
			EgressUSDPerGBTo:   egress,
			Source:             "bootstrap",
			UpdatedAt:          now.Add(-time.Hour),
		},
	}
}

func supplyFor(pool string, allocCPU, reqCPU, allocMem, reqMem int64, ready, pending int, now time.Time) domain.SupplySnapshot {
	return domain.SupplySnapshot{
		Pool:                pool,
		ClusterName:         "cluster-" + pool,
		ObservedAt:          now,
		AllocatableCPU:      allocCPU,
		RequestedCPU:        reqCPU,
		AllocatableMemBytes: allocMem,
		RequestedMemBytes:   reqMem,
		Workloads: []domain.WorkloadSupply{{
			Tenant:           "acme",
			Partition:        "prod",
			Service:          "checkout",
			DesiredReplicas:  10,
			ReadyReplicas:    ready,
			PendingReplicas:  pending,
			ObservedReleases: []string{"v2"},
		}},
	}
}

func baseWorkload() domain.WorkloadCapacity {
	return domain.WorkloadCapacity{
		APIVersion: domain.APIVersionV1Alpha1,
		Kind:       "WorkloadCapacity",
		Metadata:   domain.ObjectMeta{Name: "checkout"},
		Spec: domain.WorkloadCapacitySpec{
			Tenant:            "acme",
			Partition:         "prod",
			Intent:            "serve",
			Service:           "checkout",
			Namespace:         "commerce",
			DeploymentName:    "checkout",
			PoolSet:           "prod-eu",
			HomePool:          "aws-reserved",
			Strategy:          "locality-first-waterfall",
			VersionSkewPolicy: "strict",
			Shape: domain.ResourceShape{
				CPUMillicores:    1000,
				MemoryBytes:      1024 * 1024 * 1024,
				EstEgressGBPerHr: 10,
			},
			Bounds: domain.CapacityBounds{
				MinReplicas:         2,
				MaxReplicas:         20,
				MinWarmPerSpillPool: 0,
				MaxHourlySpendUSD:   0,
				MaxScaleStepPerMin:  0,
			},
			Triggers: domain.SpilloverTriggers{
				UtilizationWatermark: 0.70,
				PendingPodTimeoutSec: 75,
			},
			Constraints: domain.PlacementConstraints{
				MaxCrossCloudRTTMs: 500,
			},
			Hysteresis: domain.HysteresisPolicy{
				MinSavingsRatio: 0.15,
				DwellSeconds:    900,
				DrainTimeoutSec: 60,
			},
		},
	}
}

func baseScenario() *Scenario {
	now := testNow()
	gib := int64(1024 * 1024 * 1024)
	pools := []domain.CapacityPool{
		k8sPool("aws-reserved", "aws", "eu-west-1", domain.TierReserved),
		k8sPool("onprem-fra", "onprem", "dc-fra-1", domain.TierOnPrem),
		k8sPool("gcp-spot", "gcp", "europe-west1", domain.TierSpot),
		k8sPool("gcp-spot-b", "gcp", "europe-west2", domain.TierSpot),
	}
	rates := []domain.PoolRate{
		rateFor("aws-reserved", 0.05, 0.005, map[string]float64{"europe-west1": 0.10, "europe-west2": 0.12}, now),
		rateFor("onprem-fra", 0.02, 0.003, map[string]float64{"europe-west1": 0.02}, now),
		rateFor("gcp-spot", 0.01, 0.002, nil, now),
		rateFor("gcp-spot-b", 0.05, 0.01, nil, now),
	}
	supply := []domain.SupplySnapshot{
		supplyFor("aws-reserved", 3000, 1000, 5*gib, gib, 1, 0, now),
		supplyFor("onprem-fra", 2000, 2000, 10*gib, 10*gib, 2, 0, now),
		supplyFor("gcp-spot", 100000, 1000, 100*gib, gib, 1, 0, now),
		supplyFor("gcp-spot-b", 100000, 1000, 100*gib, gib, 1, 0, now),
	}
	sc := &Scenario{
		Workload:        baseWorkload(),
		PoolSet:         domain.CapacityPoolSet{APIVersion: domain.APIVersionV1Alpha1, Kind: "CapacityPoolSet", Metadata: domain.ObjectMeta{Name: "prod-eu"}, Spec: domain.CapacityPoolSetSpec{Tenant: "acme", Pools: []string{"aws-reserved", "onprem-fra", "gcp-spot", "gcp-spot-b"}, PoolPriority: []domain.MarketTier{domain.TierReserved, domain.TierOnPrem, domain.TierSpot, domain.TierOnDemand, domain.TierAPI}}},
		Pools:           pools,
		Rates:           rates,
		Supply:          supply,
		ExpectedRelease: "v2",
		Now:             now,
	}
	sc.Commitments = []domain.Commitment{{
		APIVersion: domain.APIVersionV1Alpha1,
		Kind:       "Commitment",
		Metadata:   domain.ObjectMeta{Name: "onprem-commit"},
		Spec: domain.CommitmentSpec{
			Pool:         "onprem-fra",
			ReservedVCPU: 3,
			ExpiresAt:    now.Add(24 * time.Hour),
		},
	}}
	return sc
}

func allocationTarget(plan domain.PlacementPlan, pool string) int {
	for _, a := range plan.Allocations {
		if a.Pool == pool {
			return a.TargetReplicas
		}
	}
	return 0
}

func allocation(plan domain.PlacementPlan, pool string) (domain.PoolAllocation, bool) {
	for _, a := range plan.Allocations {
		if a.Pool == pool {
			return a, true
		}
	}
	return domain.PoolAllocation{}, false
}

func candidate(plan domain.PlacementPlan, pool string) (domain.CandidateScore, bool) {
	for _, c := range plan.Trace.Candidates {
		if c.Pool == pool {
			return c, true
		}
	}
	return domain.CandidateScore{}, false
}

func TestDeterministicWaterfallPackingAndScoring(t *testing.T) {
	sc := baseScenario()
	sc.DesiredReplicas = 10
	in, err := sc.ToInput()
	if err != nil {
		t.Fatal(err)
	}
	plan, err := Optimize(in)
	if err != nil {
		t.Fatalf("optimize: %v", err)
	}
	if plan.Epoch != 1 {
		t.Fatalf("epoch = %d, want 1", plan.Epoch)
	}
	if got := allocationTarget(plan, "aws-reserved"); got != 3 {
		t.Fatalf("home target = %d, want 3", got)
	}
	if got := allocationTarget(plan, "onprem-fra"); got != 2 {
		t.Fatalf("onprem target = %d, want 2", got)
	}
	if got := allocationTarget(plan, "gcp-spot"); got != 5 {
		t.Fatalf("gcp-spot target = %d, want 5", got)
	}
	if got := allocationTarget(plan, "gcp-spot-b"); got != 0 {
		t.Fatalf("expensive spot should not be allocated, got %d", got)
	}
	if plan.State != domain.PlacementStateSpillingActive {
		t.Fatalf("state = %s, want SPILLING_ACTIVE", plan.State)
	}
	if len(plan.Allocations) != 3 || plan.Allocations[0].Pool != "aws-reserved" {
		t.Fatalf("unexpected allocations order: %+v", plan.Allocations)
	}
	weightSum := 0
	for _, a := range plan.Allocations {
		weightSum += a.TrafficWeight
	}
	if weightSum != 10000 {
		t.Fatalf("traffic weight sum = %d, want 10000", weightSum)
	}
	if a, _ := allocation(plan, "gcp-spot"); a.TrafficWeight != 5000 {
		t.Fatalf("gcp-spot weight = %d, want 5000", a.TrafficWeight)
	}
	onprem, ok := candidate(plan, "onprem-fra")
	if !ok || !onprem.Accepted {
		t.Fatalf("onprem candidate missing/rejected: %+v", onprem)
	}
	if onprem.CommitmentBonus <= 0 {
		t.Fatalf("expected commitment bonus on onprem, got %+v", onprem)
	}
	spot, _ := candidate(plan, "gcp-spot")
	spotB, _ := candidate(plan, "gcp-spot-b")
	if spot.TotalScore >= spotB.TotalScore {
		t.Fatalf("expected cheaper spot to rank first: %v >= %v", spot.TotalScore, spotB.TotalScore)
	}
	home, _ := allocation(plan, "aws-reserved")
	if home.EstHourlyUSD <= 0 {
		t.Fatal("expected home estimated spend")
	}
	if plan.Trace.EstimatedSpendUSD != plan.EstimatedHourlyUSD() {
		t.Fatalf("trace spend %v != plan spend %v", plan.Trace.EstimatedSpendUSD, plan.EstimatedHourlyUSD())
	}
}

func TestBudgetCapRejectsSpill(t *testing.T) {
	sc := baseScenario()
	sc.Workload.Spec.Bounds.MaxHourlySpendUSD = 0.4
	// Home packs 3 replicas at ~$0.165; only ~$0.235 remains, while onprem
	// costs ~$0.025/replica -> 2 fit, then spot cannot fit all residual.
	sc.DesiredReplicas = 10
	in, err := sc.ToInput()
	if err != nil {
		t.Fatal(err)
	}
	plan, err := Optimize(in)
	if err != nil {
		t.Fatalf("optimize: %v", err)
	}
	if plan.Trace.EstimatedSpendUSD > sc.Workload.Spec.Bounds.MaxHourlySpendUSD+1e-6 {
		t.Fatalf("spend %v exceeded cap %v", plan.Trace.EstimatedSpendUSD, sc.Workload.Spec.Bounds.MaxHourlySpendUSD)
	}
	spot, ok := candidate(plan, "gcp-spot")
	if !ok || spot.Accepted {
		t.Fatalf("expected spot candidate rejected by budget cap: %+v", spot)
	}
	if spot.RejectionReason != domain.RejectBudgetCap {
		t.Fatalf("spot rejection = %s, want BUDGET_CAP", spot.RejectionReason)
	}
}

func TestScaleVelocityCapClampsTarget(t *testing.T) {
	sc := baseScenario()
	sc.Workload.Spec.Bounds.MaxScaleStepPerMin = 2
	// Emergency utilization trigger bypasses steady-state hysteresis so the
	// velocity clamp itself is observable. Give home enough capacity that the
	// safe watermark cap (70% of 5 = 3) does not mask the velocity clamp.
	sc.Supply[0].Workloads[0].AvgCPUUtilization = 0.85
	sc.Supply[0].AllocatableCPU = 5000
	in, err := sc.ToInput()
	if err != nil {
		t.Fatal(err)
	}
	prev := domain.PlacementPlan{
		Epoch:       4,
		WorkloadKey: "acme/prod/checkout",
		GeneratedAt: testNow().Add(-time.Minute),
		DwellUntil:  testNow().Add(15 * time.Minute),
		State:       domain.PlacementStateSteadyLocal,
		Allocations: []domain.PoolAllocation{{Pool: "aws-reserved", TargetReplicas: 1, TrafficWeight: 10000, State: domain.PoolHealthy, EstHourlyUSD: 0.055}},
		Trace:       domain.DecisionTrace{Epoch: 4, Timestamp: testNow().Add(-time.Minute), Trigger: "steady", Summary: "initial"},
	}
	if err := prev.Validate(); err != nil {
		t.Fatal(err)
	}
	in.PreviousPlan = &prev
	plan, err := Optimize(in)
	if err != nil {
		t.Fatalf("optimize: %v", err)
	}
	if plan.Epoch != 5 {
		t.Fatalf("epoch = %d, want 5", plan.Epoch)
	}
	if got := allocationTarget(plan, "aws-reserved"); got != 3 {
		t.Fatalf("home target = %d, want 3 (1+2 max step)", got)
	}
	if got := allocationTarget(plan, "onprem-fra"); got != 2 {
		t.Fatalf("onprem target = %d, want 2 (0+2 max step)", got)
	}
	if got := allocationTarget(plan, "gcp-spot"); got != 2 {
		t.Fatalf("gcp-spot target = %d, want 2 (0+2 max step)", got)
	}
}

func TestHysteresisDoesNotBlockInitialAllocationOrScaling(t *testing.T) {
	now := testNow()
	// Previous plan from before this workload had any allocations.
	sc := baseScenario()
	sc.PreviousPlan = &domain.PlacementPlan{
		Epoch:       1,
		WorkloadKey: "acme/prod/checkout",
		GeneratedAt: now.Add(-time.Minute),
		DwellUntil:  now.Add(15 * time.Minute),
		State:       domain.PlacementStateSteadyLocal,
		Trace:       domain.DecisionTrace{Epoch: 1, Timestamp: now.Add(-time.Minute), Trigger: "steady"},
	}
	in, err := sc.ToInput()
	if err != nil {
		t.Fatal(err)
	}
	plan, err := Optimize(in)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Allocations) == 0 || allocationTarget(plan, "aws-reserved") == 0 {
		t.Fatalf("initial allocation should not be blocked by hysteresis: %+v", plan.Allocations)
	}

	// Previous plan had a single home replica; desired supply now requests 10.
	sc.PreviousPlan.Allocations = []domain.PoolAllocation{{Pool: "aws-reserved", TargetReplicas: 1, TrafficWeight: 10000, State: domain.PoolHealthy, EstHourlyUSD: 0.055}}
	in, err = sc.ToInput()
	if err != nil {
		t.Fatal(err)
	}
	plan, err = Optimize(in)
	if err != nil {
		t.Fatal(err)
	}
	if allocationTotal(plan.Allocations) <= 1 {
		t.Fatalf("scale-up should not be blocked by hysteresis: %+v", plan.Allocations)
	}
}

func TestHysteresisBlocksAndAllowsCostRebalance(t *testing.T) {
	makeScenario := func(cheapVCPU float64) (*Scenario, domain.PlacementPlan) {
		now := testNow()
		sc := &Scenario{
			Workload: baseWorkload(),
			PoolSet: domain.CapacityPoolSet{
				APIVersion: domain.APIVersionV1Alpha1, Kind: "CapacityPoolSet",
				Metadata: domain.ObjectMeta{Name: "prod-eu"},
				Spec: domain.CapacityPoolSetSpec{Tenant: "acme", Pools: []string{"aws-reserved", "gcp-spot", "gcp-spot-b"},
					PoolPriority: []domain.MarketTier{domain.TierReserved, domain.TierOnPrem, domain.TierSpot}},
			},
			Pools: []domain.CapacityPool{
				k8sPool("aws-reserved", "aws", "eu-west-1", domain.TierReserved),
				k8sPool("gcp-spot", "gcp", "europe-west1", domain.TierSpot),
				k8sPool("gcp-spot-b", "gcp", "europe-west2", domain.TierSpot),
			},
			Rates: []domain.PoolRate{
				rateFor("aws-reserved", 0.05, 0.005, nil, now),
				rateFor("gcp-spot", cheapVCPU, 0.003, nil, now),
				rateFor("gcp-spot-b", 0.20, 0.020, nil, now),
			},
			Supply: []domain.SupplySnapshot{
				supplyFor("aws-reserved", 3000, 1000, 5*(1<<30), 1<<30, 1, 0, now),
				supplyFor("gcp-spot", 100000, 1000, 100*(1<<30), 1<<30, 1, 0, now),
				supplyFor("gcp-spot-b", 100000, 1000, 100*(1<<30), 1<<30, 1, 0, now),
			},
			ExpectedRelease: "v2",
			Now:             now,
		}
		prev := domain.PlacementPlan{
			Epoch:       1,
			WorkloadKey: "acme/prod/checkout",
			GeneratedAt: now.Add(-20 * time.Minute),
			DwellUntil:  now.Add(10 * time.Minute),
			State:       domain.PlacementStateSpillingActive,
			Allocations: []domain.PoolAllocation{
				{Pool: "aws-reserved", TargetReplicas: 3, TrafficWeight: 3000, State: domain.PoolHealthy, EstHourlyUSD: 3 * 0.055},
				{Pool: "gcp-spot-b", TargetReplicas: 7, TrafficWeight: 7000, State: domain.PoolHealthy, EstHourlyUSD: 7 * 0.22},
			},
			Trace: domain.DecisionTrace{Epoch: 1, Timestamp: now.Add(-20 * time.Minute), Trigger: "steady", Summary: "previous expensive spill"},
		}
		return sc, prev
	}

	// Dwell not elapsed -> hold previous expensive plan.
	sc, prev := makeScenario(0.01)
	sc.PreviousPlan = &prev
	in, err := sc.ToInput()
	if err != nil {
		t.Fatal(err)
	}
	plan, err := Optimize(in)
	if err != nil {
		t.Fatal(err)
	}
	if allocationTarget(plan, "gcp-spot-b") != 7 || allocationTarget(plan, "gcp-spot") != 0 {
		t.Fatalf("dwell should hold previous spill; allocations=%+v", plan.Allocations)
	}

	// Dwell elapsed and >15% savings -> move to cheap spot.
	sc, prev = makeScenario(0.01)
	prev.DwellUntil = testNow().Add(-time.Minute)
	sc.PreviousPlan = &prev
	in, _ = sc.ToInput()
	plan, err = Optimize(in)
	if err != nil {
		t.Fatal(err)
	}
	if allocationTarget(plan, "gcp-spot") != 7 || allocationTarget(plan, "gcp-spot-b") != 0 {
		t.Fatalf("expected rebalance to cheap spot; allocations=%+v", plan.Allocations)
	}

	// Savings below MinSavingsRatio -> keep previous plan.
	sc, prev = makeScenario(0.19) // ~5% total savings because home cost is fixed
	prev.DwellUntil = testNow().Add(-time.Minute)
	sc.PreviousPlan = &prev
	in, _ = sc.ToInput()
	plan, err = Optimize(in)
	if err != nil {
		t.Fatal(err)
	}
	if allocationTarget(plan, "gcp-spot-b") != 7 || allocationTarget(plan, "gcp-spot") != 0 {
		t.Fatalf("low savings should hold previous spill; allocations=%+v", plan.Allocations)
	}
}

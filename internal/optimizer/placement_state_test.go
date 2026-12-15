package optimizer

import (
	"testing"
	"time"

	"github.com/radryc/atlas/internal/domain"
)

func TestReadyGatingHoldWeightZeroUntilReady(t *testing.T) {
	sc := baseScenario()
	sc.DesiredReplicas = 5
	// Limit home to 2 replicas and make spill not ready.
	sc.PoolSet.Spec.Pools = []string{"aws-reserved", "gcp-spot"}
	sc.PoolSet.Spec.PoolPriority = []domain.MarketTier{domain.TierReserved, domain.TierSpot}
	sc.Pools = []domain.CapacityPool{
		k8sPool("aws-reserved", "aws", "eu-west-1", domain.TierReserved),
		k8sPool("gcp-spot", "gcp", "europe-west1", domain.TierSpot),
	}
	sc.Rates = []domain.PoolRate{
		rateFor("aws-reserved", 0.05, 0.005, nil, testNow()),
		rateFor("gcp-spot", 0.01, 0.002, nil, testNow()),
	}
	sc.Commitments = nil
	sc.Supply = []domain.SupplySnapshot{
		supplyFor("aws-reserved", 1000, 0, 2*(1<<30), 0, 1, 0, testNow()),
		supplyFor("gcp-spot", 100000, 0, 100*(1<<30), 0, 0, 0, testNow()),
	}
	sc.Supply[1].Workloads[0].ReadyReplicas = 0
	sc.Supply[1].Workloads[0].ObservedReleases = []string{"v2"}
	in, err := sc.ToInput()
	if err != nil {
		t.Fatal(err)
	}
	plan, err := Optimize(in)
	if err != nil {
		t.Fatal(err)
	}
	if plan.State != domain.PlacementStatePreScalingSpill {
		t.Fatalf("state = %s, want PRE_SCALING_SPILL", plan.State)
	}
	spill, ok := allocation(plan, "gcp-spot")
	if !ok || spill.TargetReplicas != 3 || spill.TrafficWeight != 0 {
		t.Fatalf("spill should be pre-scaled with weight 0: %+v", spill)
	}
	home, ok := allocation(plan, "aws-reserved")
	if !ok || home.TrafficWeight != 10000 {
		t.Fatalf("home should keep 100%% weight until spill ready: %+v", home)
	}
	cand, _ := candidate(plan, "gcp-spot")
	if cand.ColdStartPenalty <= 0 {
		t.Fatalf("expected cold-start penalty for unready spill: %+v", cand)
	}

	// Once spill reports ready replicas, weights shift.
	sc.Supply[1].Workloads[0].ReadyReplicas = 3
	sc.Supply[1].RequestedCPU = 3000
	sc.Supply[1].RequestedMemBytes = 3 * (1 << 30)
	in, _ = sc.ToInput()
	plan2, err := Optimize(in)
	if err != nil {
		t.Fatal(err)
	}
	if plan2.State != domain.PlacementStateSpillingActive {
		t.Fatalf("state = %s, want SPILLING_ACTIVE", plan2.State)
	}
	spill2, _ := allocation(plan2, "gcp-spot")
	if spill2.TrafficWeight != 6000 {
		t.Fatalf("spill weight = %d, want 6000", spill2.TrafficWeight)
	}
}

func TestDrainBackStateMachine(t *testing.T) {
	sc := baseScenario()
	sc.DesiredReplicas = 5
	sc.PoolSet.Spec.Pools = []string{"aws-reserved", "gcp-spot"}
	sc.PoolSet.Spec.PoolPriority = []domain.MarketTier{domain.TierReserved, domain.TierSpot}
	sc.Pools = []domain.CapacityPool{
		k8sPool("aws-reserved", "aws", "eu-west-1", domain.TierReserved),
		k8sPool("gcp-spot", "gcp", "europe-west1", domain.TierSpot),
	}
	sc.Rates = []domain.PoolRate{
		rateFor("aws-reserved", 0.05, 0.005, nil, testNow()),
		rateFor("gcp-spot", 0.01, 0.002, nil, testNow()),
	}
	sc.Commitments = nil
	sc.Supply = []domain.SupplySnapshot{
		supplyFor("aws-reserved", 100000, 0, 100*(1<<30), 0, 1, 0, testNow()),
		supplyFor("gcp-spot", 100000, 3000, 100*(1<<30), 3*(1<<30), 3, 0, testNow()),
	}
	sc.Workload.Spec.Bounds.MinWarmPerSpillPool = 1
	now := testNow()
	prev := domain.PlacementPlan{
		Epoch:       3,
		WorkloadKey: "acme/prod/checkout",
		GeneratedAt: now.Add(-time.Minute),
		DwellUntil:  now.Add(-time.Second),
		State:       domain.PlacementStateSpillingActive,
		Allocations: []domain.PoolAllocation{
			{Pool: "aws-reserved", TargetReplicas: 2, TrafficWeight: 4000, State: domain.PoolHealthy, EstHourlyUSD: 0.11},
			{Pool: "gcp-spot", TargetReplicas: 3, TrafficWeight: 6000, State: domain.PoolHealthy, EstHourlyUSD: 0.036},
		},
		Trace: domain.DecisionTrace{Epoch: 3, Timestamp: now.Add(-time.Minute), Trigger: "steady", Summary: "spilling"},
	}
	sc.PreviousPlan = &prev
	in, err := sc.ToInput()
	if err != nil {
		t.Fatal(err)
	}
	plan, err := Optimize(in)
	if err != nil {
		t.Fatal(err)
	}
	if plan.State != domain.PlacementStateDrainingBack {
		t.Fatalf("state = %s, want DRAINING_BACK", plan.State)
	}
	spill, _ := allocation(plan, "gcp-spot")
	if spill.TrafficWeight != 0 || spill.TargetReplicas != 3 {
		t.Fatalf("draining back must zero weight but keep target: %+v", spill)
	}
	if plan.DwellUntil.Before(now.Add(59 * time.Second)) {
		t.Fatalf("drain timeout not reflected in DwellUntil: %v", plan.DwellUntil)
	}

	// Second tick after drain timeout completes drain-back.
	in2, err := sc.ToInput()
	if err != nil {
		t.Fatal(err)
	}
	in2.Now = plan.DwellUntil.Add(time.Second)
	for name, sup := range in2.Supply {
		sup.ObservedAt = in2.Now
		in2.Supply[name] = sup
	}
	in2.PreviousPlan = &plan
	plan2, err := Optimize(in2)
	if err != nil {
		t.Fatal(err)
	}
	if plan2.State != domain.PlacementStateSteadyLocal {
		t.Fatalf("state = %s, want STEADY_LOCAL", plan2.State)
	}
	spill2, ok := allocation(plan2, "gcp-spot")
	if ok && spill2.TargetReplicas != 1 {
		t.Fatalf("spill should scale to minWarm=1, got %d", spill2.TargetReplicas)
	}
	if got := allocationTarget(plan2, "aws-reserved"); got != 5 {
		t.Fatalf("home should take all desired replicas after drain-back, got %d", got)
	}
}

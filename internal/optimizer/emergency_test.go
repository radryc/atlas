package optimizer

import (
	"strings"
	"testing"
	"time"

	"github.com/radryc/atlas/internal/domain"
)

func TestStockoutTriggersImmediateReactionAndBypassesHysteresis(t *testing.T) {
	sc := baseScenario()
	sc.DesiredReplicas = 10
	// Mark home as stocked out.
	sc.Supply[0].StockoutSignals = []string{"InsufficientInstanceCapacity"}
	// Provide a future dwell prev plan to prove emergency triggers bypass it.
	prev := domain.PlacementPlan{
		Epoch:       9,
		WorkloadKey: "acme/prod/checkout",
		GeneratedAt: testNow().Add(-time.Minute),
		DwellUntil:  testNow().Add(15 * time.Minute),
		State:       domain.PlacementStateSpillingActive,
		Allocations: []domain.PoolAllocation{
			{Pool: "aws-reserved", TargetReplicas: 3, TrafficWeight: 3000, State: domain.PoolHealthy, EstHourlyUSD: 0.165},
			{Pool: "gcp-spot-b", TargetReplicas: 7, TrafficWeight: 7000, State: domain.PoolHealthy, EstHourlyUSD: 1.54},
		},
		Trace: domain.DecisionTrace{Epoch: 9, Timestamp: testNow().Add(-time.Minute), Trigger: "steady", Summary: "old"},
	}
	if err := prev.Validate(); err != nil {
		t.Fatal(err)
	}
	sc.PreviousPlan = &prev
	in, err := sc.ToInput()
	if err != nil {
		t.Fatal(err)
	}
	plan, err := Optimize(in)
	if err != nil {
		t.Fatalf("optimize: %v", err)
	}
	if plan.Trace.Trigger != "stockout" {
		t.Fatalf("trigger = %q, want stockout", plan.Trace.Trigger)
	}
	if plan.Epoch != 10 {
		t.Fatalf("epoch = %d, want 10", plan.Epoch)
	}
	home, ok := candidate(plan, "aws-reserved")
	if !ok || home.Accepted || home.RejectionReason != domain.RejectStockoutCooldown {
		t.Fatalf("home should be rejected STOCKOUT_COOLDOWN: %+v", home)
	}
	if allocationTarget(plan, "aws-reserved") != 0 {
		t.Fatalf("stocked-out home must not receive replicas")
	}
	if got := allocationTarget(plan, "gcp-spot"); got != 8 {
		t.Fatalf("emergency spill target gcp-spot = %d, want 8", got)
	}
	if got := allocationTarget(plan, "onprem-fra"); got != 2 {
		t.Fatalf("emergency spill target onprem = %d, want 2", got)
	}
	if plan.State != domain.PlacementStateSpillingActive {
		t.Fatalf("state = %s, want SPILLING_ACTIVE", plan.State)
	}
}

func TestPreemptionAndPendingTimeoutTriggers(t *testing.T) {
	sc := baseScenario()
	sc.DesiredReplicas = 10
	sc.Supply[0].PreemptionNotices = 1
	in, err := sc.ToInput()
	if err != nil {
		t.Fatal(err)
	}
	plan, err := Optimize(in)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Trace.Trigger != "preemption" {
		t.Fatalf("trigger = %q, want preemption", plan.Trace.Trigger)
	}
	home, _ := candidate(plan, "aws-reserved")
	if home.Accepted || home.RejectionReason != domain.RejectStockoutCooldown || !strings.Contains(home.RejectionDetail, "preempt") {
		t.Fatalf("preempting home should be excluded: %+v", home)
	}

	sc2 := baseScenario()
	sc2.DesiredReplicas = 10
	sc2.Supply[0].Workloads[0].AvgCPUUtilization = 0.85
	sc2.Supply[0].Workloads[0].MaxPendingAgeSec = 120
	in2, err := sc2.ToInput()
	if err != nil {
		t.Fatal(err)
	}
	plan2, err := Optimize(in2)
	if err != nil {
		t.Fatal(err)
	}
	if plan2.Trace.Trigger != "pending_timeout" {
		t.Fatalf("trigger = %q, want pending_timeout", plan2.Trace.Trigger)
	}
	if plan2.State != domain.PlacementStateSpillingActive && plan2.State != domain.PlacementStatePreScalingSpill {
		t.Fatalf("expected spill allocation for pending timeout, state=%s allocs=%+v", plan2.State, plan2.Allocations)
	}
}

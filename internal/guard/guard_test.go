package guard

import (
	"testing"
	"time"

	"github.com/radryc/atlas/internal/domain"
)

func TestSpendCapAndScaleVelocity(t *testing.T) {
	if !SpendAllowed(10, 0) {
		t.Fatal("zero cap should disable spend guard")
	}
	if SpendAllowed(10.01, 10) {
		t.Fatal("projected spend above cap should be rejected")
	}
	if got := AffordableReplicas(10, 3); got != 3 {
		t.Fatalf("AffordableReplicas = %d, want 3", got)
	}
	if got := ClampScale(2, 10, 3); got != 5 {
		t.Fatalf("ClampScale up = %d, want 5", got)
	}
	if got := ClampScale(5, 0, 2); got != 3 {
		t.Fatalf("ClampScale down = %d, want 3", got)
	}
	if got := ClampScale(5, 10, 0); got != 10 {
		t.Fatalf("ClampScale disabled = %d, want 10", got)
	}
}

func TestFreezeAndDownstreamGate(t *testing.T) {
	res := Evaluate(Policy{Freeze: true, FreezeReason: "release window"}, Snapshot{})
	if !res.Frozen {
		t.Fatal("expected frozen decision")
	}
	if !res.hasReason(domain.RejectFrozen) {
		t.Fatalf("missing FROZEN reason: %v", res.Reasons)
	}

	blocked := Evaluate(Policy{DownstreamUnhealthy: true}, Snapshot{})
	if !blocked.DownstreamBlocked || !blocked.hasReason(domain.RejectDownstreamUnhealthy) {
		t.Fatal("downstream unhealthy should block spillover when local is not saturated")
	}
	allowed := Evaluate(Policy{DownstreamUnhealthy: true, LocalSaturated: true}, Snapshot{})
	if allowed.DownstreamBlocked {
		t.Fatal("saturated local workload should still allow spillover")
	}
}

func (r Result) hasReason(reason domain.RejectionReason) bool {
	for _, got := range r.Reasons {
		if got == reason {
			return true
		}
	}
	return false
}

func TestSpendBudgetAndVelocityResult(t *testing.T) {
	res := Evaluate(Policy{MaxHourlySpendUSD: 5, MaxScaleStepPerMin: 2}, Snapshot{
		HourlyCostUSD:   8,
		CurrentTargets:  map[string]int{"a": 2},
		ProposedTargets: map[string]int{"a": 10},
	})
	if !res.BudgetExceeded || !res.hasReason(domain.RejectBudgetCap) {
		t.Fatalf("expected BUDGET_CAP, got %+v", res)
	}
	if !res.ScaleClamped || res.Targets["a"] != 4 {
		t.Fatalf("expected clamped target 4, got %+v", res.Targets)
	}
}

func TestNegativeFeedbackBreakerTripsAfterTwoWindows(t *testing.T) {
	b := NewBreaker(Policy{Error5xxBaseline: 0.01})
	t0 := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)
	if b.Observe(WindowObservation{At: t0, Error5xxRate: 0.04}) {
		t.Fatal("should not trip after one window")
	}
	if !b.Observe(WindowObservation{At: t0.Add(15 * time.Second), Error5xxRate: 0.05}) {
		t.Fatal("expected breaker to trip after two consecutive windows")
	}
	if !b.Tripped() || b.ConsecutiveWindows() != 2 {
		t.Fatalf("unexpected breaker state: tripped=%v consecutive=%d", b.Tripped(), b.ConsecutiveWindows())
	}
	res := Evaluate(Policy{}, Snapshot{BreakerTripped: true})
	if !res.Frozen || !res.hasReason(domain.RejectFrozen) {
		t.Fatal("tripped breaker must freeze guardrail state")
	}
	b.Reset()
	if b.Tripped() {
		t.Fatal("reset should clear breaker")
	}
}

func TestBreakerReliefAndWindowSpacing(t *testing.T) {
	b := NewBreaker(Policy{Error5xxBaseline: 0.01})
	t0 := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)
	if b.Observe(WindowObservation{At: t0, Error5xxRate: 0.05, UtilizationRelief: true}) {
		t.Fatal("utilization relief must not trip breaker")
	}
	if b.Observe(WindowObservation{At: t0, Error5xxRate: 0.05}) {
		t.Fatal("overlapping windows must not count twice")
	}
	if b.ConsecutiveWindows() != 0 {
		b.Observe(WindowObservation{At: t0.Add(15 * time.Second), Error5xxRate: 0.05})
		if b.ConsecutiveWindows() != 1 {
			t.Fatalf("consecutive = %d, want 1", b.ConsecutiveWindows())
		}
	}
	if b.Observe(WindowObservation{At: t0.Add(30 * time.Second), Error5xxRate: 0.01}) {
		t.Fatal("healthy window should reset consecutive counter")
	}
	if b.ConsecutiveWindows() != 0 {
		t.Fatal("healthy window should reset counter")
	}
}

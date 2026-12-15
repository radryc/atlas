// Package guard implements Atlas safety guardrails: hard spend/velocity caps,
// deploy freeze, Guardian joins downstream-health gate, and the 5xx
// negative-feedback circuit breaker.
package guard

import (
	"fmt"
	"time"

	"github.com/radryc/atlas/internal/domain"
)

const (
	DefaultError5xxAbsDelta   = 0.02
	DefaultError5xxMultiplier = 2.0
	Default5xxWindows         = 2
	Default5xxWindowDuration  = 15 * time.Second
)

type Policy struct {
	MaxHourlySpendUSD  float64
	MaxScaleStepPerMin int

	Freeze              bool
	FreezeReason        string
	DownstreamUnhealthy bool
	LocalSaturated      bool

	Error5xxBaseline   float64
	Error5xxAbsDelta   float64
	Error5xxMultiplier float64
	Required5xxWindows int
	Error5xxWindow     time.Duration
}

func (p Policy) effectiveError5xxAbsDelta() float64 {
	if p.Error5xxAbsDelta <= 0 {
		return DefaultError5xxAbsDelta
	}
	return p.Error5xxAbsDelta
}

func (p Policy) effectiveError5xxMultiplier() float64 {
	if p.Error5xxMultiplier <= 0 {
		return DefaultError5xxMultiplier
	}
	return p.Error5xxMultiplier
}

func (p Policy) effectiveRequired5xxWindows() int {
	if p.Required5xxWindows <= 0 {
		return Default5xxWindows
	}
	return p.Required5xxWindows
}

func (p Policy) effectiveError5xxWindow() time.Duration {
	if p.Error5xxWindow <= 0 {
		return Default5xxWindowDuration
	}
	return p.Error5xxWindow
}

// ErrorThreshold returns the 5xx rate at which a window counts as a breaker
// violation.
func (p Policy) ErrorThreshold() float64 {
	abs := p.Error5xxBaseline + p.effectiveError5xxAbsDelta()
	rel := p.Error5xxBaseline * p.effectiveError5xxMultiplier()
	if rel > abs {
		return rel
	}
	return abs
}

type WindowObservation struct {
	At                time.Time
	Error5xxRate      float64
	UtilizationRelief bool
}

// Breaker tracks consecutive 15s windows of elevated 5xx without utilization
// relief. Once tripped it stays tripped until Reset (operator unfreeze or a
// fresh baseline).
type Breaker struct {
	policy      Policy
	windows     []WindowObservation
	consecutive int
	tripped     bool
	lastAt      time.Time
}

func NewBreaker(p Policy) *Breaker { return &Breaker{policy: p} }

func (b *Breaker) Observe(w WindowObservation) bool {
	if b.tripped {
		return true
	}
	window := b.policy.effectiveError5xxWindow()
	if !b.lastAt.IsZero() && !w.At.IsZero() && w.At.Sub(b.lastAt) < window {
		return false
	}
	if !b.lastAt.IsZero() && !w.At.IsZero() && !w.At.After(b.lastAt) {
		return false
	}
	if !w.At.IsZero() {
		b.lastAt = w.At
	}
	threshold := b.policy.ErrorThreshold()
	if w.Error5xxRate >= threshold && !w.UtilizationRelief {
		b.consecutive++
		b.windows = append(b.windows, w)
		if b.consecutive >= b.policy.effectiveRequired5xxWindows() {
			b.tripped = true
		}
	} else {
		b.consecutive = 0
		b.windows = b.windows[:0]
	}
	return b.tripped
}

func (b *Breaker) Tripped() bool { return b.tripped }

func (b *Breaker) Reset() {
	b.tripped = false
	b.consecutive = 0
	b.windows = nil
	b.lastAt = time.Time{}
}

func (b *Breaker) ConsecutiveWindows() int { return b.consecutive }

// SpendAllowed reports whether projected hourly spend is within the cap.
// A non-positive cap disables the guard.
func SpendAllowed(projectedHourlyUSD, maxHourlySpendUSD float64) bool {
	if maxHourlySpendUSD <= 0 {
		return true
	}
	return projectedHourlyUSD <= maxHourlySpendUSD+1e-9
}

// AffordableReplicas returns how many replicas at unitHourlyUSD fit in the
// remaining budget. A negative result means the cap is disabled.
func AffordableReplicas(remainingBudgetUSD, unitHourlyUSD float64) int {
	if remainingBudgetUSD < 0 {
		return 0
	}
	if unitHourlyUSD <= 1e-12 {
		return int(^uint(0) >> 1)
	}
	return int((remainingBudgetUSD + 1e-9) / unitHourlyUSD)
}

// ClampScale enforces the per-minute replica velocity cap. A non-positive
// maxStep disables the clamp.
func ClampScale(previousTarget, target, maxStep int) int {
	if target < 0 {
		target = 0
	}
	if previousTarget < 0 {
		previousTarget = 0
	}
	if maxStep <= 0 {
		return target
	}
	delta := target - previousTarget
	if delta > maxStep {
		return previousTarget + maxStep
	}
	if delta < -maxStep {
		return previousTarget - maxStep
	}
	return target
}

type Snapshot struct {
	Now            time.Time
	Freeze         bool
	FreezeReason   string
	BreakerTripped bool
	HourlyCostUSD  float64

	CurrentTargets  map[string]int
	ProposedTargets map[string]int
}

type Result struct {
	Frozen            bool
	FreezeReason      string
	BreakerTripped    bool
	BudgetExceeded    bool
	DownstreamBlocked bool
	Reasons           []domain.RejectionReason
	Details           []string
	Targets           map[string]int
	ScaleClamped      bool
	TargetClamps      map[string]int
}

func (r *Result) addReason(reason domain.RejectionReason, detail string) {
	for _, existing := range r.Reasons {
		if existing == reason {
			return
		}
	}
	r.Reasons = append(r.Reasons, reason)
	if detail != "" {
		r.Details = append(r.Details, detail)
	}
}

// Evaluate combines the guardrail decisions for one optimization cycle.
func Evaluate(policy Policy, snap Snapshot) Result {
	res := Result{Targets: map[string]int{}, TargetClamps: map[string]int{}}

	if policy.Freeze || snap.Freeze || snap.BreakerTripped {
		res.Frozen = true
		res.BreakerTripped = snap.BreakerTripped
		res.FreezeReason = snap.FreezeReason
		if res.FreezeReason == "" {
			res.FreezeReason = policy.FreezeReason
		}
		if snap.BreakerTripped {
			res.FreezeReason = "5xx negative-feedback circuit breaker tripped"
			res.addReason(domain.RejectFrozen, res.FreezeReason)
		} else {
			if res.FreezeReason == "" {
				res.FreezeReason = "capacity freeze active"
			}
			res.addReason(domain.RejectFrozen, res.FreezeReason)
		}
	}

	if policy.DownstreamUnhealthy && !policy.LocalSaturated {
		res.DownstreamBlocked = true
		res.addReason(domain.RejectDownstreamUnhealthy, "downstream Guardian joins dependency unhealthy; local workload not saturated")
	}

	if !SpendAllowed(snap.HourlyCostUSD, policy.MaxHourlySpendUSD) {
		res.BudgetExceeded = true
		res.addReason(domain.RejectBudgetCap, fmt.Sprintf("projected hourly spend $%.4f exceeds cap $%.4f", snap.HourlyCostUSD, policy.MaxHourlySpendUSD))
	}

	for pool, target := range snap.ProposedTargets {
		prev := snap.CurrentTargets[pool]
		clamped := ClampScale(prev, target, policy.MaxScaleStepPerMin)
		res.Targets[pool] = clamped
		if clamped != target {
			res.ScaleClamped = true
			res.TargetClamps[pool] = clamped
		}
	}
	return res
}

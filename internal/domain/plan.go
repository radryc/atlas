package domain

import (
	"math"
	"time"
)

const (
	PlacementStateSteadyLocal     = "STEADY_LOCAL"
	PlacementStatePreScalingSpill = "PRE_SCALING_SPILL"
	PlacementStateSpillingActive  = "SPILLING_ACTIVE"
	PlacementStateDrainingBack    = "DRAINING_BACK"
	PlacementStateFrozenGuardrail = "FROZEN_GUARDRAIL"
	PlacementStateFailStatic      = "FAIL_STATIC"
)

type PoolAllocation struct {
	Pool           string          `yaml:"pool" json:"pool"`
	TargetReplicas int             `yaml:"targetReplicas" json:"targetReplicas"`
	TrafficWeight  int             `yaml:"trafficWeight" json:"trafficWeight"`
	State          PoolHealthState `yaml:"state" json:"state"`
	EstHourlyUSD   float64         `yaml:"estHourlyUsd" json:"estHourlyUsd"`
}

type CandidateScore struct {
	Pool             string          `yaml:"pool" json:"pool"`
	Accepted         bool            `yaml:"accepted" json:"accepted"`
	RejectionReason  RejectionReason `yaml:"rejectionReason,omitempty" json:"rejectionReason,omitempty"`
	RejectionDetail  string          `yaml:"rejectionDetail,omitempty" json:"rejectionDetail,omitempty"`
	ComputeCostUSD   float64         `yaml:"computeCostUsd" json:"computeCostUsd"`
	EgressCostUSD    float64         `yaml:"egressCostUsd" json:"egressCostUsd"`
	RTTPenalty       float64         `yaml:"rttPenalty" json:"rttPenalty"`
	ColdStartPenalty float64         `yaml:"coldStartPenalty" json:"coldStartPenalty"`
	CommitmentBonus  float64         `yaml:"commitmentBonus" json:"commitmentBonus"`
	TotalScore       float64         `yaml:"totalScore" json:"totalScore"`
}

type DecisionTrace struct {
	Epoch             int64            `yaml:"epoch" json:"epoch"`
	Timestamp         time.Time        `yaml:"timestamp" json:"timestamp"`
	Trigger           string           `yaml:"trigger" json:"trigger"`
	ExpectedRelease   string           `yaml:"expectedRelease" json:"expectedRelease"`
	EstimatedSpendUSD float64          `yaml:"estimatedSpendUsd" json:"estimatedSpendUsd"`
	Candidates        []CandidateScore `yaml:"candidates" json:"candidates"`
	Summary           string           `yaml:"summary" json:"summary"`
}

type PlacementPlan struct {
	Epoch       int64            `yaml:"epoch" json:"epoch"`
	WorkloadKey string           `yaml:"workloadKey" json:"workloadKey"`
	GeneratedAt time.Time        `yaml:"generatedAt" json:"generatedAt"`
	DwellUntil  time.Time        `yaml:"dwellUntil" json:"dwellUntil"`
	State       string           `yaml:"state" json:"state"`
	Allocations []PoolAllocation `yaml:"allocations" json:"allocations"`
	Trace       DecisionTrace    `yaml:"trace" json:"trace"`
}

func (p *PlacementPlan) EstimatedHourlyUSD() float64 {
	var total float64
	for _, a := range p.Allocations {
		total += a.EstHourlyUSD
	}
	return total
}

// SameDecision reports whether two plans represent the same actionable
// placement decision. Epoch, timestamps, dwell windows and candidate scoring
// noise are intentionally ignored so steady reconciles do not create new
// epochs or decision-timeline events when nothing placement-relevant changed.
func (p PlacementPlan) SameDecision(other PlacementPlan) bool {
	if p.WorkloadKey != other.WorkloadKey || p.State != other.State {
		return false
	}
	if p.Trace.Trigger != other.Trace.Trigger ||
		p.Trace.ExpectedRelease != other.Trace.ExpectedRelease ||
		p.Trace.Summary != other.Trace.Summary {
		return false
	}
	if len(p.Allocations) != len(other.Allocations) {
		return false
	}
	for i := range p.Allocations {
		a, b := p.Allocations[i], other.Allocations[i]
		if a.Pool != b.Pool ||
			a.TargetReplicas != b.TargetReplicas ||
			a.TrafficWeight != b.TrafficWeight ||
			a.State != b.State ||
			math.Abs(a.EstHourlyUSD-b.EstHourlyUSD) > 1e-6 {
			return false
		}
	}
	return true
}

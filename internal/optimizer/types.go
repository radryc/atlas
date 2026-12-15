package optimizer

import (
	"time"

	"github.com/radryc/atlas/internal/domain"
)

const (
	DefaultMaxCrossCloudRTTMs = 250.0
	DefaultHeartbeatTimeout   = 30 * time.Second
	CrossCloudEgressDefault   = 0.0
	ColdStartPenaltyUSD       = 0.10
	CommitmentBonusRatio      = 0.80
)

type ScoringWeights struct {
	RTT        float64 `yaml:"rtt" json:"rtt"`
	ColdStart  float64 `yaml:"coldStart" json:"coldStart"`
	Commitment float64 `yaml:"commitment" json:"commitment"`
}

func DefaultScoringWeights() ScoringWeights {
	return ScoringWeights{RTT: 0.05, ColdStart: 1.0, Commitment: 1.0}
}

func (w ScoringWeights) normalized() ScoringWeights {
	out := DefaultScoringWeights()
	if w.RTT != 0 {
		out.RTT = w.RTT
	}
	if w.ColdStart != 0 {
		out.ColdStart = w.ColdStart
	}
	if w.Commitment != 0 {
		out.Commitment = w.Commitment
	}
	return out
}

// GuardState carries the runtime guardrail inputs discovered by atlasd /
// observers. Policy limits come from WorkloadCapacity.Spec.Bounds.
type GuardState struct {
	Freeze              bool   `yaml:"freeze" json:"freeze"`
	FreezeReason        string `yaml:"freezeReason,omitempty" json:"freezeReason,omitempty"`
	DownstreamUnhealthy bool   `yaml:"downstreamUnhealthy" json:"downstreamUnhealthy"`
	LocalSaturated      bool   `yaml:"localSaturated" json:"localSaturated"`
	BreakerTripped      bool   `yaml:"breakerTripped" json:"breakerTripped"`
}

type Input struct {
	Workload        domain.WorkloadCapacity
	PoolSet         domain.CapacityPoolSet
	Pools           []domain.CapacityPool
	Rates           map[string]domain.PoolRate
	Commitments     map[string][]domain.Commitment
	Supply          map[string]domain.SupplySnapshot
	ExpectedRelease string
	PreviousRelease string
	OutOfSyncPools  map[string]bool
	PoolStates      map[string]domain.PoolHealthState
	DesiredReplicas int
	PreviousPlan    *domain.PlacementPlan
	Weights         ScoringWeights
	Guard           GuardState
	Now             time.Time
}

type poolContext struct {
	name    string
	pool    domain.CapacityPool
	hasPool bool

	supply    domain.SupplySnapshot
	hasSupply bool
	workload  *domain.WorkloadSupply
	state     domain.PoolHealthState
	rate      domain.PoolRate
	hasRate   bool

	score          domain.CandidateScore
	fit            int
	accepted       bool
	rejectedReason domain.RejectionReason
	rejectedDetail string
	unitSpendUSD   float64
	selectedTarget int
	weight         int
}

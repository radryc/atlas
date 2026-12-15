package optimizer

import (
	"errors"
	"os"
	"time"

	"github.com/radryc/atlas/internal/domain"
	"gopkg.in/yaml.v3"
)

// Scenario is a self-contained offline mock snapshot used by atlasctl
// simulate/explain and unit tests.
type Scenario struct {
	Workload        domain.WorkloadCapacity           `yaml:"workload" json:"workload"`
	PoolSet         domain.CapacityPoolSet            `yaml:"poolSet" json:"poolSet"`
	Pools           []domain.CapacityPool             `yaml:"pools" json:"pools"`
	Rates           []domain.PoolRate                 `yaml:"rates" json:"rates"`
	Commitments     []domain.Commitment               `yaml:"commitments,omitempty" json:"commitments,omitempty"`
	Supply          []domain.SupplySnapshot           `yaml:"supply" json:"supply"`
	ExpectedRelease string                            `yaml:"expectedRelease,omitempty" json:"expectedRelease,omitempty"`
	PreviousRelease string                            `yaml:"previousRelease,omitempty" json:"previousRelease,omitempty"`
	OutOfSyncPools  []string                          `yaml:"outOfSyncPools,omitempty" json:"outOfSyncPools,omitempty"`
	PoolStates      map[string]domain.PoolHealthState `yaml:"poolStates,omitempty" json:"poolStates,omitempty"`
	DesiredReplicas int                               `yaml:"desiredReplicas,omitempty" json:"desiredReplicas,omitempty"`
	PreviousPlan    *domain.PlacementPlan             `yaml:"previousPlan,omitempty" json:"previousPlan,omitempty"`
	Weights         *ScoringWeights                   `yaml:"weights,omitempty" json:"weights,omitempty"`
	Guard           GuardState                        `yaml:"guard,omitempty" json:"guard,omitempty"`
	Now             time.Time                         `yaml:"now,omitempty" json:"now,omitempty"`
}

func LoadScenario(path string) (*Scenario, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var sc Scenario
	if err := yaml.Unmarshal(data, &sc); err != nil {
		return nil, err
	}
	if err := sc.Validate(); err != nil {
		return nil, err
	}
	return &sc, nil
}

func (s *Scenario) Validate() error {
	if s == nil {
		return errors.New("scenario is nil")
	}
	if err := s.Workload.Validate(); err != nil {
		return err
	}
	if err := s.PoolSet.Validate(); err != nil {
		return err
	}
	for i := range s.Pools {
		if err := s.Pools[i].Validate(); err != nil {
			return err
		}
	}
	for i := range s.Rates {
		if err := s.Rates[i].Validate(); err != nil {
			return err
		}
	}
	for i := range s.Commitments {
		if err := s.Commitments[i].Validate(); err != nil {
			return err
		}
	}
	for i := range s.Supply {
		if err := s.Supply[i].Validate(); err != nil {
			return err
		}
	}
	if s.PreviousPlan != nil {
		if err := s.PreviousPlan.Validate(); err != nil {
			return err
		}
	}
	return nil
}

func (s *Scenario) ToInput() (Input, error) {
	if err := s.Validate(); err != nil {
		return Input{}, err
	}
	in := Input{
		Workload:        s.Workload.Normalized(),
		PoolSet:         s.PoolSet,
		Pools:           s.Pools,
		Rates:           map[string]domain.PoolRate{},
		Commitments:     map[string][]domain.Commitment{},
		Supply:          map[string]domain.SupplySnapshot{},
		ExpectedRelease: s.ExpectedRelease,
		PreviousRelease: s.PreviousRelease,
		OutOfSyncPools:  map[string]bool{},
		PoolStates:      map[string]domain.PoolHealthState{},
		DesiredReplicas: s.DesiredReplicas,
		PreviousPlan:    s.PreviousPlan,
		Guard:           s.Guard,
		Now:             s.Now,
		Weights:         DefaultScoringWeights(),
	}
	for _, r := range s.Rates {
		in.Rates[r.Spec.Pool] = r
	}
	for _, c := range s.Commitments {
		in.Commitments[c.Spec.Pool] = append(in.Commitments[c.Spec.Pool], c)
	}
	for _, sup := range s.Supply {
		in.Supply[sup.Pool] = sup
	}
	for _, p := range s.OutOfSyncPools {
		in.OutOfSyncPools[p] = true
	}
	for k, v := range s.PoolStates {
		in.PoolStates[k] = v
	}
	if s.Weights != nil {
		in.Weights = *s.Weights
	}
	if in.Now.IsZero() {
		in.Now = time.Now().UTC()
	}
	return in, nil
}

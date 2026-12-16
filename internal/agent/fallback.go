package agent

import (
	"context"
	"errors"
	"time"

	"github.com/radryc/atlas/internal/domain"
	"github.com/radryc/atlas/internal/optimizer"
)

// FallbackConfig carries cached/static placement inputs so a surviving
// atlas-agent can recompute a plan locally from peer-gossiped supply snapshots
// during an atlasd outage.
type FallbackConfig struct {
	Workload        domain.WorkloadCapacity          `yaml:"workload" json:"workload"`
	PoolSet         domain.CapacityPoolSet           `yaml:"poolSet" json:"poolSet"`
	Pools           []domain.CapacityPool            `yaml:"pools" json:"pools"`
	Rates           map[string]domain.PoolRate       `yaml:"rates" json:"rates"`
	Commitments     map[string][]domain.Commitment   `yaml:"commitments,omitempty" json:"commitments,omitempty"`
	Supply          map[string]domain.SupplySnapshot `yaml:"supply,omitempty" json:"supply,omitempty"`
	OutOfSyncPools  map[string]bool                  `yaml:"outOfSyncPools,omitempty" json:"outOfSyncPools,omitempty"`
	ExpectedRelease string                           `yaml:"expectedRelease,omitempty" json:"expectedRelease,omitempty"`
	PreviousRelease string                           `yaml:"previousRelease,omitempty" json:"previousRelease,omitempty"`
	PreviousPlan    *domain.PlacementPlan            `yaml:"previousPlan,omitempty" json:"previousPlan,omitempty"`
	Guard           optimizer.GuardState             `yaml:"guard,omitempty" json:"guard,omitempty"`
	Now             time.Time                        `yaml:"now,omitempty" json:"now,omitempty"`
}

// PlanFallback computes a fresh PlacementPlan from local + gossiped supply.
// FailStaticWithFallback enters fail-static mode. When fallbackCfg and peer
// gossip are available it computes a fresh local plan from local+peer supply
// and applies it (respecting observe/active mode); otherwise it returns the
// cached last plan.
func (a *Agent) FailStaticWithFallback(ctx context.Context, fallbackCfg *FallbackConfig) (*domain.PlacementPlan, error) {
	cached, cacheErr := a.FailStatic()
	if fallbackCfg == nil || a.Gossip == nil {
		return cached, cacheErr
	}
	cfg := *fallbackCfg
	prev := cfg.PreviousPlan
	if prev == nil {
		if p := a.LastPlan(); p != nil {
			prev = p
		} else if cached != nil {
			prev = cached
		}
	}
	cfg.PreviousPlan = prev
	if cfg.Now.IsZero() {
		cfg.Now = a.nowUTC()
	}
	plan, err := PlanFallback(ctx, cfg, a.Gossip)
	if err != nil {
		if cacheErr == nil {
			return cached, nil
		}
		return nil, err
	}
	// Apply the fallback plan through the normal monotonic/observe-aware path.
	if err := a.HandlePlan(ctx, &plan); err != nil {
		return nil, err
	}
	a.mu.Lock()
	a.failStatic = true
	a.mu.Unlock()
	return &plan, nil
}

func PlanFallback(ctx context.Context, cfg FallbackConfig, gossip *GossipNode) (domain.PlacementPlan, error) {
	if err := ctx.Err(); err != nil {
		return domain.PlacementPlan{}, err
	}
	supplyMap := map[string]domain.SupplySnapshot{}
	for pool, snap := range cfg.Supply {
		supplyMap[pool] = snap
	}
	if gossip != nil {
		for pool, snap := range gossip.CollectSupply(ctx) {
			supplyMap[pool] = snap
		}
	}
	if len(supplyMap) == 0 {
		return domain.PlacementPlan{}, errors.New("agent fallback: no supply snapshots available")
	}
	now := cfg.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	return optimizer.Optimize(optimizer.Input{
		Workload:        cfg.Workload,
		PoolSet:         cfg.PoolSet,
		Pools:           cfg.Pools,
		Rates:           cfg.Rates,
		Commitments:     cfg.Commitments,
		Supply:          supplyMap,
		ExpectedRelease: cfg.ExpectedRelease,
		PreviousRelease: cfg.PreviousRelease,
		OutOfSyncPools:  cfg.OutOfSyncPools,
		PreviousPlan:    cfg.PreviousPlan,
		Guard:           cfg.Guard,
		Now:             now,
	})
}

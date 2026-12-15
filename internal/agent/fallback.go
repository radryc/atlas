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
	Workload        domain.WorkloadCapacity
	PoolSet         domain.CapacityPoolSet
	Pools           []domain.CapacityPool
	Rates           map[string]domain.PoolRate
	Commitments     map[string][]domain.Commitment
	Supply          map[string]domain.SupplySnapshot
	OutOfSyncPools  map[string]bool
	ExpectedRelease string
	PreviousRelease string
	PreviousPlan    *domain.PlacementPlan
	Guard           optimizer.GuardState
	Now             time.Time
}

// PlanFallback computes a fresh PlacementPlan from local + gossiped supply.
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

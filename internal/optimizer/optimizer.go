package optimizer

import (
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/radryc/atlas/internal/domain"
	"github.com/radryc/atlas/internal/guard"
)

// Optimize runs the deterministic five-stage Atlas placement pipeline for one
// workload and returns a complete PlacementPlan with DecisionTrace.
func Optimize(in Input) (domain.PlacementPlan, error) {
	w := in.Workload.Normalized()
	if err := w.Validate(); err != nil {
		return domain.PlacementPlan{}, fmt.Errorf("invalid workload: %w", err)
	}
	if err := in.PoolSet.Validate(); err != nil {
		return domain.PlacementPlan{}, fmt.Errorf("invalid pool set: %w", err)
	}
	if in.PoolSet.Metadata.Name != "" && w.Spec.PoolSet != in.PoolSet.Metadata.Name {
		return domain.PlacementPlan{}, fmt.Errorf("workload poolSet %q does not match poolset %q", w.Spec.PoolSet, in.PoolSet.Metadata.Name)
	}
	for i := range in.Pools {
		if err := in.Pools[i].Validate(); err != nil {
			return domain.PlacementPlan{}, fmt.Errorf("invalid pool %q: %w", in.Pools[i].Metadata.Name, err)
		}
	}
	for name, r := range in.Rates {
		if err := r.Validate(); err != nil {
			return domain.PlacementPlan{}, fmt.Errorf("invalid rate %q: %w", name, err)
		}
	}
	for name, list := range in.Commitments {
		for i := range list {
			if err := list[i].Validate(); err != nil {
				return domain.PlacementPlan{}, fmt.Errorf("invalid commitment %q: %w", name, err)
			}
		}
	}
	for name, sup := range in.Supply {
		if err := sup.Validate(); err != nil {
			return domain.PlacementPlan{}, fmt.Errorf("invalid supply snapshot %q: %w", name, err)
		}
	}

	now := in.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	weights := in.Weights.normalized()
	poolDefs := map[string]domain.CapacityPool{}
	for _, p := range in.Pools {
		poolDefs[p.Metadata.Name] = p
	}
	poolNames := resolvePoolNames(in.PoolSet, in.Pools)
	if len(poolNames) == 0 {
		return domain.PlacementPlan{}, fmt.Errorf("poolset %q resolves to no pools", in.PoolSet.Metadata.Name)
	}
	if _, ok := poolDefs[w.Spec.HomePool]; !ok {
		return domain.PlacementPlan{}, fmt.Errorf("homePool %q is not defined", w.Spec.HomePool)
	}
	if !containsString(poolNames, w.Spec.HomePool) {
		return domain.PlacementPlan{}, fmt.Errorf("homePool %q is not a member of poolSet %q", w.Spec.HomePool, in.PoolSet.Metadata.Name)
	}

	epoch := int64(1)
	if in.PreviousPlan != nil && in.PreviousPlan.Epoch >= epoch {
		epoch = in.PreviousPlan.Epoch + 1
	}

	// Build per-pool contexts from definitions, supply snapshots and rates.
	contexts := map[string]*poolContext{}
	for _, name := range poolNames {
		ctx := &poolContext{name: name}
		if p, ok := poolDefs[name]; ok {
			ctx.pool = p
			ctx.hasPool = true
		}
		if sup, ok := in.Supply[name]; ok {
			ctx.supply = sup
			ctx.hasSupply = true
			for i := range ctx.supply.Workloads {
				ws := ctx.supply.Workloads[i]
				if ws.Tenant == w.Spec.Tenant && ws.Partition == w.Spec.Partition && ws.Service == w.Spec.Service {
					ctx.workload = &ws
					break
				}
			}
		}
		if r, ok := in.Rates[name]; ok {
			ctx.rate = r
			ctx.hasRate = true
		}
		var supPtr *domain.SupplySnapshot
		if ctx.hasSupply {
			supPtr = &ctx.supply
		}
		ctx.state = DerivePoolState(name, supPtr, ctx.workload, w, now, in.OutOfSyncPools[name], in.PoolStates[name])
		contexts[name] = ctx
	}

	trigger := DeriveTrigger(w, contexts, w.Spec.HomePool)
	frozen := in.Guard.Freeze || in.Guard.BreakerTripped
	freezeReason := in.Guard.FreezeReason
	if in.Guard.BreakerTripped {
		freezeReason = "5xx negative-feedback circuit breaker tripped"
	}
	if freezeReason == "" {
		freezeReason = "capacity freeze active"
	}
	downstreamBlocked := in.Guard.DownstreamUnhealthy && !in.Guard.LocalSaturated

	desired := desiredReplicas(in, w, contexts[w.Spec.HomePool])
	maxReplicas := w.Spec.Bounds.MaxReplicas
	if desired > maxReplicas {
		desired = maxReplicas
	}
	if desired < w.Spec.Bounds.MinReplicas {
		desired = w.Spec.Bounds.MinReplicas
	}
	if desired < 0 {
		desired = 0
	}

	// Stage 1: hard constraints, scoring, and capacity fit.
	homePoolDef := poolDefs[w.Spec.HomePool]
	homeRegion := homePoolDef.Spec.Region
	for _, name := range poolNames {
		ctx := contexts[name]
		ctx.score.Pool = name
		if !ctx.hasPool {
			reject(ctx, domain.RejectUnreachable, "pool definition not found")
		} else if !ctx.pool.Spec.Enabled {
			reject(ctx, domain.RejectDisabled, "pool is disabled")
		} else {
			switch ctx.state {
			case domain.PoolUnreachable:
				reject(ctx, domain.RejectUnreachable, "heartbeat missing or stale > 30s")
			case domain.PoolDraining:
				reject(ctx, domain.RejectDraining, "pool is draining")
			case domain.PoolStockoutCooldown:
				reject(ctx, domain.RejectStockoutCooldown, "pool is in stockout cooldown")
			case domain.PoolPreempting:
				reject(ctx, domain.RejectStockoutCooldown, "pool is preempting")
			case domain.PoolOutOfSync:
				reject(ctx, domain.RejectVersionSkew, "Guardian apply is OUT_OF_SYNC")
			}
		}
		if ctx.hasPool {
			if err := checkConstraints(ctx, w, homeRegion, now, in); err != nil {
				if ctx.rejectedReason == "" {
					ctx.rejectedReason = err.reason
					ctx.rejectedDetail = err.detail
				}
			}
			computeScore(ctx, w, in, homeRegion, weights, now)
			ctx.fit = capacityFit(ctx, w, desired, trigger, w.Spec.HomePool)
		}
		if ctx.rejectedReason == "" && name != w.Spec.HomePool {
			if frozen {
				ctx.rejectedReason = domain.RejectFrozen
				ctx.rejectedDetail = freezeReason
			} else if downstreamBlocked {
				ctx.rejectedReason = domain.RejectDownstreamUnhealthy
				ctx.rejectedDetail = "Guardian joins downstream dependency unhealthy and local workload is not saturated"
			}
		}
		ctx.accepted = ctx.rejectedReason == ""
		updateCandidate(ctx)
	}

	candidates := buildCandidates(contexts, poolNames)

	// FROZEN_GUARDRAIL: preserve healthy current replicas and halt scale-out.
	if frozen {
		dwell := dwellUntil(w, now)
		var allocations []domain.PoolAllocation
		var totalCost float64
		if in.PreviousPlan != nil {
			allocations = copyAllocations(in.PreviousPlan.Allocations)
			totalCost = totalCostOf(allocations)
		} else if home := contexts[w.Spec.HomePool]; home != nil && home.accepted && home.fit > 0 {
			target := minInt(desired, home.fit)
			if target > 0 {
				alloc := domain.PoolAllocation{
					Pool:           home.name,
					TargetReplicas: target,
					TrafficWeight:  10000,
					State:          home.state,
					EstHourlyUSD:   home.unitSpendUSD * float64(target),
				}
				allocations = []domain.PoolAllocation{alloc}
				totalCost = alloc.EstHourlyUSD
			}
		}
		plan := domain.PlacementPlan{
			Epoch:       epoch,
			WorkloadKey: workloadKey(w),
			GeneratedAt: now.UTC(),
			DwellUntil:  dwell,
			State:       domain.PlacementStateFrozenGuardrail,
			Allocations: allocations,
			Trace: domain.DecisionTrace{
				Epoch:             epoch,
				Timestamp:         now.UTC(),
				Trigger:           "guardrail_freeze",
				ExpectedRelease:   in.ExpectedRelease,
				EstimatedSpendUSD: totalCost,
				Candidates:        candidates,
				Summary:           "frozen: " + freezeReason + "; preserving current replicas and blocking spillover",
			},
		}
		if err := plan.Validate(); err != nil {
			return plan, fmt.Errorf("invalid frozen plan: %w", err)
		}
		return plan, nil
	}

	// Stage 5 drain-back checks run before normal allocation when home pressure
	// has receded.
	if plan, handled, err := tryDrainBack(in, w, contexts, poolNames, candidates, now, epoch, trigger); handled {
		return plan, err
	}

	// Stage 3 allocation: home first, then residual demand across tiers.
	allocMap := map[string]*domain.PoolAllocation{}
	var allocOrder []string
	totalCost := 0.0
	totalTargets := 0
	homeCtx := contexts[w.Spec.HomePool]
	if homeCtx != nil && homeCtx.accepted && homeCtx.fit > 0 && desired > 0 {
		target := minInt(desired, homeCtx.fit)
		capLimit := w.Spec.Bounds.MaxHourlySpendUSD
		if capLimit > 0 && homeCtx.unitSpendUSD > 0 {
			affordable := guard.AffordableReplicas(capLimit, homeCtx.unitSpendUSD)
			if target > affordable {
				target = affordable
			}
		}
		if target > 0 {
			alloc := &domain.PoolAllocation{
				Pool:           homeCtx.name,
				TargetReplicas: target,
				State:          homeCtx.state,
				EstHourlyUSD:   homeCtx.unitSpendUSD * float64(target),
			}
			allocMap[alloc.Pool] = alloc
			allocOrder = append(allocOrder, alloc.Pool)
			totalCost += alloc.EstHourlyUSD
			totalTargets += target
		}
	}
	residual := desired - totalTargets
	if residual > 0 && !downstreamBlocked {
		priorities := in.PoolSet.Spec.EffectivePoolPriority()
		for _, tier := range priorities {
			if residual <= 0 {
				break
			}
			var tierCtxs []*poolContext
			for _, name := range poolNames {
				ctx := contexts[name]
				if name == w.Spec.HomePool || !ctx.accepted || !ctx.hasPool {
					continue
				}
				if ctx.pool.Spec.MarketTier != tier {
					continue
				}
				tierCtxs = append(tierCtxs, ctx)
			}
			sort.SliceStable(tierCtxs, func(i, j int) bool {
				if math.Abs(tierCtxs[i].score.TotalScore-tierCtxs[j].score.TotalScore) > 1e-12 {
					return tierCtxs[i].score.TotalScore < tierCtxs[j].score.TotalScore
				}
				return tierCtxs[i].name < tierCtxs[j].name
			})
			for _, ctx := range tierCtxs {
				if residual <= 0 {
					break
				}
				if !ctx.accepted {
					continue
				}
				if ctx.fit <= 0 {
					continue
				}
				allocReplicas := minInt(residual, ctx.fit)
				capLimit := w.Spec.Bounds.MaxHourlySpendUSD
				if capLimit > 0 {
					remaining := capLimit - totalCost
					maxAfford := guard.AffordableReplicas(remaining, ctx.unitSpendUSD)
					if maxAfford <= 0 {
						ctx.accepted = false
						ctx.rejectedReason = domain.RejectBudgetCap
						ctx.rejectedDetail = fmt.Sprintf("hourly spend cap $%.4f reached before allocating %s", capLimit, ctx.name)
						updateCandidate(ctx)
						continue
					}
					if allocReplicas > maxAfford {
						allocReplicas = maxAfford
					}
				}
				if allocReplicas <= 0 {
					continue
				}
				alloc := &domain.PoolAllocation{
					Pool:           ctx.name,
					TargetReplicas: allocReplicas,
					State:          ctx.state,
					EstHourlyUSD:   ctx.unitSpendUSD * float64(allocReplicas),
				}
				allocMap[ctx.name] = alloc
				allocOrder = append(allocOrder, ctx.name)
				ctx.selectedTarget = allocReplicas
				totalCost += alloc.EstHourlyUSD
				totalTargets += allocReplicas
				residual -= allocReplicas
			}
		}
	}

	// Stage 4/guard: scale velocity and spend guardrails.
	policy := guard.Policy{
		MaxHourlySpendUSD:   w.Spec.Bounds.MaxHourlySpendUSD,
		MaxScaleStepPerMin:  w.Spec.Bounds.MaxScaleStepPerMin,
		Freeze:              in.Guard.Freeze,
		FreezeReason:        in.Guard.FreezeReason,
		DownstreamUnhealthy: in.Guard.DownstreamUnhealthy,
		LocalSaturated:      in.Guard.LocalSaturated,
	}
	currentTargets := map[string]int{}
	if in.PreviousPlan != nil {
		for _, a := range in.PreviousPlan.Allocations {
			currentTargets[a.Pool] = a.TargetReplicas
		}
	}
	proposedTargets := map[string]int{}
	for p, a := range allocMap {
		proposedTargets[p] = a.TargetReplicas
	}
	guardRes := guard.Evaluate(policy, guard.Snapshot{
		Now:             now,
		Freeze:          in.Guard.Freeze,
		FreezeReason:    in.Guard.FreezeReason,
		BreakerTripped:  in.Guard.BreakerTripped,
		HourlyCostUSD:   totalCost,
		CurrentTargets:  currentTargets,
		ProposedTargets: proposedTargets,
	})
	scaleClamped := false
	for pool, clamped := range guardRes.Targets {
		alloc := allocMap[pool]
		if alloc == nil || alloc.TargetReplicas == clamped {
			continue
		}
		unit := unitSpendForPool(contexts[pool], alloc)
		alloc.TargetReplicas = clamped
		alloc.EstHourlyUSD = unit * float64(clamped)
		scaleClamped = true
	}
	// Recompute totals after clamping and drop empty allocations.
	totalCost = 0
	totalTargets = 0
	for pool, alloc := range allocMap {
		if alloc.TargetReplicas <= 0 && alloc.TrafficWeight == 0 {
			delete(allocMap, pool)
			continue
		}
		totalCost += alloc.EstHourlyUSD
		totalTargets += alloc.TargetReplicas
	}
	allocOrder = allocOrder[:0]
	for pool := range allocMap {
		allocOrder = append(allocOrder, pool)
	}
	sort.Strings(allocOrder)
	if homeCtx != nil {
		if _, ok := allocMap[homeCtx.name]; ok {
			// Keep home first in output for readability/determinism.
			reordered := []string{homeCtx.name}
			for _, p := range allocOrder {
				if p != homeCtx.name {
					reordered = append(reordered, p)
				}
			}
			allocOrder = reordered
		}
	}

	// Ready-gated traffic weights (0..10000 basis points).
	sumEligibleTargets := 0
	eligible := map[string]bool{}
	for _, pool := range allocOrder {
		alloc := allocMap[pool]
		if alloc.TargetReplicas <= 0 {
			continue
		}
		ctx := contexts[pool]
		isReady := pool == w.Spec.HomePool || (ctx != nil && ctx.workload != nil && ctx.workload.ReadyReplicas > 0)
		if isReady {
			eligible[pool] = true
			sumEligibleTargets += alloc.TargetReplicas
		} else {
			alloc.TrafficWeight = 0
		}
	}
	if sumEligibleTargets > 0 {
		assigned := 0
		largest := ""
		for _, pool := range allocOrder {
			alloc := allocMap[pool]
			if !eligible[pool] {
				continue
			}
			weight := int(math.Round(float64(alloc.TargetReplicas) * 10000 / float64(sumEligibleTargets)))
			alloc.TrafficWeight = weight
			assigned += weight
			if largest == "" || alloc.TargetReplicas > allocMap[largest].TargetReplicas {
				largest = pool
			}
		}
		if largest != "" && assigned != 10000 {
			allocMap[largest].TrafficWeight += 10000 - assigned
		}
	}

	state := domain.PlacementStateSteadyLocal
	for _, pool := range allocOrder {
		if pool == w.Spec.HomePool {
			continue
		}
		alloc := allocMap[pool]
		if alloc.TargetReplicas > 0 {
			if alloc.TrafficWeight > 0 {
				state = domain.PlacementStateSpillingActive
			} else if state != domain.PlacementStateSpillingActive {
				state = domain.PlacementStatePreScalingSpill
			}
		}
	}

	allocations := make([]domain.PoolAllocation, 0, len(allocOrder))
	for _, pool := range allocOrder {
		alloc := allocMap[pool]
		// Refresh state from current observation.
		if ctx := contexts[pool]; ctx != nil {
			alloc.State = ctx.state
		}
		allocations = append(allocations, *alloc)
	}

	dwell := dwellUntil(w, now)
	extra := ""
	if scaleClamped {
		extra = "scale velocity cap clamped target changes"
	}

	// Stage 5 anti-thrash hysteresis for steady cost-only rebalancing. Only
	// compare plans that both carry allocations for the same total target
	// count: initial allocation from an empty plan and scale up/down changes
	// are not cost-only rebalances and must not be rolled back.
	prevAllocations := []domain.PoolAllocation(nil)
	if in.PreviousPlan != nil {
		prevAllocations = in.PreviousPlan.Allocations
	}
	if trigger == "steady" && in.PreviousPlan != nil &&
		in.PreviousPlan.State != domain.PlacementStateFrozenGuardrail &&
		in.PreviousPlan.State != domain.PlacementStateFailStatic &&
		len(prevAllocations) > 0 && len(allocations) > 0 &&
		allocationTotal(prevAllocations) == allocationTotal(allocations) &&
		!sameAllocations(allocations, prevAllocations) {
		prevCost := in.PreviousPlan.EstimatedHourlyUSD()
		savings := 0.0
		if prevCost > 1e-12 {
			savings = (prevCost - totalCost) / prevCost
		}
		dwellOK := !now.Before(in.PreviousPlan.DwellUntil)
		minRatio := w.Spec.Hysteresis.MinSavingsRatio
		if !(dwellOK && savings >= minRatio) {
			allocations = copyAllocations(in.PreviousPlan.Allocations)
			totalCost = prevCost
			totalTargets = 0
			for _, a := range allocations {
				totalTargets += a.TargetReplicas
			}
			state = in.PreviousPlan.State
			if in.PreviousPlan.DwellUntil.After(now) {
				dwell = in.PreviousPlan.DwellUntil
			}
			extra = fmt.Sprintf("cost-only rebalance blocked by hysteresis (savings %.2f%% < %.2f%% or dwell not elapsed)", savings*100, minRatio*100)
		}
	}

	// Refresh candidates after any budget rejections/clamps.
	for _, name := range poolNames {
		updateCandidate(contexts[name])
	}
	candidates = buildCandidates(contexts, poolNames)

	plan := domain.PlacementPlan{
		Epoch:       epoch,
		WorkloadKey: workloadKey(w),
		GeneratedAt: now.UTC(),
		DwellUntil:  dwell.UTC(),
		State:       state,
		Allocations: allocations,
		Trace: domain.DecisionTrace{
			Epoch:             epoch,
			Timestamp:         now.UTC(),
			Trigger:           trigger,
			ExpectedRelease:   in.ExpectedRelease,
			EstimatedSpendUSD: totalCost,
			Candidates:        candidates,
			Summary:           formatTriggerSummary(trigger, totalTargets, totalCost, extra),
		},
	}
	if err := plan.Validate(); err != nil {
		return plan, fmt.Errorf("optimizer produced invalid plan: %w", err)
	}
	return plan, nil
}

type constraintError struct {
	reason domain.RejectionReason
	detail string
}

func reject(ctx *poolContext, reason domain.RejectionReason, detail string) {
	if ctx.rejectedReason == "" {
		ctx.rejectedReason = reason
		ctx.rejectedDetail = detail
	}
}

func checkConstraints(ctx *poolContext, w domain.WorkloadCapacity, homeRegion string, now time.Time, in Input) *constraintError {
	p := ctx.pool
	c := w.Spec.Constraints
	for _, required := range c.RequiredResidency {
		found := false
		for _, tag := range p.Spec.ResidencyTags {
			if tag == required {
				found = true
				break
			}
		}
		if !found {
			return &constraintError{domain.RejectResidencyMismatch, fmt.Sprintf("pool residency tags %v missing required tag %q", p.Spec.ResidencyTags, required)}
		}
	}
	if len(c.AllowedRegions) > 0 && !containsString(c.AllowedRegions, p.Spec.Region) {
		return &constraintError{domain.RejectRegionDisallowed, fmt.Sprintf("region %q is not in allowedRegions %v", p.Spec.Region, c.AllowedRegions)}
	}
	if p.Metadata.Name != w.Spec.HomePool && ctx.hasSupply {
		maxRTT := c.MaxCrossCloudRTTMs
		if maxRTT <= 0 {
			maxRTT = DefaultMaxCrossCloudRTTMs
		}
		if rtt, ok := ctx.supply.MeasuredRTTFromHomeMs[w.Spec.HomePool]; ok && rtt > maxRTT {
			return &constraintError{domain.RejectMaxRTTExceeded, fmt.Sprintf("measured RTT %.1fms from %s exceeds max %.1fms", rtt, w.Spec.HomePool, maxRTT)}
		}
	}

	// Version-gating against Guardian release hashes.
	if in.OutOfSyncPools[p.Metadata.Name] {
		return &constraintError{domain.RejectVersionSkew, "Guardian apply failed (OUT_OF_SYNC)"}
	}
	if expected := in.ExpectedRelease; expected != "" {
		ws := ctx.workload
		observed := []string(nil)
		replicas := 0
		if ws != nil {
			observed = ws.ObservedReleases
			replicas = ws.ReadyReplicas + ws.PendingReplicas
		}
		matches := func(release string) bool {
			for _, got := range observed {
				if got == release {
					return true
				}
			}
			return false
		}
		ok := matches(expected)
		if !ok && w.Spec.VersionSkewPolicy == "allow-previous" && in.PreviousRelease != "" {
			ok = matches(in.PreviousRelease)
		}
		if !ok {
			// A pool scaled to zero is allowed if Guardian's last applied
			// manifest matched and the pool is not OUT_OF_SYNC.
			if replicas == 0 && len(observed) == 0 && !in.OutOfSyncPools[p.Metadata.Name] && ctx.state != domain.PoolOutOfSync {
				ok = true
			}
		}
		if !ok {
			detail := fmt.Sprintf("observed releases %s do not match expected %q", describeReleases(observed), expected)
			if w.Spec.VersionSkewPolicy == "allow-previous" && in.PreviousRelease != "" {
				detail += fmt.Sprintf(" or previous %q", in.PreviousRelease)
			}
			return &constraintError{domain.RejectVersionSkew, detail}
		}
	}
	return nil
}

func computeScore(ctx *poolContext, w domain.WorkloadCapacity, in Input, homeRegion string, weights ScoringWeights, now time.Time) {
	shape := w.Spec.Shape
	rate := ctx.rate
	vcpu := float64(shape.CPUMillicores) / 1000.0
	memGiB := float64(shape.MemoryBytes) / (1024 * 1024 * 1024)
	unitCost := vcpu*rate.Spec.VCPUHourlyUSD + memGiB*rate.Spec.MemoryGiBHourlyUSD + float64(shape.AccelCount)*rate.Spec.AccelHourlyUSD
	egress := 0.0
	if ctx.pool.Spec.Region != homeRegion && shape.EstEgressGBPerHr > 0 {
		if homeRate, ok := in.Rates[w.Spec.HomePool]; ok {
			egress = shape.EstEgressGBPerHr * homeRate.Spec.EgressUSDPerGBTo[ctx.pool.Spec.Region]
		}
	}
	rttPenalty := 0.0
	if ctx.name != w.Spec.HomePool && ctx.hasSupply {
		maxRTT := w.Spec.Constraints.MaxCrossCloudRTTMs
		if maxRTT <= 0 {
			maxRTT = DefaultMaxCrossCloudRTTMs
		}
		rtt := ctx.supply.MeasuredRTTFromHomeMs[w.Spec.HomePool]
		rttPenalty = weights.RTT * clamp01(rtt/maxRTT)
	}
	coldStart := 0.0
	ready := 0
	if ctx.workload != nil {
		ready = ctx.workload.ReadyReplicas
	}
	if ready <= 0 {
		coldStart = weights.ColdStart * ColdStartPenaltyUSD
	}
	bonus := 0.0
	if hasUnusedCommitment(in.Commitments[ctx.name], ctx.supply, ctx.hasSupply, shape, ctx.pool, now) {
		bonus = weights.Commitment * unitCost * CommitmentBonusRatio
	}
	total := unitCost + egress + rttPenalty + coldStart - bonus
	ctx.score.ComputeCostUSD = unitCost
	ctx.score.EgressCostUSD = egress
	ctx.score.RTTPenalty = rttPenalty
	ctx.score.ColdStartPenalty = coldStart
	ctx.score.CommitmentBonus = bonus
	ctx.score.TotalScore = total
	ctx.unitSpendUSD = unitCost + egress
}

func hasUnusedCommitment(commitments []domain.Commitment, supply domain.SupplySnapshot, hasSupply bool, shape domain.ResourceShape, pool domain.CapacityPool, now time.Time) bool {
	var reservedCPU, reservedMem float64
	var reservedAccel int
	for _, c := range commitments {
		if c.Spec.Pool != pool.Metadata.Name {
			continue
		}
		if !c.Spec.ExpiresAt.IsZero() && !c.Spec.ExpiresAt.After(now) {
			continue
		}
		reservedCPU += c.Spec.ReservedVCPU
		reservedMem += c.Spec.ReservedMemGiB
		reservedAccel += c.Spec.ReservedAccel
	}
	if reservedCPU == 0 && reservedMem == 0 && reservedAccel == 0 {
		return false
	}
	if !hasSupply {
		return true
	}
	if reservedCPU > 0 && float64(supply.RequestedCPU)/1000.0 < reservedCPU {
		return true
	}
	if reservedMem > 0 && float64(supply.RequestedMemBytes)/(1024*1024*1024) < reservedMem {
		return true
	}
	if reservedAccel > 0 && supply.RequestedAccel < reservedAccel {
		return true
	}
	return false
}

func capacityFit(ctx *poolContext, w domain.WorkloadCapacity, desired int, trigger, homePoolName string) int {
	if !ctx.hasPool || desired <= 0 {
		return 0
	}
	if ctx.pool.Spec.Kind == domain.PoolKindAPI {
		return desired
	}
	if !ctx.hasSupply {
		return 0
	}
	shape := w.Spec.Shape
	existing := 0
	if ctx.workload != nil {
		existing = ctx.workload.ReadyReplicas + ctx.workload.PendingReplicas
	}
	availableCPU := ctx.supply.AllocatableCPU
	if ctx.pool.Spec.CapacityCeiling.CPUMillicores > 0 && ctx.pool.Spec.CapacityCeiling.CPUMillicores < availableCPU {
		availableCPU = ctx.pool.Spec.CapacityCeiling.CPUMillicores
	}
	availableMem := ctx.supply.AllocatableMemBytes
	if ctx.pool.Spec.CapacityCeiling.MemoryBytes > 0 && ctx.pool.Spec.CapacityCeiling.MemoryBytes < availableMem {
		availableMem = ctx.pool.Spec.CapacityCeiling.MemoryBytes
	}
	availableAccel := ctx.supply.AllocatableAccel
	if ctx.pool.Spec.CapacityCeiling.AccelCount > 0 && ctx.pool.Spec.CapacityCeiling.AccelCount < availableAccel {
		availableAccel = ctx.pool.Spec.CapacityCeiling.AccelCount
	}
	headroom := desired + existing + 1024
	if shape.CPUMillicores > 0 {
		avail := availableCPU - ctx.supply.RequestedCPU
		if avail < 0 {
			avail = 0
		}
		headroom = minInt(headroom, int(avail/shape.CPUMillicores))
	}
	if shape.MemoryBytes > 0 {
		avail := availableMem - ctx.supply.RequestedMemBytes
		if avail < 0 {
			avail = 0
		}
		headroom = minInt(headroom, int(avail/shape.MemoryBytes))
	}
	if shape.AccelCount > 0 {
		avail := availableAccel - ctx.supply.RequestedAccel
		if avail < 0 {
			avail = 0
		}
		headroom = minInt(headroom, avail/shape.AccelCount)
	}
	totalFit := existing + headroom
	if ctx.name == homePoolName && (trigger == "utilization" || trigger == "pending_timeout") && ctx.state == domain.PoolConstrained {
		watermark := w.Normalized().Spec.Triggers.UtilizationWatermark
		safe := int(math.Floor(float64(totalFit) * watermark))
		if safe < 0 {
			safe = 0
		}
		if safe < totalFit {
			totalFit = safe
		}
	}
	if totalFit < 0 {
		totalFit = 0
	}
	return totalFit
}

func desiredReplicas(in Input, w domain.WorkloadCapacity, home *poolContext) int {
	if in.DesiredReplicas > 0 {
		return in.DesiredReplicas
	}
	if home != nil && home.workload != nil && home.workload.DesiredReplicas > 0 {
		return home.workload.DesiredReplicas
	}
	for _, sup := range in.Supply {
		for i := range sup.Workloads {
			ws := sup.Workloads[i]
			if ws.Tenant == w.Spec.Tenant && ws.Partition == w.Spec.Partition && ws.Service == w.Spec.Service && ws.DesiredReplicas > 0 {
				return ws.DesiredReplicas
			}
		}
	}
	if in.PreviousPlan != nil {
		total := 0
		for _, a := range in.PreviousPlan.Allocations {
			total += a.TargetReplicas
		}
		if total > 0 {
			return total
		}
	}
	return w.Spec.Bounds.MinReplicas
}

func resolvePoolNames(set domain.CapacityPoolSet, pools []domain.CapacityPool) []string {
	if len(set.Spec.Pools) > 0 {
		seen := map[string]bool{}
		var out []string
		for _, name := range set.Spec.Pools {
			if !seen[name] {
				seen[name] = true
				out = append(out, name)
			}
		}
		return out
	}
	var out []string
	for _, p := range pools {
		matches := true
		for k, v := range set.Spec.Selector {
			if p.Metadata.Labels[k] != v {
				matches = false
				break
			}
		}
		if matches {
			out = append(out, p.Metadata.Name)
		}
	}
	sort.Strings(out)
	return out
}

func updateCandidate(ctx *poolContext) {
	ctx.score.Accepted = ctx.accepted
	ctx.score.RejectionReason = ctx.rejectedReason
	ctx.score.RejectionDetail = ctx.rejectedDetail
}

func buildCandidates(contexts map[string]*poolContext, names []string) []domain.CandidateScore {
	out := make([]domain.CandidateScore, 0, len(names))
	sorted := make([]string, len(names))
	copy(sorted, names)
	sort.Strings(sorted)
	for _, name := range sorted {
		ctx := contexts[name]
		if ctx == nil {
			continue
		}
		out = append(out, ctx.score)
	}
	return out
}

func dwellUntil(w domain.WorkloadCapacity, now time.Time) time.Time {
	return now.UTC().Add(time.Duration(w.Spec.Hysteresis.DwellSeconds) * time.Second)
}

func totalCostOf(allocs []domain.PoolAllocation) float64 {
	total := 0.0
	for _, a := range allocs {
		total += a.EstHourlyUSD
	}
	return total
}

func copyAllocations(in []domain.PoolAllocation) []domain.PoolAllocation {
	out := make([]domain.PoolAllocation, len(in))
	copy(out, in)
	return out
}

func allocationTotal(in []domain.PoolAllocation) int {
	total := 0
	for _, a := range in {
		total += a.TargetReplicas
	}
	return total
}

func sameAllocations(a, b []domain.PoolAllocation) bool {
	if len(a) != len(b) {
		return false
	}
	type allocKey struct {
		Pool   string
		Target int
		Weight int
	}
	toMap := func(in []domain.PoolAllocation) map[string]allocKey {
		out := make(map[string]allocKey, len(in))
		for _, x := range in {
			out[x.Pool] = allocKey{Pool: x.Pool, Target: x.TargetReplicas, Weight: x.TrafficWeight}
		}
		return out
	}
	am, bm := toMap(a), toMap(b)
	for k, v := range am {
		if bm[k] != v {
			return false
		}
	}
	return true
}

func unitSpendForPool(ctx *poolContext, alloc *domain.PoolAllocation) float64 {
	if ctx != nil && ctx.unitSpendUSD > 0 {
		return ctx.unitSpendUSD
	}
	if alloc.TargetReplicas > 0 {
		return alloc.EstHourlyUSD / float64(alloc.TargetReplicas)
	}
	return 0
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func containsString(list []string, v string) bool {
	for _, item := range list {
		if item == v {
			return true
		}
	}
	return false
}

// tryDrainBack implements the two-step drain-back state transitions after home
// pressure recedes past (watermark - 0.15).
func tryDrainBack(in Input, w domain.WorkloadCapacity, contexts map[string]*poolContext, poolNames []string, candidates []domain.CandidateScore, now time.Time, epoch int64, trigger string) (domain.PlacementPlan, bool, error) {
	if trigger != "steady" || in.PreviousPlan == nil {
		return domain.PlacementPlan{}, false, nil
	}
	prev := in.PreviousPlan
	if prev.State == domain.PlacementStateFrozenGuardrail || prev.State == domain.PlacementStateFailStatic {
		return domain.PlacementPlan{}, false, nil
	}
	home := contexts[w.Spec.HomePool]
	hasSpill := false
	for _, a := range prev.Allocations {
		if a.Pool != w.Spec.HomePool && (a.TargetReplicas > 0 || a.TrafficWeight > 0) {
			hasSpill = true
			break
		}
	}
	if !hasSpill {
		return domain.PlacementPlan{}, false, nil
	}
	if home == nil || !home.accepted || home.fit <= 0 {
		return domain.PlacementPlan{}, false, nil
	}
	homeDesired := desiredReplicas(in, w, home)
	if homeDesired > w.Spec.Bounds.MaxReplicas {
		homeDesired = w.Spec.Bounds.MaxReplicas
	}
	if homeDesired < w.Spec.Bounds.MinReplicas {
		homeDesired = w.Spec.Bounds.MinReplicas
	}
	if home.fit < homeDesired {
		return domain.PlacementPlan{}, false, nil
	}
	homeUtil := 0.0
	if home.workload != nil {
		homeUtil = max64(home.workload.AvgCPUUtilization, home.workload.AvgMemUtilization)
	}
	threshold := w.Spec.Triggers.UtilizationWatermark - 0.15
	if threshold < 0 {
		threshold = 0
	}
	if homeUtil > threshold && prev.State != domain.PlacementStateDrainingBack {
		return domain.PlacementPlan{}, false, nil
	}
	// Rebuild candidates current (already updated by caller).
	dwell := dwellUntil(w, now)
	drainTimeout := time.Duration(w.Spec.Hysteresis.DrainTimeoutSec) * time.Second

	if prev.State != domain.PlacementStateDrainingBack {
		if now.Before(prev.DwellUntil) {
			// Pressure receded but dwell timer has not elapsed; hold spilling plan.
			allocs := copyAllocations(prev.Allocations)
			plan := domain.PlacementPlan{
				Epoch:       epoch,
				WorkloadKey: workloadKey(w),
				GeneratedAt: now.UTC(),
				DwellUntil:  prev.DwellUntil.UTC(),
				State:       prev.State,
				Allocations: allocs,
				Trace: domain.DecisionTrace{
					Epoch:             epoch,
					Timestamp:         now.UTC(),
					Trigger:           "steady",
					ExpectedRelease:   in.ExpectedRelease,
					EstimatedSpendUSD: totalCostOf(allocs),
					Candidates:        candidates,
					Summary:           fmt.Sprintf("steady: home pressure receded but dwell until %s has not elapsed; holding spill plan", prev.DwellUntil.UTC().Format(time.RFC3339)),
				},
			}
			return plan, true, plan.Validate()
		}
		// Step 1: zero spill weights, keep target replicas for drain timeout.
		allocs := copyAllocations(prev.Allocations)
		for i := range allocs {
			if allocs[i].Pool == w.Spec.HomePool {
				if allocs[i].TargetReplicas > 0 {
					allocs[i].TrafficWeight = 10000
				}
			} else {
				allocs[i].TrafficWeight = 0
			}
		}
		plan := domain.PlacementPlan{
			Epoch:       epoch,
			WorkloadKey: workloadKey(w),
			GeneratedAt: now.UTC(),
			DwellUntil:  now.UTC().Add(drainTimeout),
			State:       domain.PlacementStateDrainingBack,
			Allocations: allocs,
			Trace: domain.DecisionTrace{
				Epoch:             epoch,
				Timestamp:         now.UTC(),
				Trigger:           "steady",
				ExpectedRelease:   in.ExpectedRelease,
				EstimatedSpendUSD: totalCostOf(allocs),
				Candidates:        candidates,
				Summary:           "home recovered: draining spill traffic (weight=0) before scaling spill replicas down",
			},
		}
		return plan, true, plan.Validate()
	}

	// Already DRAINING_BACK.
	if now.Before(prev.DwellUntil) {
		allocs := copyAllocations(prev.Allocations)
		plan := domain.PlacementPlan{
			Epoch:       epoch,
			WorkloadKey: workloadKey(w),
			GeneratedAt: now.UTC(),
			DwellUntil:  prev.DwellUntil.UTC(),
			State:       domain.PlacementStateDrainingBack,
			Allocations: allocs,
			Trace: domain.DecisionTrace{
				Epoch:             epoch,
				Timestamp:         now.UTC(),
				Trigger:           "steady",
				ExpectedRelease:   in.ExpectedRelease,
				EstimatedSpendUSD: totalCostOf(allocs),
				Candidates:        candidates,
				Summary:           fmt.Sprintf("draining back: waiting for drain timeout until %s", prev.DwellUntil.UTC().Format(time.RFC3339)),
			},
		}
		return plan, true, plan.Validate()
	}
	// Step 2: scale spill replicas down to MinWarmPerSpillPool (or 0).
	minWarm := w.Spec.Bounds.MinWarmPerSpillPool
	homeTarget := 0
	for _, a := range prev.Allocations {
		if a.Pool == w.Spec.HomePool {
			homeTarget = a.TargetReplicas
		}
	}
	if home != nil && home.accepted && home.fit > 0 {
		desired := desiredReplicas(in, w, home)
		if desired > w.Spec.Bounds.MaxReplicas {
			desired = w.Spec.Bounds.MaxReplicas
		}
		if desired < w.Spec.Bounds.MinReplicas {
			desired = w.Spec.Bounds.MinReplicas
		}
		homeTarget = minInt(desired, home.fit)
		if homeTarget < w.Spec.Bounds.MinReplicas {
			homeTarget = w.Spec.Bounds.MinReplicas
		}
	}
	if homeTarget > w.Spec.Bounds.MaxReplicas {
		homeTarget = w.Spec.Bounds.MaxReplicas
	}
	var allocs []domain.PoolAllocation
	if homeTarget > 0 {
		unit := 0.0
		if home != nil {
			unit = home.unitSpendUSD
		}
		allocs = append(allocs, domain.PoolAllocation{
			Pool:           w.Spec.HomePool,
			TargetReplicas: homeTarget,
			TrafficWeight:  10000,
			State:          home.state,
			EstHourlyUSD:   unit * float64(homeTarget),
		})
	}
	for _, a := range prev.Allocations {
		if a.Pool == w.Spec.HomePool {
			continue
		}
		if minWarm <= 0 {
			continue
		}
		unit := unitSpendForPool(contexts[a.Pool], &a)
		state := a.State
		if ctx := contexts[a.Pool]; ctx != nil {
			state = ctx.state
		}
		allocs = append(allocs, domain.PoolAllocation{
			Pool:           a.Pool,
			TargetReplicas: minWarm,
			TrafficWeight:  0,
			State:          state,
			EstHourlyUSD:   unit * float64(minWarm),
		})
	}
	// Ensure home appears first.
	sort.SliceStable(allocs, func(i, j int) bool {
		if allocs[i].Pool == w.Spec.HomePool {
			return true
		}
		if allocs[j].Pool == w.Spec.HomePool {
			return false
		}
		return allocs[i].Pool < allocs[j].Pool
	})
	plan := domain.PlacementPlan{
		Epoch:       epoch,
		WorkloadKey: workloadKey(w),
		GeneratedAt: now.UTC(),
		DwellUntil:  dwell.UTC(),
		State:       domain.PlacementStateSteadyLocal,
		Allocations: allocs,
		Trace: domain.DecisionTrace{
			Epoch:             epoch,
			Timestamp:         now.UTC(),
			Trigger:           "steady",
			ExpectedRelease:   in.ExpectedRelease,
			EstimatedSpendUSD: totalCostOf(allocs),
			Candidates:        candidates,
			Summary:           fmt.Sprintf("drain-back complete: home restored, spill scaled down to minWarm=%d", minWarm),
		},
	}
	return plan, true, plan.Validate()
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

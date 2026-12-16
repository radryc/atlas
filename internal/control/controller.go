// Package control contains the atlasd control loop and in-memory runtime state.
package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/radryc/atlas/internal/domain"
	"github.com/radryc/atlas/internal/guard"
	"github.com/radryc/atlas/internal/optimizer"
	"github.com/radryc/atlas/internal/store"
	"github.com/radryc/atlas/internal/supply"
	"github.com/radryc/atlas/internal/telemetry"
)

// TimelineEmitter receives PlacementPlan decision timeline events. Phase 3
// wires this to Doctor.
type TimelineEmitter interface {
	EmitDecision(ctx context.Context, plan domain.PlacementPlan) error
}

type Controller struct {
	store store.Store
	now   func() time.Time

	reconcileMu sync.Mutex
	mu          sync.RWMutex
	supply      map[string]domain.SupplySnapshot
	outOfSync   map[string]bool
	plans       map[string]domain.PlacementPlan
	subscribers map[uint64]chan domain.PlacementPlan
	nextSubID   uint64
	breakers    map[string]bool
	doctorRates map[string]supply.DoctorRate

	// Runtime hooks (optional).
	Metrics           *telemetry.Metrics
	Timeline          TimelineEmitter
	DownstreamChecker guard.DownstreamChecker
	Lease             *store.LeaseManager

	// Gateway cooldows and usage (Phase 2).
	gatewayMu sync.RWMutex
	cooldowns map[string]time.Time
	usage     []GatewayUsageEvent
}

type GatewayUsageEvent struct {
	GatewayID    string    `json:"gatewayId"`
	KeyID        string    `json:"keyId"`
	Tenant       string    `json:"tenant"`
	Partition    string    `json:"partition"`
	Pool         string    `json:"pool"`
	Model        string    `json:"model"`
	InputTokens  int64     `json:"inputTokens"`
	OutputTokens int64     `json:"outputTokens"`
	CostUSD      float64   `json:"costUsd"`
	StatusCode   int       `json:"statusCode"`
	Timestamp    time.Time `json:"timestamp"`
}

func New(st store.Store) *Controller {
	return &Controller{
		store:       st,
		now:         time.Now,
		supply:      map[string]domain.SupplySnapshot{},
		outOfSync:   map[string]bool{},
		plans:       map[string]domain.PlacementPlan{},
		subscribers: map[uint64]chan domain.PlacementPlan{},
		breakers:    map[string]bool{},
		doctorRates: map[string]supply.DoctorRate{},
		cooldowns:   map[string]time.Time{},
	}
}

func (c *Controller) Store() store.Store { return c.store }

func (c *Controller) SetNow(fn func() time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if fn == nil {
		fn = time.Now
	}
	c.now = fn
}

func (c *Controller) nowUTC() time.Time {
	c.mu.RLock()
	fn := c.now
	c.mu.RUnlock()
	return fn().UTC()
}

func (c *Controller) SetDoctorRates(rates map[string]supply.DoctorRate) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.doctorRates = map[string]supply.DoctorRate{}
	for k, v := range rates {
		c.doctorRates[k] = v
	}
}

func (c *Controller) doctorRatesSnapshot() map[string]supply.DoctorRate {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make(map[string]supply.DoctorRate, len(c.doctorRates))
	for k, v := range c.doctorRates {
		out[k] = v
	}
	return out
}

func (c *Controller) SetOutOfSync(pool string, value bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if value {
		c.outOfSync[pool] = true
	} else {
		delete(c.outOfSync, pool)
	}
}

func (c *Controller) SetBreakerTripped(workloadKey string, tripped bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if tripped {
		c.breakers[workloadKey] = true
	} else {
		delete(c.breakers, workloadKey)
	}
}

func (c *Controller) UpsertSupply(ctx context.Context, snap domain.SupplySnapshot) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := snap.Validate(); err != nil {
		return err
	}
	c.mu.Lock()
	c.supply[snap.Pool] = snap
	c.mu.Unlock()
	return nil
}

func (c *Controller) SupplySnapshot(pool string) (domain.SupplySnapshot, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	sup, ok := c.supply[pool]
	return sup, ok
}

func (c *Controller) AllSupply() map[string]domain.SupplySnapshot {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make(map[string]domain.SupplySnapshot, len(c.supply))
	for k, v := range c.supply {
		out[k] = v
	}
	return out
}

// Subscribe returns a buffered stream of placement plans and an unsubscribe
// function. Slow subscribers get the newest plan rather than blocking atlasd.
func (c *Controller) Subscribe() (<-chan domain.PlacementPlan, func()) {
	ch := make(chan domain.PlacementPlan, 16)
	c.mu.Lock()
	id := c.nextSubID
	c.nextSubID++
	c.subscribers[id] = ch
	c.mu.Unlock()
	cancel := func() {
		c.mu.Lock()
		if existing, ok := c.subscribers[id]; ok {
			delete(c.subscribers, id)
			close(existing)
		}
		c.mu.Unlock()
	}
	return ch, cancel
}

func (c *Controller) publishPlan(plan domain.PlacementPlan) {
	c.mu.Lock()
	c.plans[plan.WorkloadKey] = plan
	subs := make([]chan domain.PlacementPlan, 0, len(c.subscribers))
	for _, ch := range c.subscribers {
		subs = append(subs, ch)
	}
	c.mu.Unlock()
	for _, ch := range subs {
		select {
		case ch <- plan:
		default:
			// Drop the oldest pending plan for this subscriber, then enqueue
			// the latest epoch.
			select {
			case <-ch:
			default:
			}
			select {
			case ch <- plan:
			default:
			}
		}
	}
}

func (c *Controller) CurrentPlan(key string) (domain.PlacementPlan, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	p, ok := c.plans[key]
	return p, ok
}

func (c *Controller) GetFreeze(ctx context.Context) (domain.FreezeState, error) {
	var state domain.FreezeState
	obj, err := c.store.Get(ctx, store.FreezePath)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return state, nil
		}
		return state, err
	}
	if err := domain.DecodeYAML(obj.Content, &state); err != nil {
		return state, err
	}
	return state, nil
}

func (c *Controller) LoadDrains(ctx context.Context, now time.Time) (map[string]domain.PoolHealthState, error) {
	paths, err := c.store.List(ctx, "drains/")
	if err != nil {
		return nil, err
	}
	out := map[string]domain.PoolHealthState{}
	for _, p := range paths {
		obj, err := c.store.Get(ctx, p)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				continue
			}
			return nil, err
		}
		var rec domain.DrainRecord
		if err := domain.DecodeYAML(obj.Content, &rec); err != nil {
			continue
		}
		if !rec.ExpiresAt.IsZero() && !rec.ExpiresAt.After(now) {
			continue
		}
		out[rec.Pool] = domain.PoolDraining
	}
	return out, nil
}

// ReconcileAll reloads desired state from the store, runs the optimizer for
// every WorkloadCapacity, persists plans/decision traces, and publishes them.
func (c *Controller) ReconcileAll(ctx context.Context) ([]domain.PlacementPlan, error) {
	// Multiple agent streams and the periodic loop trigger reconciles
	// concurrently. Serialize them so plan epoch assignment, persistence and
	// fan-out stay monotonic for every subscriber.
	c.reconcileMu.Lock()
	defer c.reconcileMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.Lease != nil {
		leader, err := c.Lease.AcquireOrRenew(ctx)
		if err != nil {
			return nil, fmt.Errorf("leader lease: %w", err)
		}
		if !leader {
			return nil, nil
		}
	}
	now := c.nowUTC()
	resources, err := c.loadResources(ctx)
	if err != nil {
		return nil, err
	}
	blend := supply.BlendRates(resources.rates, c.doctorRatesSnapshot(), now, supply.DoctorRateMaxAge)
	resources.rates = blend.Rates
	if c.Metrics != nil && c.Metrics.PoolRateStale != nil {
		for pool := range resources.rates {
			val := int64(0)
			if blend.StalePools[pool] {
				val = 1
			}
			c.Metrics.PoolRateStale.Record(ctx, val, telemetry.PoolAttrs(pool, "", ""))
		}
	}
	poolStates, err := c.LoadDrains(ctx, now)
	if err != nil {
		return nil, err
	}
	freeze, err := c.GetFreeze(ctx)
	if err != nil {
		return nil, err
	}

	c.mu.RLock()
	supply := make(map[string]domain.SupplySnapshot, len(c.supply))
	for k, v := range c.supply {
		supply[k] = v
	}
	outOfSync := make(map[string]bool, len(c.outOfSync))
	for k, v := range c.outOfSync {
		outOfSync[k] = v
	}
	breakers := make(map[string]bool, len(c.breakers))
	for k, v := range c.breakers {
		breakers[k] = v
	}
	c.mu.RUnlock()

	var plans []domain.PlacementPlan
	var errs []error
	for _, w := range resources.workloads {
		key := workloadKey(w)
		poolSet, ok := resources.poolsets[w.Spec.PoolSet]
		if !ok {
			errs = append(errs, fmt.Errorf("workload %s references missing poolSet %q", key, w.Spec.PoolSet))
			continue
		}
		pools := resources.poolsFor(poolSet)
		prev := c.previousPlan(key)
		localSaturated := workloadSaturated(w, supply[w.Spec.HomePool])
		downstreamUnhealthy := false
		if joins := joinedDependencies(w); len(joins) > 0 && c.DownstreamChecker != nil {
			health, checkErr := c.DownstreamChecker.CheckDownstream(ctx, guard.DownstreamCheckRequest{
				Tenant: w.Spec.Tenant, Partition: w.Spec.Partition, Intent: w.Spec.Intent, Joins: joins,
			})
			if checkErr != nil {
				errs = append(errs, fmt.Errorf("downstream health %s: %w", key, checkErr))
			} else if !health.Healthy {
				downstreamUnhealthy = true
			}
		}
		in := optimizer.Input{
			Workload:        w,
			PoolSet:         poolSet,
			Pools:           pools,
			Rates:           resources.rates,
			Commitments:     resources.commitments,
			Supply:          supply,
			ExpectedRelease: expectedReleaseFor(w),
			PreviousRelease: previousReleaseFor(w),
			OutOfSyncPools:  outOfSync,
			PoolStates:      poolStates,
			PreviousPlan:    prev,
			Guard: optimizer.GuardState{
				Freeze:              freezeActive(freeze, w),
				FreezeReason:        freezeReason(freeze, w),
				BreakerTripped:      breakers[key],
				DownstreamUnhealthy: downstreamUnhealthy,
				LocalSaturated:      localSaturated,
			},
			Now: now,
		}
		plan, err := optimizer.Optimize(in)
		if err != nil {
			errs = append(errs, fmt.Errorf("optimize %s: %w", key, err))
			continue
		}
		if prev != nil && prev.SameDecision(plan) {
			// No placement-relevant change: keep the existing epoch and
			// DecisionTrace instead of writing and emitting an identical
			// decision every reconcile tick. If the plan was loaded from
			// storage after an atlasd restart, publish it once so connected
			// agents receive the current effective plan.
			if _, inMemory := c.CurrentPlan(key); !inMemory {
				c.publishPlan(*prev)
			}
			plans = append(plans, *prev)
			continue
		}
		if err := c.persistPlan(ctx, plan); err != nil {
			errs = append(errs, fmt.Errorf("persist plan %s: %w", key, err))
			continue
		}
		c.publishPlan(plan)
		plans = append(plans, plan)
		c.recordPlanMetrics(ctx, plan)
		if c.Timeline != nil {
			if err := c.Timeline.EmitDecision(ctx, plan); err != nil {
				errs = append(errs, fmt.Errorf("emit timeline %s: %w", key, err))
			}
		}
	}
	sort.Slice(plans, func(i, j int) bool { return plans[i].WorkloadKey < plans[j].WorkloadKey })
	return plans, errors.Join(errs...)
}

func (c *Controller) previousPlan(key string) *domain.PlacementPlan {
	if p, ok := c.CurrentPlan(key); ok {
		return &p
	}
	parts := strings.Split(key, "/")
	if len(parts) != 3 {
		return nil
	}
	stored, err := c.loadStoredPlan(context.Background(), parts[0], parts[1], parts[2])
	if err != nil || stored == nil {
		return nil
	}
	return stored
}

func (c *Controller) loadStoredPlan(ctx context.Context, tenant, partition, service string) (*domain.PlacementPlan, error) {
	obj, err := c.store.Get(ctx, store.PlanPath(tenant, partition, service))
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}
	var plan domain.PlacementPlan
	if err := domain.DecodeYAML(obj.Content, &plan); err != nil {
		return nil, err
	}
	if err := plan.Validate(); err != nil {
		return nil, err
	}
	return &plan, nil
}

func (c *Controller) persistPlan(ctx context.Context, plan domain.PlacementPlan) error {
	parts := strings.Split(plan.WorkloadKey, "/")
	if len(parts) != 3 {
		return fmt.Errorf("invalid workload key %q", plan.WorkloadKey)
	}
	content, err := json.MarshalIndent(plan, "", "  ")
	if err != nil {
		return err
	}
	manifest := append(content, '\n')
	planPath := store.PlanPath(parts[0], parts[1], parts[2])
	expected := ""
	if obj, err := c.store.Get(ctx, planPath); err == nil {
		expected = obj.VersionID
	} else if !errors.Is(err, store.ErrNotFound) {
		return err
	}
	mc := store.MutationContext{
		PrincipalID:   "system:atlasd",
		Reason:        fmt.Sprintf("placement plan epoch %d", plan.Epoch),
		CorrelationID: fmt.Sprintf("epoch-%d-%s", plan.Epoch, plan.WorkloadKey),
	}
	if _, err := c.store.Put(ctx, planPath, manifest, expected, mc); err != nil {
		return err
	}
	traceBytes, err := json.MarshalIndent(plan.Trace, "", "  ")
	if err != nil {
		return err
	}
	day := plan.GeneratedAt.UTC().Format("2006-01-02")
	decisionPath := store.DecisionPath(parts[0], parts[1], parts[2], day, plan.Epoch)
	decisionExpected := ""
	if obj, err := c.store.Get(ctx, decisionPath); err == nil {
		decisionExpected = obj.VersionID
	} else if !errors.Is(err, store.ErrNotFound) {
		return err
	}
	_, err = c.store.Put(ctx, decisionPath, append(traceBytes, '\n'), decisionExpected, mc)
	return err
}

func (c *Controller) recordPlanMetrics(ctx context.Context, plan domain.PlacementPlan) {
	if c.Metrics == nil {
		return
	}
	for _, a := range plan.Allocations {
		if c.Metrics.PlacementReplicas != nil {
			c.Metrics.PlacementReplicas.Record(ctx, int64(a.TargetReplicas), telemetry.PoolAttrs(a.Pool, "", ""))
		}
		if c.Metrics.PlacementWeight != nil {
			c.Metrics.PlacementWeight.Record(ctx, float64(a.TrafficWeight)/10000.0, telemetry.PoolAttrs(a.Pool, "", ""))
		}
	}
	if c.Metrics.EstimatedHourlySpend != nil {
		c.Metrics.EstimatedHourlySpend.Record(ctx, plan.Trace.EstimatedSpendUSD)
	}
}

func (c *Controller) GetPlan(ctx context.Context, tenant, partition, service string) (*domain.PlacementPlan, error) {
	key := strings.Join([]string{tenant, partition, service}, "/")
	if p, ok := c.CurrentPlan(key); ok {
		return &p, nil
	}
	return c.loadStoredPlan(ctx, tenant, partition, service)
}

func (c *Controller) GetDecision(ctx context.Context, tenant, partition, service string, epoch int64) (*domain.DecisionTrace, error) {
	prefix := path.Join("decisions", tenant, partition, service)
	paths, err := c.store.List(ctx, prefix)
	if err != nil {
		return nil, err
	}
	if len(paths) == 0 {
		// Fall back to the active plan's trace.
		if plan, err := c.GetPlan(ctx, tenant, partition, service); err == nil && plan != nil {
			if epoch == 0 || plan.Epoch == epoch {
				return &plan.Trace, nil
			}
		}
		return nil, store.ErrNotFound
	}
	sort.Strings(paths)
	if epoch > 0 {
		for _, p := range paths {
			if path.Base(p) == fmt.Sprintf("%d.json", epoch) {
				obj, err := c.store.Get(ctx, p)
				if err != nil {
					return nil, err
				}
				var trace domain.DecisionTrace
				if err := json.Unmarshal(obj.Content, &trace); err != nil {
					return nil, err
				}
				return &trace, nil
			}
		}
		return nil, store.ErrNotFound
	}
	obj, err := c.store.Get(ctx, paths[len(paths)-1])
	if err != nil {
		return nil, err
	}
	var trace domain.DecisionTrace
	if err := json.Unmarshal(obj.Content, &trace); err != nil {
		return nil, err
	}
	return &trace, nil
}

// Simulate runs the optimizer against current store state with an optional
// pool-failure override and/or replica override without persisting the result.
func (c *Controller) Simulate(ctx context.Context, key string, failPools []string, replicas int, freeze bool) (domain.PlacementPlan, error) {
	parts := strings.Split(key, "/")
	if len(parts) != 3 {
		return domain.PlacementPlan{}, fmt.Errorf("invalid workload key %q", key)
	}
	resources, err := c.loadResources(ctx)
	if err != nil {
		return domain.PlacementPlan{}, err
	}
	var workload *domain.WorkloadCapacity
	for i := range resources.workloads {
		if workloadKey(resources.workloads[i]) == key {
			w := resources.workloads[i]
			workload = &w
			break
		}
	}
	if workload == nil {
		return domain.PlacementPlan{}, store.ErrNotFound
	}
	poolSet, ok := resources.poolsets[workload.Spec.PoolSet]
	if !ok {
		return domain.PlacementPlan{}, fmt.Errorf("poolset %q not found", workload.Spec.PoolSet)
	}
	poolStates, err := c.LoadDrains(ctx, c.nowUTC())
	if err != nil {
		return domain.PlacementPlan{}, err
	}
	for _, p := range failPools {
		poolStates[p] = domain.PoolUnreachable
	}
	freezeState, _ := c.GetFreeze(ctx)
	guardState := optimizer.GuardState{}
	if freeze || freezeActive(freezeState, *workload) {
		guardState.Freeze = true
		guardState.FreezeReason = freezeReason(freezeState, *workload)
		if guardState.FreezeReason == "" {
			guardState.FreezeReason = "simulation freeze"
		}
	}
	prev, _ := c.GetPlan(ctx, parts[0], parts[1], parts[2])
	in := optimizer.Input{
		Workload:        *workload,
		PoolSet:         poolSet,
		Pools:           resources.poolsFor(poolSet),
		Rates:           resources.rates,
		Commitments:     resources.commitments,
		Supply:          c.AllSupply(),
		ExpectedRelease: expectedReleaseFor(*workload),
		PreviousRelease: previousReleaseFor(*workload),
		OutOfSyncPools:  map[string]bool{},
		PoolStates:      poolStates,
		DesiredReplicas: replicas,
		PreviousPlan:    prev,
		Guard:           guardState,
		Now:             c.nowUTC(),
	}
	return optimizer.Optimize(in)
}

func workloadKey(w domain.WorkloadCapacity) string {
	return strings.Join([]string{w.Spec.Tenant, w.Spec.Partition, w.Spec.Service}, "/")
}

func joinedDependencies(w domain.WorkloadCapacity) []string {
	for _, key := range []string{"atlas.strata.io/joins", "guardian.strata.io/joins"} {
		raw := strings.TrimSpace(w.Metadata.Annotations[key])
		if raw == "" {
			continue
		}
		var out []string
		for _, join := range strings.Split(raw, ",") {
			if j := strings.TrimSpace(join); j != "" {
				out = append(out, j)
			}
		}
		return out
	}
	return nil
}

func workloadSaturated(w domain.WorkloadCapacity, snap domain.SupplySnapshot) bool {
	wn := w.Normalized()
	for _, ws := range snap.Workloads {
		if ws.Tenant != w.Spec.Tenant || ws.Partition != w.Spec.Partition || ws.Service != w.Spec.Service {
			continue
		}
		util := ws.AvgCPUUtilization
		if ws.AvgMemUtilization > util {
			util = ws.AvgMemUtilization
		}
		if util >= wn.Spec.Triggers.UtilizationWatermark {
			return true
		}
		if wn.Spec.Triggers.QueueDepthWatermark > 0 && ws.QueueDepth >= wn.Spec.Triggers.QueueDepthWatermark {
			return true
		}
		if wn.Spec.Triggers.P99LatencyMs > 0 && ws.P99LatencyMs > wn.Spec.Triggers.P99LatencyMs {
			return true
		}
		if wn.Spec.Triggers.Error429Rate > 0 && ws.Error429Rate > wn.Spec.Triggers.Error429Rate {
			return true
		}
	}
	return false
}

func expectedReleaseFor(w domain.WorkloadCapacity) string {
	for _, k := range []string{"atlas.strata.io/expected-release", "guardian.strata.io/expected-release", "guardian.strata.io/release-hash"} {
		if v := strings.TrimSpace(w.Metadata.Annotations[k]); v != "" {
			return v
		}
	}
	return ""
}

func previousReleaseFor(w domain.WorkloadCapacity) string {
	return strings.TrimSpace(w.Metadata.Annotations["atlas.strata.io/previous-release"])
}

func freezeActive(state domain.FreezeState, w domain.WorkloadCapacity) bool {
	if state.Global {
		return true
	}
	for _, p := range state.Partitions {
		if p == w.Spec.Partition {
			return true
		}
	}
	return false
}

func freezeReason(state domain.FreezeState, w domain.WorkloadCapacity) string {
	if !freezeActive(state, w) {
		return ""
	}
	if state.Reason != "" {
		return state.Reason
	}
	return "capacity freeze active"
}

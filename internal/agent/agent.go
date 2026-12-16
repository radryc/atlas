// Package agent implements the atlas-agent reconciliation loop: supply
// collection, monotonic plan application, deployment scaling, Tier-1 Envoy
// route reconciliation, and fail-static behavior on atlasd disconnect.
package agent

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/radryc/atlas/internal/domain"
	"github.com/radryc/atlas/internal/envoy"
	"github.com/radryc/atlas/internal/store"
	"github.com/radryc/atlas/internal/supply"
)

type SupplySource interface {
	Collect(ctx context.Context) (supply.Observation, error)
}

type Scaler interface {
	Scale(ctx context.Context, namespace, deployment string, replicas int) error
}

type PlanCache interface {
	Accept(plan *domain.PlacementPlan) error
	Load() (*domain.PlacementPlan, error)
}

type PlanStream interface {
	SendSnapshot(ctx context.Context, snap domain.SupplySnapshot) error
	RecvPlan(ctx context.Context) (*domain.PlacementPlan, error)
}

type RouteReconciler interface {
	Reconcile(ctx context.Context, spec envoy.RouteSpec) error
	LoadCache() (*envoy.CachedRoute, error)
}

type DeploymentTarget struct {
	Namespace      string `yaml:"namespace" json:"namespace"`
	DeploymentName string `yaml:"deploymentName" json:"deploymentName"`
}

type RouteConfig struct {
	Namespace         string                         `yaml:"namespace" json:"namespace"`
	Service           string                         `yaml:"service" json:"service"`
	GatewayName       string                         `yaml:"gatewayName" json:"gatewayName"`
	GatewayNamespace  string                         `yaml:"gatewayNamespace" json:"gatewayNamespace"`
	LocalTier2Service string                         `yaml:"localTier2Service" json:"localTier2Service"`
	LocalTier2Port    int                            `yaml:"localTier2Port,omitempty" json:"localTier2Port,omitempty"`
	CAConfigMap       string                         `yaml:"caConfigMap" json:"caConfigMap"`
	Pools             map[string]envoy.BackendTarget `yaml:"pools" json:"pools"`
}

type Config struct {
	Pool        string
	ClusterName string
	Namespace   string
	// Mode is "observe" (compute/cache plans without mutating cluster state)
	// or "active" (apply scaling and Tier-1 routes). Empty defaults to active
	// for direct callers; cmd/atlas-agent defaults to observe via env.
	Mode        string
	OwnedPools  map[string]bool
	Deployments map[string]DeploymentTarget
	Route       *RouteConfig
}

type Agent struct {
	cfg     Config
	source  SupplySource
	stream  PlanStream
	scaler  Scaler
	routes  RouteReconciler
	cache   PlanCache
	now     func() time.Time
	watcher *supply.StockoutWatcher
	// Gossip optionally shares supply snapshots with peer clusters for fallback.
	Gossip *GossipNode

	mu         sync.Mutex
	lastPlan   *domain.PlacementPlan
	lastEpoch  int64
	failStatic bool
	applied    map[string]int
}

func New(cfg Config, source SupplySource, stream PlanStream, scaler Scaler, routes RouteReconciler, cache PlanCache) *Agent {
	if cfg.OwnedPools == nil || len(cfg.OwnedPools) == 0 {
		cfg.OwnedPools = map[string]bool{}
		if cfg.Pool != "" {
			cfg.OwnedPools[cfg.Pool] = true
		}
	}
	return &Agent{
		cfg:     cfg,
		source:  source,
		stream:  stream,
		scaler:  scaler,
		routes:  routes,
		cache:   cache,
		now:     time.Now,
		watcher: supply.NewStockoutWatcher(),
		applied: map[string]int{},
	}
}

func (a *Agent) SetNow(fn func() time.Time) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if fn != nil {
		a.now = fn
	}
}

func (a *Agent) nowUTC() time.Time {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.now().UTC()
}

func (a *Agent) Snapshot(ctx context.Context) (domain.SupplySnapshot, error) {
	if a.source == nil {
		return domain.SupplySnapshot{}, errors.New("agent: supply source is nil")
	}
	obs, err := a.source.Collect(ctx)
	if err != nil {
		return domain.SupplySnapshot{}, err
	}
	if obs.Pool == "" {
		obs.Pool = a.cfg.Pool
	}
	if obs.ClusterName == "" {
		obs.ClusterName = a.cfg.ClusterName
	}
	now := a.nowUTC()
	snap, err := supply.BuildSnapshot(obs, now)
	if err != nil {
		return domain.SupplySnapshot{}, err
	}
	// T3.1: apply stockout/spot event watcher cooldowns and keep the pool in
	// STOCKOUT_COOLDOWN for the full exponential backoff window even when the
	// event is no longer present in the current Kubernetes event list.
	a.mu.Lock()
	if a.watcher == nil {
		a.watcher = supply.NewStockoutWatcher()
	}
	watcher := a.watcher
	a.mu.Unlock()
	watcher.Cooldowns.SetClock(func() time.Time { return now })
	if len(obs.CapacityEvents) > 0 {
		states := watcher.Observe(obs.CapacityEvents)
		for _, st := range states {
			if st.State == domain.PoolStockoutCooldown && st.Pool == snap.Pool && st.Until.After(now) {
				watcher.Cooldowns.SetClock(func() time.Time { return now })
				// Observe already triggers cooldown/Until using tracker clock; just
				// make sure the signal is forwarded.
				snap.StockoutSignals = append(snap.StockoutSignals, st.Signal)
			}
		}
	}
	if watcher.Cooldowns.Active(snap.Pool) {
		found := false
		for _, sig := range snap.StockoutSignals {
			if sig == "STOCKOUT_COOLDOWN_ACTIVE" {
				found = true
				break
			}
		}
		if !found {
			snap.StockoutSignals = append(snap.StockoutSignals, "STOCKOUT_COOLDOWN_ACTIVE")
		}
	}
	if a.Gossip != nil {
		a.Gossip.UpdateLocal(snap)
	}
	return snap, nil
}

func (a *Agent) PushSupply(ctx context.Context) error {
	snap, err := a.Snapshot(ctx)
	if err != nil {
		return err
	}
	if a.stream == nil {
		return errors.New("agent: plan stream is nil")
	}
	return a.stream.SendSnapshot(ctx, snap)
}

func (a *Agent) ReceivePlan(ctx context.Context) error {
	if a.stream == nil {
		return errors.New("agent: plan stream is nil")
	}
	plan, err := a.stream.RecvPlan(ctx)
	if err != nil {
		return err
	}
	return a.HandlePlan(ctx, plan)
}

// HandlePlan enforces monotonic epochs through the cache before applying
// scaling and Tier-1 route changes.
func (a *Agent) HandlePlan(ctx context.Context, plan *domain.PlacementPlan) error {
	if plan == nil {
		return errors.New("agent: plan is nil")
	}
	if err := plan.Validate(); err != nil {
		return fmt.Errorf("agent: invalid plan: %w", err)
	}
	mode := strings.ToLower(strings.TrimSpace(a.cfg.Mode))
	if mode == "" {
		mode = "active"
	}
	if mode != "observe" && mode != "active" {
		return fmt.Errorf("agent: invalid ATLAS_MODE %q (want observe or active)", a.cfg.Mode)
	}
	a.mu.Lock()
	lastEpoch := a.lastEpoch
	lastPlan := a.lastPlan
	a.mu.Unlock()
	if lastEpoch > 0 {
		if plan.Epoch < lastEpoch {
			return fmt.Errorf("%w: received epoch %d, last applied %d", store.ErrStaleEpoch, plan.Epoch, lastEpoch)
		}
		if plan.Epoch == lastEpoch {
			if lastPlan != nil && plan.SameDecision(*lastPlan) {
				// Idempotent replay of the plan already applied by this agent.
				return nil
			}
			return fmt.Errorf("%w: conflicting plan for epoch %d", store.ErrStaleEpoch, plan.Epoch)
		}
	}
	sameEpochReplay := false
	if a.cache != nil {
		if existing, err := a.cache.Load(); err == nil {
			if plan.Epoch < existing.Epoch {
				return fmt.Errorf("%w: received epoch %d, cached epoch %d", store.ErrStaleEpoch, plan.Epoch, existing.Epoch)
			}
			if plan.Epoch == existing.Epoch {
				if !plan.SameDecision(*existing) {
					return fmt.Errorf("%w: conflicting plan for cached epoch %d", store.ErrStaleEpoch, plan.Epoch)
				}
				// The process may have restarted with this plan already in its
				// cache; treat it as an idempotent replay and re-apply without
				// writing the cache again.
				sameEpochReplay = true
			}
		} else if !errors.Is(err, store.ErrNotFound) {
			return err
		}
	}

	if mode == "observe" {
		if a.cache != nil && !sameEpochReplay {
			if err := a.cache.Accept(plan); err != nil {
				return err
			}
		}
		a.mu.Lock()
		a.lastPlan = plan
		a.lastEpoch = plan.Epoch
		a.failStatic = false
		a.mu.Unlock()
		return nil
	}

	// Scale owned pools' Deployment replicas.
	for _, alloc := range plan.Allocations {
		if !a.ownsPool(alloc.Pool) {
			continue
		}
		target, ok := a.deploymentFor(plan.WorkloadKey, alloc.Pool)
		if !ok {
			continue
		}
		if target.DeploymentName == "" {
			continue
		}
		ns := target.Namespace
		if ns == "" {
			ns = a.cfg.Namespace
		}
		if ns == "" {
			ns = "default"
		}
		if a.scaler != nil {
			if err := a.scaler.Scale(ctx, ns, target.DeploymentName, alloc.TargetReplicas); err != nil {
				return fmt.Errorf("agent: scale %s/%s to %d: %w", ns, target.DeploymentName, alloc.TargetReplicas, err)
			}
		}
		a.mu.Lock()
		a.applied[alloc.Pool] = alloc.TargetReplicas
		a.mu.Unlock()
	}

	// Reconcile Tier-1 route if configured.
	if a.routes != nil && a.cfg.Route != nil {
		spec, err := a.buildRouteSpec(plan)
		if err != nil {
			return err
		}
		if err := a.routes.Reconcile(ctx, spec); err != nil {
			return fmt.Errorf("agent: reconcile tier-1 route: %w", err)
		}
	}
	if a.cache != nil && !sameEpochReplay {
		if err := a.cache.Accept(plan); err != nil {
			return err
		}
	}
	a.mu.Lock()
	a.lastPlan = plan
	a.lastEpoch = plan.Epoch
	a.failStatic = false
	a.mu.Unlock()
	return nil
}

func (a *Agent) ownsPool(pool string) bool {
	if len(a.cfg.OwnedPools) == 0 {
		return true
	}
	return a.cfg.OwnedPools[pool]
}

func (a *Agent) deploymentFor(workloadKey, pool string) (DeploymentTarget, bool) {
	if a.cfg.Deployments != nil {
		if t, ok := a.cfg.Deployments[workloadKey]; ok {
			return t, true
		}
		if t, ok := a.cfg.Deployments[workloadKey+"@"+pool]; ok {
			return t, true
		}
	}
	parts := strings.Split(workloadKey, "/")
	if len(parts) == 3 {
		service := parts[2]
		if t, ok := a.cfg.Deployments[service]; ok {
			return t, true
		}
		return DeploymentTarget{Namespace: a.cfg.Namespace, DeploymentName: service}, true
	}
	return DeploymentTarget{}, false
}

func (a *Agent) buildRouteSpec(plan *domain.PlacementPlan) (envoy.RouteSpec, error) {
	rc := a.cfg.Route
	parts := strings.Split(plan.WorkloadKey, "/")
	service := rc.Service
	if service == "" && len(parts) == 3 {
		service = parts[2]
	}
	ns := rc.Namespace
	if ns == "" {
		ns = a.cfg.Namespace
	}
	spec := envoy.RouteSpec{
		WorkloadKey:       plan.WorkloadKey,
		Epoch:             plan.Epoch,
		Namespace:         ns,
		Service:           service,
		GatewayName:       rc.GatewayName,
		GatewayNamespace:  rc.GatewayNamespace,
		LocalTier2Service: rc.LocalTier2Service,
		LocalTier2Port:    rc.LocalTier2Port,
		CAConfigMap:       rc.CAConfigMap,
	}
	localWeight := 0
	haveLocal := false
	for _, alloc := range plan.Allocations {
		if alloc.TargetReplicas <= 0 && alloc.TrafficWeight <= 0 {
			continue
		}
		if a.ownsPool(alloc.Pool) {
			haveLocal = true
			localWeight += alloc.TrafficWeight
			continue
		}
		endpoint, ok := rc.Pools[alloc.Pool]
		if !ok {
			continue
		}
		endpoint.Pool = alloc.Pool
		endpoint.Local = false
		endpoint.Weight = alloc.TrafficWeight
		spec.Backends = append(spec.Backends, endpoint)
	}
	if haveLocal {
		spec.Backends = append([]envoy.BackendTarget{{
			Pool:   "local",
			Local:  true,
			Weight: localWeight,
		}}, spec.Backends...)
	}
	if len(spec.Backends) == 0 {
		return envoy.RouteSpec{}, errors.New("agent: plan has no Tier-1 backends to reconcile")
	}
	return spec, nil
}

// FailStatic enters fail-static mode and returns the last known plan from the
// local cache. Existing Envoy weights and local scaling bounds are preserved.
func (a *Agent) FailStatic() (*domain.PlacementPlan, error) {
	a.mu.Lock()
	a.failStatic = true
	a.mu.Unlock()
	if a.cache == nil {
		return nil, errors.New("agent: no plan cache configured")
	}
	plan, err := a.cache.Load()
	if err != nil {
		return nil, err
	}
	a.mu.Lock()
	a.lastPlan = plan
	a.mu.Unlock()
	return plan, nil
}

func (a *Agent) FailStaticActive() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.failStatic
}

func (a *Agent) LastPlan() *domain.PlacementPlan {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.lastPlan
}

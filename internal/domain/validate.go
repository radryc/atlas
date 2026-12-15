package domain

import (
	"encoding/hex"
	"fmt"
	"net/url"
	"strings"
	"time"
)

type validationErrors []string

func (v *validationErrors) add(format string, args ...any) {
	*v = append(*v, fmt.Sprintf(format, args...))
}

func (v validationErrors) err() error {
	if len(v) == 0 {
		return nil
	}
	return fmt.Errorf("validation failed: %s", strings.Join(v, "; "))
}

func validAPIKind(apiVersion, kind, expectedKind string) error {
	var v validationErrors
	if apiVersion != APIVersionV1Alpha1 {
		v.add("apiVersion must be %q, got %q", APIVersionV1Alpha1, apiVersion)
	}
	if kind != expectedKind {
		v.add("kind must be %q, got %q", expectedKind, kind)
	}
	return v.err()
}

func (p PoolKind) Valid() bool { return p == PoolKindKubernetes || p == PoolKindAPI }

func (t MarketTier) Valid() bool {
	switch t {
	case TierReserved, TierOnPrem, TierSpot, TierOnDemand, TierAPI:
		return true
	}
	return false
}

func (s PoolHealthState) Valid() bool {
	switch s {
	case PoolHealthy, PoolConstrained, PoolStockoutCooldown, PoolPreempting,
		PoolOutOfSync, PoolDraining, PoolUnreachable:
		return true
	}
	return false
}

func DefaultPoolPriority() []MarketTier {
	return []MarketTier{TierReserved, TierOnPrem, TierSpot, TierOnDemand, TierAPI}
}

func (s CapacityPoolSetSpec) EffectivePoolPriority() []MarketTier {
	if len(s.PoolPriority) == 0 {
		return DefaultPoolPriority()
	}
	out := make([]MarketTier, len(s.PoolPriority))
	copy(out, s.PoolPriority)
	return out
}

func (w WorkloadCapacity) Normalized() WorkloadCapacity {
	out := w
	if out.Spec.Strategy == "" {
		out.Spec.Strategy = "locality-first-waterfall"
	}
	if out.Spec.VersionSkewPolicy == "" {
		out.Spec.VersionSkewPolicy = "strict"
	}
	if out.Spec.Triggers.UtilizationWatermark == 0 {
		out.Spec.Triggers.UtilizationWatermark = 0.70
	}
	if out.Spec.Triggers.PendingPodTimeoutSec == 0 {
		out.Spec.Triggers.PendingPodTimeoutSec = 75
	}
	if out.Spec.Hysteresis.MinSavingsRatio == 0 {
		out.Spec.Hysteresis.MinSavingsRatio = 0.15
	}
	if out.Spec.Hysteresis.DwellSeconds == 0 {
		out.Spec.Hysteresis.DwellSeconds = 900
	}
	if out.Spec.Hysteresis.DrainTimeoutSec == 0 {
		out.Spec.Hysteresis.DrainTimeoutSec = 60
	}
	return out
}

func (p CapacityPool) Validate() error {
	var v validationErrors
	if err := validAPIKind(p.APIVersion, p.Kind, "CapacityPool"); err != nil {
		v.add("%v", err)
	}
	if strings.TrimSpace(p.Metadata.Name) == "" {
		v.add("metadata.name is required")
	}
	if !p.Spec.Kind.Valid() {
		v.add("spec.kind must be kubernetes or api, got %q", p.Spec.Kind)
	}
	if strings.TrimSpace(p.Spec.Cloud) == "" {
		v.add("spec.cloud is required")
	}
	if strings.TrimSpace(p.Spec.Region) == "" {
		v.add("spec.region is required")
	}
	if !p.Spec.MarketTier.Valid() {
		v.add("spec.marketTier is invalid: %q", p.Spec.MarketTier)
	}
	if p.Spec.CapacityCeiling.CPUMillicores < 0 || p.Spec.CapacityCeiling.MemoryBytes < 0 || p.Spec.CapacityCeiling.AccelCount < 0 {
		v.add("spec.capacityCeiling values must be non-negative")
	}
	switch p.Spec.Kind {
	case PoolKindKubernetes:
		if p.Spec.Kubernetes == nil {
			v.add("spec.kubernetes is required when spec.kind=kubernetes")
		} else {
			k := p.Spec.Kubernetes
			if strings.TrimSpace(k.PusherRef) == "" {
				v.add("spec.kubernetes.pusherRef is required")
			}
			if strings.TrimSpace(k.ClusterName) == "" {
				v.add("spec.kubernetes.clusterName is required")
			}
			if strings.TrimSpace(k.IngressEndpoint) == "" {
				v.add("spec.kubernetes.ingressEndpoint is required")
			} else if u, err := url.Parse(k.IngressEndpoint); err != nil || u.Scheme == "" || u.Host == "" {
				v.add("spec.kubernetes.ingressEndpoint must be an absolute URL")
			}
			if !strings.HasPrefix(k.TLSSAN, "spiffe://") {
				v.add("spec.kubernetes.tlsSAN must be a spiffe:// URI")
			}
		}
	case PoolKindAPI:
		if p.Spec.API == nil {
			v.add("spec.api is required when spec.kind=api")
		} else {
			a := p.Spec.API
			switch a.Provider {
			case "openai", "anthropic", "gemini", "openai-compat":
			default:
				v.add("spec.api.provider is invalid: %q", a.Provider)
			}
			if strings.TrimSpace(a.BaseURL) == "" {
				v.add("spec.api.baseUrl is required")
			}
			if strings.TrimSpace(a.SecretEnv) == "" {
				v.add("spec.api.secretEnv is required")
			}
			if len(a.Models) == 0 {
				v.add("spec.api.models must not be empty")
			}
			if a.RPMLimit < 0 || a.TPMLimit < 0 || a.MaxConcurrency < 0 {
				v.add("spec.api rate limits must be non-negative")
			}
			if a.Timeout != "" {
				if _, err := time.ParseDuration(a.Timeout); err != nil {
					v.add("spec.api.timeout is invalid: %v", err)
				}
			}
		}
	}
	return v.err()
}

func (s CapacityPoolSet) Validate() error {
	var v validationErrors
	if err := validAPIKind(s.APIVersion, s.Kind, "CapacityPoolSet"); err != nil {
		v.add("%v", err)
	}
	if strings.TrimSpace(s.Metadata.Name) == "" {
		v.add("metadata.name is required")
	}
	if strings.TrimSpace(s.Spec.Tenant) == "" {
		v.add("spec.tenant is required")
	}
	if len(s.Spec.Pools) == 0 && len(s.Spec.Selector) == 0 {
		v.add("spec.pools or spec.selector is required")
	}
	seen := map[string]bool{}
	for _, p := range s.Spec.Pools {
		if strings.TrimSpace(p) == "" {
			v.add("spec.pools entries must be non-empty")
		}
		if seen[p] {
			v.add("spec.pools contains duplicate pool %q", p)
		}
		seen[p] = true
	}
	for _, t := range s.Spec.PoolPriority {
		if !t.Valid() {
			v.add("spec.poolPriority contains invalid tier %q", t)
		}
	}
	return v.err()
}

func (r PoolRate) Validate() error {
	var v validationErrors
	if err := validAPIKind(r.APIVersion, r.Kind, "PoolRate"); err != nil {
		v.add("%v", err)
	}
	if strings.TrimSpace(r.Metadata.Name) == "" {
		v.add("metadata.name is required")
	}
	if strings.TrimSpace(r.Spec.Pool) == "" {
		v.add("spec.pool is required")
	}
	if r.Spec.Currency != "" && len(r.Spec.Currency) != 3 {
		v.add("spec.currency must be a 3-letter code")
	}
	if r.Spec.VCPUHourlyUSD < 0 || r.Spec.MemoryGiBHourlyUSD < 0 || r.Spec.AccelHourlyUSD < 0 ||
		r.Spec.InputPer1MTokensUSD < 0 || r.Spec.OutputPer1MTokensUSD < 0 {
		v.add("spec rates must be non-negative")
	}
	for region, cost := range r.Spec.EgressUSDPerGBTo {
		if strings.TrimSpace(region) == "" {
			v.add("spec.egressUsdPerGbTo has empty region key")
		}
		if cost < 0 {
			v.add("spec.egressUsdPerGbTo[%s] must be non-negative", region)
		}
	}
	switch r.Spec.Source {
	case "bootstrap", "spot-feed", "doctor-cost":
	default:
		v.add("spec.source must be bootstrap, spot-feed, or doctor-cost, got %q", r.Spec.Source)
	}
	if r.Spec.UpdatedAt.IsZero() {
		v.add("spec.updatedAt is required")
	}
	return v.err()
}

func (c Commitment) Validate() error {
	var v validationErrors
	if err := validAPIKind(c.APIVersion, c.Kind, "Commitment"); err != nil {
		v.add("%v", err)
	}
	if strings.TrimSpace(c.Metadata.Name) == "" {
		v.add("metadata.name is required")
	}
	if strings.TrimSpace(c.Spec.Pool) == "" {
		v.add("spec.pool is required")
	}
	if c.Spec.ReservedVCPU < 0 || c.Spec.ReservedMemGiB < 0 || c.Spec.ReservedAccel < 0 {
		v.add("spec reserved capacity must be non-negative")
	}
	if c.Spec.ReservedVCPU == 0 && c.Spec.ReservedMemGiB == 0 && c.Spec.ReservedAccel == 0 {
		v.add("spec must reserve at least one resource dimension")
	}
	if c.Spec.ExpiresAt.IsZero() {
		v.add("spec.expiresAt is required")
	}
	return v.err()
}

func (w WorkloadCapacity) Validate() error {
	var v validationErrors
	if err := validAPIKind(w.APIVersion, w.Kind, "WorkloadCapacity"); err != nil {
		v.add("%v", err)
	}
	if strings.TrimSpace(w.Metadata.Name) == "" {
		v.add("metadata.name is required")
	}
	s := w.Spec
	if strings.TrimSpace(s.Tenant) == "" {
		v.add("spec.tenant is required")
	}
	if strings.TrimSpace(s.Partition) == "" {
		v.add("spec.partition is required")
	}
	if strings.TrimSpace(s.Service) == "" {
		v.add("spec.service is required")
	}
	if strings.TrimSpace(s.Namespace) == "" {
		v.add("spec.namespace is required")
	}
	if strings.TrimSpace(s.DeploymentName) == "" {
		v.add("spec.deploymentName is required")
	}
	if strings.TrimSpace(s.PoolSet) == "" {
		v.add("spec.poolSet is required")
	}
	if strings.TrimSpace(s.HomePool) == "" {
		v.add("spec.homePool is required")
	}
	if s.Strategy != "" && s.Strategy != "locality-first-waterfall" {
		v.add("spec.strategy must be locality-first-waterfall, got %q", s.Strategy)
	}
	if s.VersionSkewPolicy != "" && s.VersionSkewPolicy != "strict" && s.VersionSkewPolicy != "allow-previous" {
		v.add("spec.versionSkewPolicy must be strict or allow-previous, got %q", s.VersionSkewPolicy)
	}
	if s.Shape.CPUMillicores < 0 || s.Shape.MemoryBytes < 0 || s.Shape.AccelCount < 0 || s.Shape.EstEgressGBPerHr < 0 {
		v.add("spec.shape values must be non-negative")
	}
	if s.Shape.CPUMillicores == 0 && s.Shape.MemoryBytes == 0 && s.Shape.AccelCount == 0 {
		v.add("spec.shape must request at least one resource")
	}
	if s.Bounds.MinReplicas < 0 {
		v.add("spec.bounds.minReplicas must be non-negative")
	}
	if s.Bounds.MaxReplicas <= 0 || s.Bounds.MaxReplicas < s.Bounds.MinReplicas {
		v.add("spec.bounds.maxReplicas must be > 0 and >= minReplicas")
	}
	if s.Bounds.MinWarmPerSpillPool < 0 {
		v.add("spec.bounds.minWarmPerSpillPool must be non-negative")
	}
	if s.Bounds.MaxHourlySpendUSD < 0 || s.Bounds.MaxScaleStepPerMin < 0 {
		v.add("spec.bounds spend and velocity caps must be non-negative")
	}
	if s.Triggers.UtilizationWatermark < 0 || s.Triggers.UtilizationWatermark > 1 {
		v.add("spec.triggers.utilizationWatermark must be in [0,1]")
	}
	if s.Triggers.PendingPodTimeoutSec < 0 || s.Triggers.QueueDepthWatermark < 0 || s.Triggers.P99LatencyMs < 0 || s.Triggers.Error429Rate < 0 {
		v.add("spec.triggers values must be non-negative")
	}
	if s.Constraints.MaxCrossCloudRTTMs < 0 {
		v.add("spec.constraints.maxCrossCloudRttMs must be non-negative")
	}
	if s.Hysteresis.MinSavingsRatio < 0 || s.Hysteresis.MinSavingsRatio > 1 {
		v.add("spec.hysteresis.minSavingsRatio must be in [0,1]")
	}
	if s.Hysteresis.DwellSeconds < 0 || s.Hysteresis.DrainTimeoutSec < 0 {
		v.add("spec.hysteresis durations must be non-negative")
	}
	return v.err()
}

func (w WorkloadSupply) Validate() error {
	var v validationErrors
	if strings.TrimSpace(w.Tenant) == "" || strings.TrimSpace(w.Partition) == "" || strings.TrimSpace(w.Service) == "" {
		v.add("tenant, partition, and service are required")
	}
	if w.DesiredReplicas < 0 || w.ReadyReplicas < 0 || w.PendingReplicas < 0 || w.MaxPendingAgeSec < 0 || w.QueueDepth < 0 {
		v.add("replica and queue counters must be non-negative")
	}
	if w.AvgCPUUtilization < 0 || w.AvgMemUtilization < 0 || w.P99LatencyMs < 0 || w.Error5xxRate < 0 || w.Error429Rate < 0 {
		v.add("utilization, latency, and error rates must be non-negative")
	}
	return v.err()
}

func (s SupplySnapshot) Validate() error {
	var v validationErrors
	if strings.TrimSpace(s.Pool) == "" {
		v.add("pool is required")
	}
	if strings.TrimSpace(s.ClusterName) == "" {
		v.add("clusterName is required")
	}
	if s.ObservedAt.IsZero() {
		v.add("observedAt is required")
	}
	if s.AllocatableCPU < 0 || s.RequestedCPU < 0 || s.AllocatableMemBytes < 0 || s.RequestedMemBytes < 0 ||
		s.AllocatableAccel < 0 || s.RequestedAccel < 0 || s.PreemptionNotices < 0 {
		v.add("supply counters must be non-negative")
	}
	for k, rtt := range s.MeasuredRTTFromHomeMs {
		if strings.TrimSpace(k) == "" || rtt < 0 {
			v.add("measuredRttFromHomeMs entries must have non-empty keys and non-negative latency")
		}
	}
	for i := range s.Workloads {
		if err := s.Workloads[i].Validate(); err != nil {
			v.add("workloads[%d]: %v", i, err)
		}
	}
	return v.err()
}

func (t DecisionTrace) Validate() error {
	var v validationErrors
	if t.Epoch <= 0 {
		v.add("trace.epoch must be > 0")
	}
	if t.Timestamp.IsZero() {
		v.add("trace.timestamp is required")
	}
	switch t.Trigger {
	case "steady", "utilization", "pending_timeout", "stockout", "preemption", "guardrail_freeze", "drain_back", "reconnect":
	default:
		v.add("trace.trigger is invalid: %q", t.Trigger)
	}
	if t.EstimatedSpendUSD < 0 {
		v.add("trace.estimatedSpendUsd must be non-negative")
	}
	for i, c := range t.Candidates {
		if strings.TrimSpace(c.Pool) == "" {
			v.add("trace.candidates[%d].pool is required", i)
		}
		if !c.Accepted && c.RejectionReason == "" {
			v.add("trace.candidates[%d] is rejected without rejectionReason", i)
		}
	}
	return v.err()
}

func (p PlacementPlan) Validate() error {
	var v validationErrors
	if p.Epoch <= 0 {
		v.add("epoch must be > 0")
	}
	if strings.TrimSpace(p.WorkloadKey) == "" {
		v.add("workloadKey is required")
	}
	if p.GeneratedAt.IsZero() {
		v.add("generatedAt is required")
	}
	switch p.State {
	case PlacementStateSteadyLocal, PlacementStatePreScalingSpill, PlacementStateSpillingActive,
		PlacementStateDrainingBack, PlacementStateFrozenGuardrail, PlacementStateFailStatic:
	default:
		v.add("state is invalid: %q", p.State)
	}
	seen := map[string]bool{}
	totalWeight := 0
	for i, a := range p.Allocations {
		if strings.TrimSpace(a.Pool) == "" {
			v.add("allocations[%d].pool is required", i)
		}
		if seen[a.Pool] {
			v.add("allocations contains duplicate pool %q", a.Pool)
		}
		seen[a.Pool] = true
		if a.TargetReplicas < 0 {
			v.add("allocations[%d].targetReplicas must be non-negative", i)
		}
		if a.TrafficWeight < 0 || a.TrafficWeight > 10000 {
			v.add("allocations[%d].trafficWeight must be in [0,10000]", i)
		}
		if !a.State.Valid() {
			v.add("allocations[%d].state is invalid: %q", i, a.State)
		}
		if a.EstHourlyUSD < 0 {
			v.add("allocations[%d].estHourlyUsd must be non-negative", i)
		}
		totalWeight += a.TrafficWeight
	}
	if len(p.Allocations) > 0 && totalWeight > 10000 {
		v.add("allocation traffic weights sum to %d, must be <= 10000", totalWeight)
	}
	if err := p.Trace.Validate(); err != nil {
		v.add("%v", err)
	}
	if p.Trace.Epoch != p.Epoch {
		v.add("trace.epoch %d must match plan.epoch %d", p.Trace.Epoch, p.Epoch)
	}
	return v.err()
}

func (k VirtualKey) Validate() error {
	var v validationErrors
	if strings.TrimSpace(k.KeyID) == "" {
		v.add("keyId is required")
	}
	if strings.TrimSpace(k.Tenant) == "" {
		v.add("tenant is required")
	}
	if strings.TrimSpace(k.Partition) == "" {
		v.add("partition is required")
	}
	raw, err := hex.DecodeString(k.KeyHashSHA256)
	if err != nil || len(raw) != 32 {
		v.add("keyHashSha256 must be a 64-character hex SHA-256 digest")
	}
	if len(k.AllowedPoolSets) == 0 {
		v.add("allowedPoolSets must not be empty")
	}
	if k.RPMLimit < 0 || k.TPMLimit < 0 || k.MaxConcurrency < 0 || k.DailyBudgetUSD < 0 || k.MonthlyBudgetUSD < 0 {
		v.add("limits and budgets must be non-negative")
	}
	return v.err()
}

func (d DrainRecord) Validate() error {
	var v validationErrors
	if strings.TrimSpace(d.Pool) == "" {
		v.add("pool is required")
	}
	if strings.TrimSpace(d.Reason) == "" {
		v.add("reason is required")
	}
	if d.CreatedAt.IsZero() {
		v.add("createdAt is required")
	}
	return v.err()
}

func (f FreezeState) Validate() error {
	var v validationErrors
	if strings.TrimSpace(f.Reason) == "" {
		v.add("reason is required")
	}
	if f.CreatedAt.IsZero() {
		v.add("createdAt is required")
	}
	return v.err()
}

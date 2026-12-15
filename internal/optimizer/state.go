package optimizer

import (
	"fmt"
	"strings"
	"time"

	"github.com/radryc/atlas/internal/domain"
)

// DerivePoolState applies the Pool Health state machine to the latest supply
// snapshot and explicit operator/compiler overrides.
func DerivePoolState(poolName string, supply *domain.SupplySnapshot, workload *domain.WorkloadSupply, w domain.WorkloadCapacity, now time.Time, outOfSync bool, override domain.PoolHealthState) domain.PoolHealthState {
	if override != "" {
		return override
	}
	if outOfSync {
		return domain.PoolOutOfSync
	}
	if supply == nil {
		return domain.PoolUnreachable
	}
	if now.Sub(supply.ObservedAt) > DefaultHeartbeatTimeout {
		return domain.PoolUnreachable
	}
	if len(supply.StockoutSignals) > 0 {
		return domain.PoolStockoutCooldown
	}
	if supply.PreemptionNotices > 0 {
		return domain.PoolPreempting
	}
	trig := w.Normalized().Spec.Triggers
	if workload != nil {
		util := max64(workload.AvgCPUUtilization, workload.AvgMemUtilization)
		if workload.MaxPendingAgeSec > trig.PendingPodTimeoutSec && util > trig.UtilizationWatermark {
			return domain.PoolConstrained
		}
		if util >= trig.UtilizationWatermark {
			return domain.PoolConstrained
		}
		if trig.QueueDepthWatermark > 0 && workload.QueueDepth >= trig.QueueDepthWatermark {
			return domain.PoolConstrained
		}
		if trig.P99LatencyMs > 0 && workload.P99LatencyMs > trig.P99LatencyMs {
			return domain.PoolConstrained
		}
		if trig.Error429Rate > 0 && workload.Error429Rate > trig.Error429Rate {
			return domain.PoolConstrained
		}
	}
	_ = poolName
	return domain.PoolHealthy
}

// DeriveTrigger classifies the spillover severity for the current cycle.
func DeriveTrigger(w domain.WorkloadCapacity, pools map[string]*poolContext, homePool string) string {
	wn := w.Normalized()
	trig := wn.Spec.Triggers
	for _, ctx := range pools {
		if ctx.state == domain.PoolStockoutCooldown || (ctx.hasSupply && len(ctx.supply.StockoutSignals) > 0) {
			return "stockout"
		}
	}
	for _, ctx := range pools {
		if ctx.state == domain.PoolPreempting || (ctx.hasSupply && ctx.supply.PreemptionNotices > 0) {
			return "preemption"
		}
	}
	home := pools[homePool]
	if home != nil && home.workload != nil {
		util := max64(home.workload.AvgCPUUtilization, home.workload.AvgMemUtilization)
		if home.workload.MaxPendingAgeSec > trig.PendingPodTimeoutSec && util > trig.UtilizationWatermark {
			return "pending_timeout"
		}
	}
	for _, ctx := range pools {
		if ctx.workload == nil {
			continue
		}
		ws := ctx.workload
		util := max64(ws.AvgCPUUtilization, ws.AvgMemUtilization)
		if util >= trig.UtilizationWatermark {
			return "utilization"
		}
		if trig.QueueDepthWatermark > 0 && ws.QueueDepth >= trig.QueueDepthWatermark {
			return "utilization"
		}
		if trig.P99LatencyMs > 0 && ws.P99LatencyMs > trig.P99LatencyMs {
			return "utilization"
		}
		if trig.Error429Rate > 0 && ws.Error429Rate > trig.Error429Rate {
			return "utilization"
		}
	}
	return "steady"
}

func max64(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}

func clamp01(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

func workloadKey(w domain.WorkloadCapacity) string {
	s := w.Spec
	return strings.Join([]string{s.Tenant, s.Partition, s.Service}, "/")
}

func splitWorkloadKey(key string) (tenant, partition, service string, ok bool) {
	parts := strings.Split(key, "/")
	if len(parts) != 3 {
		return "", "", "", false
	}
	return parts[0], parts[1], parts[2], true
}

func describeReleases(releases []string) string {
	if len(releases) == 0 {
		return "none"
	}
	return strings.Join(releases, ",")
}

func formatTriggerSummary(trigger string, totalTargets int, totalCost float64, extra string) string {
	base := fmt.Sprintf("%s: %d target replica(s), estimated $%.4f/hr", trigger, totalTargets, totalCost)
	if extra != "" {
		base += "; " + extra
	}
	return base
}

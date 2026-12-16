package supply

import (
	"testing"
	"time"

	"github.com/radryc/atlas/internal/domain"
)

func TestBuildSnapshotAggregatesSupplyAndWorkloads(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	obs := Observation{
		Pool: "aws-eu", ClusterName: "prod-aws-eu-1",
		Nodes: []Node{
			{Name: "n1", AllocatableCPU: 4000, AllocatableMem: 4 << 30, AllocatableAccel: 1},
			{Name: "n2", AllocatableCPU: 8000, AllocatableMem: 8 << 30},
			{Name: "bad", AllocatableCPU: 99999, Unschedulable: true},
		},
		Deployments: []Deployment{{
			Name: "checkout", Namespace: "commerce",
			Labels: map[string]string{
				"strata.io/tenant": "acme", "guardian.strata.io/partition": "prod",
				"strata.io/service": "checkout", "guardian.strata.io/release-hash": "v2",
			},
			Replicas: 4, ReadyReplicas: 2,
		}},
		Pods: []Pod{
			{
				Name: "ready", Namespace: "commerce", Phase: "Running", Ready: true,
				Labels:      map[string]string{"strata.io/tenant": "acme", "guardian.strata.io/partition": "prod", "strata.io/service": "checkout", "guardian.strata.io/release-hash": "v2"},
				RequestsCPU: 1000, RequestsMem: 1 << 30,
			},
			{
				Name: "pending", Namespace: "commerce", Phase: "Pending", CreatedAt: now.Add(-90 * time.Second),
				Labels:      map[string]string{"strata.io/tenant": "acme", "guardian.strata.io/partition": "prod", "strata.io/service": "checkout"},
				RequestsCPU: 500, RequestsMem: 512 << 20,
			},
		},
		Metrics: map[string]WorkloadMetrics{
			"acme/prod/checkout": {AvgCPU: 0.8, AvgMem: 0.6, P99LatencyMs: 120, Error5xxRate: 0.01, QueueDepth: 7},
		},
		StockoutEvents:        []string{"InsufficientInstanceCapacity"},
		PreemptionNotices:     1,
		MeasuredRTTFromHomeMs: map[string]float64{"home": 25},
	}
	snap, err := BuildSnapshot(obs, now)
	if err != nil {
		t.Fatalf("BuildSnapshot: %v", err)
	}
	if snap.AllocatableCPU != 12000 || snap.AllocatableMemBytes != 12<<30 || snap.AllocatableAccel != 1 {
		t.Fatalf("allocatable aggregation wrong: %+v", snap)
	}
	if snap.RequestedCPU != 1500 || snap.RequestedMemBytes != (1<<30)+(512<<20) {
		t.Fatalf("requested aggregation wrong: %+v", snap)
	}
	if snap.PreemptionNotices != 1 || len(snap.StockoutSignals) != 1 || snap.MeasuredRTTFromHomeMs["home"] != 25 {
		t.Fatalf("signals wrong: %+v", snap)
	}
	if len(snap.Workloads) != 1 {
		t.Fatalf("workloads = %+v", snap.Workloads)
	}
	ws := snap.Workloads[0]
	if ws.Tenant != "acme" || ws.Partition != "prod" || ws.Service != "checkout" {
		t.Fatalf("workload identity = %+v", ws)
	}
	if ws.DesiredReplicas != 4 || ws.ReadyReplicas != 2 || ws.PendingReplicas != 1 || ws.MaxPendingAgeSec != 90 {
		t.Fatalf("workload replicas = %+v", ws)
	}
	if len(ws.ObservedReleases) != 1 || ws.ObservedReleases[0] != "v2" {
		t.Fatalf("observed releases = %v", ws.ObservedReleases)
	}
	if ws.AvgCPUUtilization != 0.8 || ws.QueueDepth != 7 {
		t.Fatalf("metrics = %+v", ws)
	}
}

func TestBuildSnapshotUnlabeledWorkloadsAreValid(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	obs := Observation{
		Pool: "aws-eu", ClusterName: "prod-aws-eu-1",
		Nodes: []Node{{Name: "n1", AllocatableCPU: 4000, AllocatableMem: 4 << 30}},
		Deployments: []Deployment{{
			Name: "web", Namespace: "strata", Labels: map[string]string{"app": "web"},
			Replicas: 2, ReadyReplicas: 1,
		}},
		Pods: []Pod{{
			Name: "web-1", Namespace: "strata", Phase: "Running", Ready: true,
			Labels: map[string]string{"app": "web"}, RequestsCPU: 500, RequestsMem: 256 << 20,
		}},
	}
	snap, err := BuildSnapshot(obs, now)
	if err != nil {
		t.Fatalf("BuildSnapshot: %v", err)
	}
	if len(snap.Workloads) != 1 {
		t.Fatalf("workloads = %+v", snap.Workloads)
	}
	ws := snap.Workloads[0]
	if ws.Tenant != "default" || ws.Partition != "default" || ws.Service != "web" {
		t.Fatalf("workload identity = %+v", ws)
	}
}

func TestExponentialCooldownWithJitter(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	tracker := NewCooldownTracker()
	tracker.SetClock(func() time.Time { return now })
	tracker.SetJitter(func(d time.Duration) time.Duration { return d })
	if d := tracker.Trigger("aws-eu"); d != 2*time.Minute {
		t.Fatalf("first cooldown = %v, want 2m", d)
	}
	if !tracker.Active("aws-eu") || tracker.Level("aws-eu") != 1 {
		t.Fatalf("cooldown not active: active=%v level=%d", tracker.Active("aws-eu"), tracker.Level("aws-eu"))
	}
	if d := tracker.Trigger("aws-eu"); d != 5*time.Minute {
		t.Fatalf("second cooldown = %v, want 5m", d)
	}
	if d := tracker.Trigger("aws-eu"); d != 15*time.Minute {
		t.Fatalf("third cooldown = %v, want 15m", d)
	}
	if d := tracker.Trigger("aws-eu"); d != 15*time.Minute {
		t.Fatalf("capped cooldown = %v, want 15m", d)
	}
	now = now.Add(16 * time.Minute)
	if tracker.Active("aws-eu") {
		t.Fatal("expired cooldown should be inactive")
	}
	if d := tracker.Trigger("aws-eu"); d != 2*time.Minute {
		t.Fatalf("cooldown after expiry = %v, want reset 2m", d)
	}
	tracker.Reset("aws-eu")
	if tracker.Active("aws-eu") || tracker.Level("aws-eu") != 0 {
		t.Fatal("reset failed")
	}
}

func TestClassifyEventIgnoresSchedulerPreemptionHint(t *testing.T) {
	stockout, preemption := ClassifyEvent(CapacityEvent{
		Kind:    "Pod",
		Reason:  "FailedScheduling",
		Message: "0/1 nodes are available: 1 node(s) had untolerated taint(s). preemption: 0/1 nodes are available: 1 Preemption is not helpful for scheduling.",
	})
	if stockout || preemption {
		t.Fatalf("scheduler hint classified as stockout=%v preemption=%v", stockout, preemption)
	}
	stockout, preemption = ClassifyEvent(CapacityEvent{Kind: "Pod", Reason: "Preempted", Message: "pod preempted on spot node"})
	if stockout || !preemption {
		t.Fatalf("real preemption classified as stockout=%v preemption=%v", stockout, preemption)
	}
}

func TestStockoutWatcherClassifiesEvents(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	watcher := NewStockoutWatcher()
	watcher.Cooldowns.SetClock(func() time.Time { return now })
	watcher.Cooldowns.SetJitter(func(d time.Duration) time.Duration { return d })
	states := watcher.Observe([]CapacityEvent{
		{Pool: "aws-eu", Kind: "NodeClaim", Reason: "InsufficientInstanceCapacity", Message: "no capacity", At: now},
		{Pool: "gcp-eu", Kind: "Node", Reason: "SpotInterruption", Message: "node terminating", At: now},
		{Pool: "onprem", Kind: "Event", Reason: "Normal", Message: "healthy", At: now},
	})
	if len(states) != 2 {
		t.Fatalf("states = %+v, want 2", states)
	}
	if states[0].Pool != "aws-eu" || states[0].State != domain.PoolStockoutCooldown || states[0].Until.IsZero() {
		t.Fatalf("stockout state wrong: %+v", states[0])
	}
	if !watcher.Cooldowns.Active("aws-eu") {
		t.Fatal("stockout pool should be in cooldown")
	}
	if states[1].Pool != "gcp-eu" || states[1].State != domain.PoolPreempting || !states[1].Preemption {
		t.Fatalf("preemption state wrong: %+v", states[1])
	}
}

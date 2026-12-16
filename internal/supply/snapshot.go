// Package supply builds Atlas SupplySnapshots and tracks capacity events such
// as stockouts, spot preemptions, and doctor-cost rate freshness.
package supply

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/radryc/atlas/internal/domain"
)

type Node struct {
	Name             string
	AllocatableCPU   int64
	AllocatableMem   int64
	AllocatableAccel int
	Unschedulable    bool
	Taints           []string
	Labels           map[string]string
}

type Pod struct {
	Name          string
	Namespace     string
	NodeName      string
	Phase         string
	CreatedAt     time.Time
	Labels        map[string]string
	Ready         bool
	RequestsCPU   int64
	RequestsMem   int64
	RequestsAccel int
}

type Deployment struct {
	Name          string
	Namespace     string
	Labels        map[string]string
	Replicas      int
	ReadyReplicas int
}

type WorkloadMetrics struct {
	AvgCPU       float64
	AvgMem       float64
	P99LatencyMs float64
	Error5xxRate float64
	Error429Rate float64
	QueueDepth   int64
	Desired      int
}

type Observation struct {
	Pool                  string
	ClusterName           string
	ObservedAt            time.Time
	Nodes                 []Node
	Pods                  []Pod
	Deployments           []Deployment
	Metrics               map[string]WorkloadMetrics
	StockoutEvents        []string
	CapacityEvents        []CapacityEvent
	PreemptionNotices     int
	MeasuredRTTFromHomeMs map[string]float64
}

func labelValue(labels map[string]string, keys ...string) string {
	for _, key := range keys {
		if v := strings.TrimSpace(labels[key]); v != "" {
			return v
		}
	}
	return ""
}

func workloadIdentity(labels map[string]string) (tenant, partition, service string) {
	tenant = labelValue(labels, "strata.io/tenant", "atlas.strata.io/tenant", "guardian.strata.io/tenant")
	if tenant == "" {
		tenant = "default"
	}
	partition = labelValue(labels, "guardian.strata.io/partition", "strata.io/partition", "atlas.strata.io/partition")
	if partition == "" {
		// Unlabeled substrate workloads still produce a valid supply snapshot;
		// Atlas ignores them unless a WorkloadCapacity targets default/default.
		partition = "default"
	}
	service = labelValue(labels, "strata.io/service", "atlas.strata.io/service", "app.kubernetes.io/name", "app", "k8s-app")
	if service == "" {
		service = "unknown"
	}
	return tenant, partition, service
}

func metricsKey(tenant, partition, service string) []string {
	return []string{
		tenant + "/" + partition + "/" + service,
		partition + "/" + service,
		service,
	}
}

// BuildSnapshot aggregates node allocatable resources, pod requests, workload
// state, release hashes, and event signals into a domain.SupplySnapshot.
func BuildSnapshot(obs Observation, now time.Time) (domain.SupplySnapshot, error) {
	if strings.TrimSpace(obs.Pool) == "" {
		return domain.SupplySnapshot{}, errors.New("supply: pool is required")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	observedAt := obs.ObservedAt
	if observedAt.IsZero() {
		observedAt = now
	}
	clusterName := obs.ClusterName
	if clusterName == "" {
		clusterName = "cluster-" + obs.Pool
	}
	snap := domain.SupplySnapshot{
		Pool:                  obs.Pool,
		ClusterName:           clusterName,
		ObservedAt:            observedAt.UTC(),
		StockoutSignals:       append([]string(nil), obs.StockoutEvents...),
		PreemptionNotices:     obs.PreemptionNotices,
		MeasuredRTTFromHomeMs: map[string]float64{},
	}
	for k, v := range obs.MeasuredRTTFromHomeMs {
		snap.MeasuredRTTFromHomeMs[k] = v
	}
	for _, n := range obs.Nodes {
		if n.Unschedulable {
			continue
		}
		snap.AllocatableCPU += n.AllocatableCPU
		snap.AllocatableMemBytes += n.AllocatableMem
		snap.AllocatableAccel += n.AllocatableAccel
		for _, taint := range n.Taints {
			lower := strings.ToLower(taint)
			if strings.Contains(lower, "termination") || strings.Contains(lower, "tobedeleted") || strings.Contains(lower, "preempt") {
				snap.PreemptionNotices++
			}
		}
	}
	type wlAgg struct {
		tenant, partition, service string
		desired                    int
		ready                      int
		pending                    int
		maxPendingAge              int
		releases                   map[string]bool
		fromDeployment             bool
	}
	workloads := map[string]*wlAgg{}
	get := func(labels map[string]string) *wlAgg {
		tenant, partition, service := workloadIdentity(labels)
		key := tenant + "/" + partition + "/" + service
		agg, ok := workloads[key]
		if !ok {
			agg = &wlAgg{tenant: tenant, partition: partition, service: service, releases: map[string]bool{}}
			workloads[key] = agg
		}
		return agg
	}
	for _, d := range obs.Deployments {
		agg := get(d.Labels)
		agg.fromDeployment = true
		agg.desired += d.Replicas
		agg.ready += d.ReadyReplicas
		if rel := labelValue(d.Labels, "guardian.strata.io/release-hash", "atlas.strata.io/release-hash"); rel != "" {
			agg.releases[rel] = true
		}
	}
	for _, p := range obs.Pods {
		if p.Phase == "Succeeded" || p.Phase == "Failed" {
			continue
		}
		snap.RequestedCPU += p.RequestsCPU
		snap.RequestedMemBytes += p.RequestsMem
		snap.RequestedAccel += p.RequestsAccel
		agg := get(p.Labels)
		if rel := labelValue(p.Labels, "guardian.strata.io/release-hash", "atlas.strata.io/release-hash"); rel != "" {
			agg.releases[rel] = true
		}
		if p.Phase == "Pending" {
			agg.pending++
			age := int(now.Sub(p.CreatedAt).Seconds())
			if age > agg.maxPendingAge {
				agg.maxPendingAge = age
			}
		} else if !agg.fromDeployment && p.Ready {
			agg.ready++
		}
	}
	keys := make([]string, 0, len(workloads))
	for k := range workloads {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, key := range keys {
		agg := workloads[key]
		if !agg.fromDeployment {
			agg.desired = agg.ready + agg.pending
		}
		ws := domain.WorkloadSupply{
			Tenant:           agg.tenant,
			Partition:        agg.partition,
			Service:          agg.service,
			DesiredReplicas:  agg.desired,
			ReadyReplicas:    agg.ready,
			PendingReplicas:  agg.pending,
			MaxPendingAgeSec: agg.maxPendingAge,
		}
		for rel := range agg.releases {
			ws.ObservedReleases = append(ws.ObservedReleases, rel)
		}
		sort.Strings(ws.ObservedReleases)
		if obs.Metrics != nil {
			for _, mk := range metricsKey(agg.tenant, agg.partition, agg.service) {
				if m, ok := obs.Metrics[mk]; ok {
					ws.AvgCPUUtilization = m.AvgCPU
					ws.AvgMemUtilization = m.AvgMem
					ws.P99LatencyMs = m.P99LatencyMs
					ws.Error5xxRate = m.Error5xxRate
					ws.Error429Rate = m.Error429Rate
					ws.QueueDepth = m.QueueDepth
					if m.Desired > 0 {
						ws.DesiredReplicas = m.Desired
					}
					break
				}
			}
		}
		snap.Workloads = append(snap.Workloads, ws)
	}
	if err := snap.Validate(); err != nil {
		return domain.SupplySnapshot{}, fmt.Errorf("supply: built invalid snapshot: %w", err)
	}
	return snap, nil
}

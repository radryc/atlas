package domain

import "time"

type PoolHealthState string

const (
	PoolHealthy          PoolHealthState = "HEALTHY"
	PoolConstrained      PoolHealthState = "CONSTRAINED"
	PoolStockoutCooldown PoolHealthState = "STOCKOUT_COOLDOWN"
	PoolPreempting       PoolHealthState = "PREEMPTING"
	PoolOutOfSync        PoolHealthState = "OUT_OF_SYNC"
	PoolDraining         PoolHealthState = "DRAINING"
	PoolUnreachable      PoolHealthState = "UNREACHABLE"
)

type RejectionReason string

const (
	RejectStockoutCooldown    RejectionReason = "STOCKOUT_COOLDOWN"
	RejectVersionSkew         RejectionReason = "VERSION_SKEW"
	RejectResidencyMismatch   RejectionReason = "RESIDENCY_MISMATCH"
	RejectRegionDisallowed    RejectionReason = "REGION_DISALLOWED"
	RejectMaxRTTExceeded      RejectionReason = "MAX_RTT_EXCEEDED"
	RejectBudgetCap           RejectionReason = "BUDGET_CAP"
	RejectDownstreamUnhealthy RejectionReason = "DOWNSTREAM_UNHEALTHY"
	RejectFrozen              RejectionReason = "FROZEN"
	RejectUnreachable         RejectionReason = "UNREACHABLE"
	RejectDraining            RejectionReason = "DRAINING"
	RejectNotReady            RejectionReason = "NOT_READY_GATED"
	RejectDisabled            RejectionReason = "POOL_DISABLED"
)

type WorkloadSupply struct {
	Tenant            string   `yaml:"tenant" json:"tenant"`
	Partition         string   `yaml:"partition" json:"partition"`
	Service           string   `yaml:"service" json:"service"`
	DesiredReplicas   int      `yaml:"desiredReplicas" json:"desiredReplicas"`
	ReadyReplicas     int      `yaml:"readyReplicas" json:"readyReplicas"`
	PendingReplicas   int      `yaml:"pendingReplicas" json:"pendingReplicas"`
	MaxPendingAgeSec  int      `yaml:"maxPendingAgeSec" json:"maxPendingAgeSec"`
	ObservedReleases  []string `yaml:"observedReleases,omitempty" json:"observedReleases,omitempty"`
	AvgCPUUtilization float64  `yaml:"avgCpuUtilization" json:"avgCpuUtilization"`
	AvgMemUtilization float64  `yaml:"avgMemUtilization" json:"avgMemUtilization"`
	P99LatencyMs      float64  `yaml:"p99LatencyMs" json:"p99LatencyMs"`
	Error5xxRate      float64  `yaml:"error5xxRate" json:"error5xxRate"`
	Error429Rate      float64  `yaml:"error429Rate" json:"error429Rate"`
	QueueDepth        int64    `yaml:"queueDepth" json:"queueDepth"`
}

type SupplySnapshot struct {
	Pool                  string             `yaml:"pool" json:"pool"`
	ClusterName           string             `yaml:"clusterName" json:"clusterName"`
	ObservedAt            time.Time          `yaml:"observedAt" json:"observedAt"`
	AllocatableCPU        int64              `yaml:"allocatableCpuMillicores" json:"allocatableCpuMillicores"`
	RequestedCPU          int64              `yaml:"requestedCpuMillicores" json:"requestedCpuMillicores"`
	AllocatableMemBytes   int64              `yaml:"allocatableMemBytes" json:"allocatableMemBytes"`
	RequestedMemBytes     int64              `yaml:"requestedMemBytes" json:"requestedMemBytes"`
	AllocatableAccel      int                `yaml:"allocatableAccel" json:"allocatableAccel"`
	RequestedAccel        int                `yaml:"requestedAccel" json:"requestedAccel"`
	StockoutSignals       []string           `yaml:"stockoutSignals,omitempty" json:"stockoutSignals,omitempty"`
	PreemptionNotices     int                `yaml:"preemptionNotices" json:"preemptionNotices"`
	MeasuredRTTFromHomeMs map[string]float64 `yaml:"measuredRttFromHomeMs,omitempty" json:"measuredRttFromHomeMs,omitempty"`
	Workloads             []WorkloadSupply   `yaml:"workloads,omitempty" json:"workloads,omitempty"`
}

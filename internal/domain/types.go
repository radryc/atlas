// Package domain contains the P0-32 Atlas capacity management data model.
package domain

import "time"

const (
	APIVersionV1Alpha1 = "atlas/v1alpha1"
	StorageRoot        = "/atlas/v1"
)

type ObjectMeta struct {
	Name        string            `yaml:"name" json:"name"`
	Namespace   string            `yaml:"namespace,omitempty" json:"namespace,omitempty"`
	Labels      map[string]string `yaml:"labels,omitempty" json:"labels,omitempty"`
	Annotations map[string]string `yaml:"annotations,omitempty" json:"annotations,omitempty"`
}

type PoolKind string

const (
	PoolKindKubernetes PoolKind = "kubernetes"
	PoolKindAPI        PoolKind = "api"
)

type MarketTier string

const (
	TierReserved MarketTier = "reserved"
	TierOnPrem   MarketTier = "on-prem"
	TierSpot     MarketTier = "spot"
	TierOnDemand MarketTier = "on-demand"
	TierAPI      MarketTier = "api"
)

type CapacityPool struct {
	APIVersion string           `yaml:"apiVersion" json:"apiVersion"`
	Kind       string           `yaml:"kind" json:"kind"`
	Metadata   ObjectMeta       `yaml:"metadata" json:"metadata"`
	Spec       CapacityPoolSpec `yaml:"spec" json:"spec"`
}

type CapacityPoolSpec struct {
	Kind            PoolKind        `yaml:"kind" json:"kind"`
	Cloud           string          `yaml:"cloud" json:"cloud"`
	Region          string          `yaml:"region" json:"region"`
	Zone            string          `yaml:"zone,omitempty" json:"zone,omitempty"`
	MarketTier      MarketTier      `yaml:"marketTier" json:"marketTier"`
	ResidencyTags   []string        `yaml:"residencyTags,omitempty" json:"residencyTags,omitempty"`
	ComplianceTags  []string        `yaml:"complianceTags,omitempty" json:"complianceTags,omitempty"`
	Kubernetes      *K8sPoolSpec    `yaml:"kubernetes,omitempty" json:"kubernetes,omitempty"`
	API             *APIPoolSpec    `yaml:"api,omitempty" json:"api,omitempty"`
	CapacityCeiling ResourceCeiling `yaml:"capacityCeiling,omitempty" json:"capacityCeiling,omitempty"`
	Enabled         bool            `yaml:"enabled" json:"enabled"`
}

type K8sPoolSpec struct {
	PusherRef        string `yaml:"pusherRef" json:"pusherRef"`
	ClusterName      string `yaml:"clusterName" json:"clusterName"`
	NodePool         string `yaml:"nodePool,omitempty" json:"nodePool,omitempty"`
	IngressEndpoint  string `yaml:"ingressEndpoint" json:"ingressEndpoint"`
	TLSSAN           string `yaml:"tlsSAN" json:"tlsSAN"`
	WarmBalloonClass string `yaml:"warmBalloonClass,omitempty" json:"warmBalloonClass,omitempty"`
}

type APIPoolSpec struct {
	Provider       string   `yaml:"provider" json:"provider"`
	BaseURL        string   `yaml:"baseUrl" json:"baseUrl"`
	SecretEnv      string   `yaml:"secretEnv" json:"secretEnv"`
	Models         []string `yaml:"models" json:"models"`
	CompatGroup    string   `yaml:"compatGroup" json:"compatGroup"`
	RPMLimit       int64    `yaml:"rpmLimit" json:"rpmLimit"`
	TPMLimit       int64    `yaml:"tpmLimit" json:"tpmLimit"`
	MaxConcurrency int      `yaml:"maxConcurrency" json:"maxConcurrency"`
	Timeout        string   `yaml:"timeout,omitempty" json:"timeout,omitempty"`
}

type ResourceCeiling struct {
	CPUMillicores int64 `yaml:"cpuMillicores" json:"cpuMillicores"`
	MemoryBytes   int64 `yaml:"memoryBytes" json:"memoryBytes"`
	AccelCount    int   `yaml:"accelCount,omitempty" json:"accelCount,omitempty"`
}

type CapacityPoolSet struct {
	APIVersion string              `yaml:"apiVersion" json:"apiVersion"`
	Kind       string              `yaml:"kind" json:"kind"`
	Metadata   ObjectMeta          `yaml:"metadata" json:"metadata"`
	Spec       CapacityPoolSetSpec `yaml:"spec" json:"spec"`
}

type CapacityPoolSetSpec struct {
	Tenant       string            `yaml:"tenant" json:"tenant"`
	Pools        []string          `yaml:"pools,omitempty" json:"pools,omitempty"`
	Selector     map[string]string `yaml:"selector,omitempty" json:"selector,omitempty"`
	PoolPriority []MarketTier      `yaml:"poolPriority" json:"poolPriority"`
}

type PoolRate struct {
	APIVersion string       `yaml:"apiVersion" json:"apiVersion"`
	Kind       string       `yaml:"kind" json:"kind"`
	Metadata   ObjectMeta   `yaml:"metadata" json:"metadata"`
	Spec       PoolRateSpec `yaml:"spec" json:"spec"`
}

type PoolRateSpec struct {
	Pool                 string             `yaml:"pool" json:"pool"`
	Currency             string             `yaml:"currency" json:"currency"`
	VCPUHourlyUSD        float64            `yaml:"vcpuHourlyUsd" json:"vcpuHourlyUsd"`
	MemoryGiBHourlyUSD   float64            `yaml:"memoryGiBHourlyUsd" json:"memoryGiBHourlyUsd"`
	AccelHourlyUSD       float64            `yaml:"accelHourlyUsd,omitempty" json:"accelHourlyUsd,omitempty"`
	InputPer1MTokensUSD  float64            `yaml:"inputPer1MTokensUsd,omitempty" json:"inputPer1MTokensUsd,omitempty"`
	OutputPer1MTokensUSD float64            `yaml:"outputPer1MTokensUsd,omitempty" json:"outputPer1MTokensUsd,omitempty"`
	EgressUSDPerGBTo     map[string]float64 `yaml:"egressUsdPerGbTo,omitempty" json:"egressUsdPerGbTo,omitempty"`
	Source               string             `yaml:"source" json:"source"`
	UpdatedAt            time.Time          `yaml:"updatedAt" json:"updatedAt"`
}

type Commitment struct {
	APIVersion string         `yaml:"apiVersion" json:"apiVersion"`
	Kind       string         `yaml:"kind" json:"kind"`
	Metadata   ObjectMeta     `yaml:"metadata" json:"metadata"`
	Spec       CommitmentSpec `yaml:"spec" json:"spec"`
}

type CommitmentSpec struct {
	Pool           string    `yaml:"pool" json:"pool"`
	ReservedVCPU   float64   `yaml:"reservedVcpu" json:"reservedVcpu"`
	ReservedMemGiB float64   `yaml:"reservedMemGiB" json:"reservedMemGiB"`
	ReservedAccel  int       `yaml:"reservedAccel,omitempty" json:"reservedAccel,omitempty"`
	ExpiresAt      time.Time `yaml:"expiresAt" json:"expiresAt"`
}

type WorkloadCapacity struct {
	APIVersion string               `yaml:"apiVersion" json:"apiVersion"`
	Kind       string               `yaml:"kind" json:"kind"`
	Metadata   ObjectMeta           `yaml:"metadata" json:"metadata"`
	Spec       WorkloadCapacitySpec `yaml:"spec" json:"spec"`
}

type WorkloadCapacitySpec struct {
	Tenant            string               `yaml:"tenant" json:"tenant"`
	Partition         string               `yaml:"partition" json:"partition"`
	Intent            string               `yaml:"intent" json:"intent"`
	Service           string               `yaml:"service" json:"service"`
	Namespace         string               `yaml:"namespace" json:"namespace"`
	DeploymentName    string               `yaml:"deploymentName" json:"deploymentName"`
	PoolSet           string               `yaml:"poolSet" json:"poolSet"`
	HomePool          string               `yaml:"homePool" json:"homePool"`
	Strategy          string               `yaml:"strategy" json:"strategy"`
	VersionSkewPolicy string               `yaml:"versionSkewPolicy" json:"versionSkewPolicy"`
	Shape             ResourceShape        `yaml:"shape" json:"shape"`
	Bounds            CapacityBounds       `yaml:"bounds" json:"bounds"`
	Triggers          SpilloverTriggers    `yaml:"triggers" json:"triggers"`
	Constraints       PlacementConstraints `yaml:"constraints" json:"constraints"`
	Hysteresis        HysteresisPolicy     `yaml:"hysteresis" json:"hysteresis"`
}

type ResourceShape struct {
	CPUMillicores    int64   `yaml:"cpuMillicores" json:"cpuMillicores"`
	MemoryBytes      int64   `yaml:"memoryBytes" json:"memoryBytes"`
	AccelCount       int     `yaml:"accelCount,omitempty" json:"accelCount,omitempty"`
	AccelModel       string  `yaml:"accelModel,omitempty" json:"accelModel,omitempty"`
	EstEgressGBPerHr float64 `yaml:"estEgressGbPerHr" json:"estEgressGbPerHr"`
}

type CapacityBounds struct {
	MinReplicas         int     `yaml:"minReplicas" json:"minReplicas"`
	MaxReplicas         int     `yaml:"maxReplicas" json:"maxReplicas"`
	MinWarmPerSpillPool int     `yaml:"minWarmPerSpillPool" json:"minWarmPerSpillPool"`
	MaxHourlySpendUSD   float64 `yaml:"maxHourlySpendUsd" json:"maxHourlySpendUsd"`
	MaxScaleStepPerMin  int     `yaml:"maxScaleStepPerMin" json:"maxScaleStepPerMin"`
}

type SpilloverTriggers struct {
	UtilizationWatermark float64 `yaml:"utilizationWatermark" json:"utilizationWatermark"`
	QueueDepthWatermark  int64   `yaml:"queueDepthWatermark,omitempty" json:"queueDepthWatermark,omitempty"`
	PendingPodTimeoutSec int     `yaml:"pendingPodTimeoutSec" json:"pendingPodTimeoutSec"`
	P99LatencyMs         float64 `yaml:"p99LatencyMs,omitempty" json:"p99LatencyMs,omitempty"`
	Error429Rate         float64 `yaml:"error429Rate,omitempty" json:"error429Rate,omitempty"`
}

type PlacementConstraints struct {
	AllowedRegions     []string `yaml:"allowedRegions,omitempty" json:"allowedRegions,omitempty"`
	RequiredResidency  []string `yaml:"requiredResidency,omitempty" json:"requiredResidency,omitempty"`
	MaxCrossCloudRTTMs float64  `yaml:"maxCrossCloudRttMs" json:"maxCrossCloudRttMs"`
}

type HysteresisPolicy struct {
	MinSavingsRatio float64 `yaml:"minSavingsRatio" json:"minSavingsRatio"`
	DwellSeconds    int     `yaml:"dwellSeconds" json:"dwellSeconds"`
	DrainTimeoutSec int     `yaml:"drainTimeoutSec" json:"drainTimeoutSec"`
}

type VirtualKey struct {
	KeyID            string   `yaml:"keyId" json:"keyId"`
	Tenant           string   `yaml:"tenant" json:"tenant"`
	Partition        string   `yaml:"partition" json:"partition"`
	KeyHashSHA256    string   `yaml:"keyHashSha256" json:"keyHashSha256"`
	AllowedPoolSets  []string `yaml:"allowedPoolSets" json:"allowedPoolSets"`
	AllowedModels    []string `yaml:"allowedModels" json:"allowedModels"`
	RPMLimit         int64    `yaml:"rpmLimit" json:"rpmLimit"`
	TPMLimit         int64    `yaml:"tpmLimit" json:"tpmLimit"`
	MaxConcurrency   int      `yaml:"maxConcurrency,omitempty" json:"maxConcurrency,omitempty"`
	DailyBudgetUSD   float64  `yaml:"dailyBudgetUsd" json:"dailyBudgetUsd"`
	MonthlyBudgetUSD float64  `yaml:"monthlyBudgetUsd" json:"monthlyBudgetUsd"`
	Enabled          bool     `yaml:"enabled" json:"enabled"`
}

type DrainRecord struct {
	Pool      string    `yaml:"pool" json:"pool"`
	Reason    string    `yaml:"reason" json:"reason"`
	TTL       string    `yaml:"ttl,omitempty" json:"ttl,omitempty"`
	ExpiresAt time.Time `yaml:"expiresAt,omitempty" json:"expiresAt,omitempty"`
	CreatedAt time.Time `yaml:"createdAt" json:"createdAt"`
	CreatedBy string    `yaml:"createdBy,omitempty" json:"createdBy,omitempty"`
}

type FreezeState struct {
	Global     bool      `yaml:"global" json:"global"`
	Partitions []string  `yaml:"partitions,omitempty" json:"partitions,omitempty"`
	Reason     string    `yaml:"reason" json:"reason"`
	CreatedAt  time.Time `yaml:"createdAt" json:"createdAt"`
	CreatedBy  string    `yaml:"createdBy,omitempty" json:"createdBy,omitempty"`
}

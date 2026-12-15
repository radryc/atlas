package domain

import (
	"strings"
	"testing"
	"time"
)

func TestParseCapacityPoolAndPoolSetYAML(t *testing.T) {
	poolYAML := `
apiVersion: atlas/v1alpha1
kind: CapacityPool
metadata:
  name: aws-eu-west-1-reserved
  labels:
    env: prod
spec:
  kind: kubernetes
  cloud: aws
  region: eu-west-1
  marketTier: reserved
  residencyTags: [eu-only, gdpr]
  kubernetes:
    pusherRef: k8s-aws-eu
    clusterName: prod-aws-eu-1
    nodePool: compute-general-reserved
    ingressEndpoint: https://spill.aws-eu.strata.internal:443
    tlsSAN: spiffe://strata/cluster/prod-aws-eu-1/pool/aws-eu-west-1-reserved
  capacityCeiling:
    cpuMillicores: 256000
    memoryBytes: 1099511627776
  enabled: true
`
	p, err := ParseCapacityPool([]byte(poolYAML))
	if err != nil {
		t.Fatalf("parse pool: %v", err)
	}
	if p.Metadata.Name != "aws-eu-west-1-reserved" || p.Spec.MarketTier != TierReserved {
		t.Fatalf("unexpected pool: %+v", p)
	}

	setYAML := `
apiVersion: atlas/v1alpha1
kind: CapacityPoolSet
metadata:
  name: prod-eu-compute
spec:
  tenant: commerce
  pools: [aws-eu-west-1-reserved, gcp-europe-west1-spot, onprem-fra-1]
  poolPriority: [reserved, on-prem, spot, on-demand]
`
	s, err := ParseCapacityPoolSet([]byte(setYAML))
	if err != nil {
		t.Fatalf("parse poolset: %v", err)
	}
	if len(s.Spec.Pools) != 3 || len(s.Spec.EffectivePoolPriority()) != 4 {
		t.Fatalf("unexpected poolset: %+v", s)
	}
}

func TestValidationRejectsInvalidDefinitions(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name string
		err  error
		want string
	}{
		{
			name: "missing tlsSAN",
			err: (CapacityPool{
				APIVersion: APIVersionV1Alpha1, Kind: "CapacityPool", Metadata: ObjectMeta{Name: "p"},
				Spec: CapacityPoolSpec{
					Kind: PoolKindKubernetes, Cloud: "aws", Region: "eu-west-1", MarketTier: TierReserved, Enabled: true,
					Kubernetes: &K8sPoolSpec{PusherRef: "x", ClusterName: "c", IngressEndpoint: "https://x:443"},
				},
			}).Validate(),
			want: "tlsSAN",
		},
		{
			name: "api provider invalid",
			err: (CapacityPool{
				APIVersion: APIVersionV1Alpha1, Kind: "CapacityPool", Metadata: ObjectMeta{Name: "p"},
				Spec: CapacityPoolSpec{
					Kind: PoolKindAPI, Cloud: "openai", Region: "us-east-1", MarketTier: TierAPI, Enabled: true,
					API: &APIPoolSpec{Provider: "bogus", BaseURL: "https://example.com", SecretEnv: "KEY", Models: []string{"m"}},
				},
			}).Validate(),
			want: "provider",
		},
		{
			name: "workload bounds invalid",
			err: (WorkloadCapacity{
				APIVersion: APIVersionV1Alpha1, Kind: "WorkloadCapacity", Metadata: ObjectMeta{Name: "w"},
				Spec: WorkloadCapacitySpec{
					Tenant: "t", Partition: "p", Service: "s", Namespace: "ns", DeploymentName: "d",
					PoolSet: "set", HomePool: "home",
					Shape:  ResourceShape{CPUMillicores: 1000},
					Bounds: CapacityBounds{MinReplicas: 5, MaxReplicas: 2},
				},
			}).Validate(),
			want: "maxReplicas",
		},
		{
			name: "pool rate invalid source",
			err: (PoolRate{
				APIVersion: APIVersionV1Alpha1, Kind: "PoolRate", Metadata: ObjectMeta{Name: "r"},
				Spec: PoolRateSpec{Pool: "p", Currency: "USD", Source: "magic", UpdatedAt: now},
			}).Validate(),
			want: "source",
		},
		{
			name: "virtual key hash invalid",
			err: (VirtualKey{
				KeyID: "k", Tenant: "t", Partition: "p", KeyHashSHA256: "not-a-hash",
				AllowedPoolSets: []string{"set"}, Enabled: true,
			}).Validate(),
			want: "keyHashSha256",
		},
		{
			name: "placement plan duplicate pools",
			err: (PlacementPlan{
				Epoch: 1, WorkloadKey: "t/p/s", GeneratedAt: now, DwellUntil: now.Add(time.Minute),
				State: PlacementStateSteadyLocal,
				Allocations: []PoolAllocation{
					{Pool: "a", TargetReplicas: 1, TrafficWeight: 5000, State: PoolHealthy},
					{Pool: "a", TargetReplicas: 1, TrafficWeight: 5000, State: PoolHealthy},
				},
				Trace: DecisionTrace{Epoch: 1, Timestamp: now, Trigger: "steady", Summary: "ok"},
			}).Validate(),
			want: "duplicate",
		},
		{
			name: "placement plan weight overflow",
			err: (PlacementPlan{
				Epoch: 1, WorkloadKey: "t/p/s", GeneratedAt: now, DwellUntil: now.Add(time.Minute),
				State: PlacementStateSpillingActive,
				Allocations: []PoolAllocation{
					{Pool: "a", TargetReplicas: 1, TrafficWeight: 6000, State: PoolHealthy},
					{Pool: "b", TargetReplicas: 1, TrafficWeight: 6000, State: PoolHealthy},
				},
				Trace: DecisionTrace{Epoch: 1, Timestamp: now, Trigger: "steady", Summary: "ok"},
			}).Validate(),
			want: "traffic weights",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.err == nil {
				t.Fatalf("expected validation error containing %q", tc.want)
			}
			if !strings.Contains(tc.err.Error(), tc.want) {
				t.Fatalf("error %q does not contain %q", tc.err.Error(), tc.want)
			}
		})
	}
}

func TestWorkloadNormalizationDefaults(t *testing.T) {
	w := WorkloadCapacity{
		APIVersion: APIVersionV1Alpha1,
		Kind:       "WorkloadCapacity",
		Metadata:   ObjectMeta{Name: "w"},
		Spec: WorkloadCapacitySpec{
			Tenant: "t", Partition: "p", Service: "s", Namespace: "ns", DeploymentName: "d",
			PoolSet: "set", HomePool: "home",
			Shape:  ResourceShape{CPUMillicores: 1000},
			Bounds: CapacityBounds{MinReplicas: 1, MaxReplicas: 3},
		},
	}
	n := w.Normalized()
	if n.Spec.Strategy != "locality-first-waterfall" || n.Spec.VersionSkewPolicy != "strict" {
		t.Fatalf("unexpected strategy/skew defaults: %+v", n.Spec)
	}
	if n.Spec.Triggers.UtilizationWatermark != 0.70 || n.Spec.Triggers.PendingPodTimeoutSec != 75 {
		t.Fatalf("unexpected trigger defaults: %+v", n.Spec.Triggers)
	}
	if n.Spec.Hysteresis.MinSavingsRatio != 0.15 || n.Spec.Hysteresis.DwellSeconds != 900 || n.Spec.Hysteresis.DrainTimeoutSec != 60 {
		t.Fatalf("unexpected hysteresis defaults: %+v", n.Spec.Hysteresis)
	}
	if err := n.Validate(); err != nil {
		t.Fatalf("normalized workload should validate: %v", err)
	}
}

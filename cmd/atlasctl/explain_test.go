package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/radryc/atlas/internal/domain"
)

const cliScenarioYAML = `
workload:
  apiVersion: atlas/v1alpha1
  kind: WorkloadCapacity
  metadata:
    name: checkout
  spec:
    tenant: acme
    partition: prod
    intent: serve
    service: checkout
    namespace: commerce
    deploymentName: checkout
    poolSet: prod-eu
    homePool: aws-reserved
    strategy: locality-first-waterfall
    versionSkewPolicy: strict
    shape:
      cpuMillicores: 1000
      memoryBytes: 1073741824
      estEgressGbPerHr: 10
    bounds:
      minReplicas: 2
      maxReplicas: 20
      minWarmPerSpillPool: 0
      maxHourlySpendUsd: 0
      maxScaleStepPerMin: 0
    triggers:
      utilizationWatermark: 0.70
      pendingPodTimeoutSec: 75
    constraints:
      maxCrossCloudRttMs: 500
    hysteresis:
      minSavingsRatio: 0.15
      dwellSeconds: 900
      drainTimeoutSec: 60
poolSet:
  apiVersion: atlas/v1alpha1
  kind: CapacityPoolSet
  metadata:
    name: prod-eu
  spec:
    tenant: acme
    pools: [aws-reserved, gcp-spot]
    poolPriority: [reserved, spot]
pools:
  - apiVersion: atlas/v1alpha1
    kind: CapacityPool
    metadata:
      name: aws-reserved
    spec:
      kind: kubernetes
      cloud: aws
      region: eu-west-1
      marketTier: reserved
      kubernetes:
        pusherRef: k8s-aws-eu
        clusterName: cluster-aws
        ingressEndpoint: https://aws.strata.internal:443
        tlsSAN: spiffe://strata/cluster/cluster-aws/pool/aws-reserved
      enabled: true
  - apiVersion: atlas/v1alpha1
    kind: CapacityPool
    metadata:
      name: gcp-spot
    spec:
      kind: kubernetes
      cloud: gcp
      region: europe-west1
      marketTier: spot
      kubernetes:
        pusherRef: k8s-gcp-eu
        clusterName: cluster-gcp
        ingressEndpoint: https://gcp.strata.internal:443
        tlsSAN: spiffe://strata/cluster/cluster-gcp/pool/gcp-spot
      enabled: true
rates:
  - apiVersion: atlas/v1alpha1
    kind: PoolRate
    metadata:
      name: rate-aws
    spec:
      pool: aws-reserved
      currency: USD
      vcpuHourlyUsd: 0.05
      memoryGiBHourlyUsd: 0.005
      source: bootstrap
      updatedAt: 2026-12-15T11:00:00Z
  - apiVersion: atlas/v1alpha1
    kind: PoolRate
    metadata:
      name: rate-gcp
    spec:
      pool: gcp-spot
      currency: USD
      vcpuHourlyUsd: 0.01
      memoryGiBHourlyUsd: 0.002
      source: bootstrap
      updatedAt: 2026-12-15T11:00:00Z
supply:
  - pool: aws-reserved
    clusterName: cluster-aws
    observedAt: 2026-12-15T12:00:00Z
    allocatableCpuMillicores: 3000
    requestedCpuMillicores: 1000
    allocatableMemBytes: 5368709120
    requestedMemBytes: 1073741824
    workloads:
      - tenant: acme
        partition: prod
        service: checkout
        desiredReplicas: 5
        readyReplicas: 1
        observedReleases: [v2]
        avgCpuUtilization: 0.2
  - pool: gcp-spot
    clusterName: cluster-gcp
    observedAt: 2026-12-15T12:00:00Z
    allocatableCpuMillicores: 100000
    requestedCpuMillicores: 1000
    allocatableMemBytes: 107374182400
    requestedMemBytes: 1073741824
    measuredRttFromHomeMs:
      aws-reserved: 40
    workloads:
      - tenant: acme
        partition: prod
        service: checkout
        desiredReplicas: 5
        readyReplicas: 1
        observedReleases: [v2]
        avgCpuUtilization: 0.2
expectedRelease: v2
desiredReplicas: 5
now: 2026-12-15T12:00:00Z
`

func TestExplainAndSimulateCLI(t *testing.T) {
	dir := t.TempDir()
	snapPath := filepath.Join(dir, "scenario.yaml")
	if err := os.WriteFile(snapPath, []byte(cliScenarioYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	var out, errBuf bytes.Buffer
	if code := run([]string{"simulate", "--snapshot", snapPath, "--replicas", "5", "--format", "json"}, &out, &errBuf); code != 0 {
		t.Fatalf("simulate failed: code=%d stderr=%s", code, errBuf.String())
	}
	var plan domain.PlacementPlan
	if err := json.Unmarshal(out.Bytes(), &plan); err != nil {
		t.Fatalf("decode simulate output: %v\n%s", err, out.String())
	}
	if plan.Epoch != 1 || plan.Trace.Trigger != "steady" {
		t.Fatalf("unexpected plan: epoch=%d trigger=%s", plan.Epoch, plan.Trace.Trigger)
	}
	if len(plan.Trace.Candidates) != 2 {
		t.Fatalf("candidates = %d, want 2", len(plan.Trace.Candidates))
	}
	if allocationTarget(plan, "aws-reserved") != 3 || allocationTarget(plan, "gcp-spot") != 2 {
		t.Fatalf("unexpected allocations: %+v", plan.Allocations)
	}

	// Simulate failing the spill pool and verify explainability reason.
	out.Reset()
	errBuf.Reset()
	if code := run([]string{"simulate", "--snapshot", snapPath, "--fail-pool", "aws-reserved", "--json"}, &out, &errBuf); code != 0 {
		t.Fatalf("simulate fail-pool failed: %s", errBuf.String())
	}
	var failedPlan domain.PlacementPlan
	if err := json.Unmarshal(out.Bytes(), &failedPlan); err != nil {
		t.Fatal(err)
	}
	foundReject := false
	for _, c := range failedPlan.Trace.Candidates {
		if c.Pool == "aws-reserved" && !c.Accepted && c.RejectionReason == domain.RejectUnreachable {
			foundReject = true
		}
	}
	if !foundReject {
		t.Fatalf("expected aws-reserved rejected UNREACHABLE: %+v", failedPlan.Trace.Candidates)
	}

	// Write plan and run explain from file.
	planPath := filepath.Join(dir, "plan.json")
	data, _ := json.MarshalIndent(plan, "", "  ")
	if err := os.WriteFile(planPath, data, 0o644); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	errBuf.Reset()
	if code := run([]string{"explain", "prod/checkout", "--plan", planPath}, &out, &errBuf); code != 0 {
		t.Fatalf("explain failed: %s", errBuf.String())
	}
	text := out.String()
	for _, want := range []string{"DecisionTrace", "aws-reserved", "gcp-spot", "Candidates"} {
		if !strings.Contains(text, want) {
			t.Fatalf("explain output missing %q:\n%s", want, text)
		}
	}

	// Drain/freeze store operations.
	storeDir := filepath.Join(dir, "store")
	out.Reset()
	errBuf.Reset()
	if code := run([]string{"drain", "gcp-spot", "--reason", "maintenance", "--ttl", "2h", "--store", storeDir}, &out, &errBuf); code != 0 {
		t.Fatalf("drain failed: %s", errBuf.String())
	}
	out.Reset()
	if code := run([]string{"freeze", "--partition", "prod", "--reason", "release window", "--store", storeDir}, &out, &errBuf); code != 0 {
		t.Fatalf("freeze failed: %s", errBuf.String())
	}
	if _, err := os.Stat(filepath.Join(storeDir, "atlas", "v1", "freeze.yaml")); err != nil {
		t.Fatalf("freeze file missing: %v", err)
	}
	// Virtual key create/list/revoke CLI flow.
	out.Reset()
	errBuf.Reset()
	if code := run([]string{"keys", "create", "--tenant", "acme", "--partition", "prod", "--poolset", "prod-eu", "--store", storeDir, "--format", "json"}, &out, &errBuf); code != 0 {
		t.Fatalf("keys create failed: %s", errBuf.String())
	}
	var created struct {
		KeyID      string            `json:"keyId"`
		RawKey     string            `json:"rawKey"`
		VirtualKey domain.VirtualKey `json:"virtualKey"`
	}
	if err := json.Unmarshal(out.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.KeyID == "" || !strings.HasPrefix(created.RawKey, "sk-strata-") || created.VirtualKey.KeyHashSHA256 == "" {
		t.Fatalf("unexpected created key: %+v", created)
	}
	out.Reset()
	if code := run([]string{"keys", "list", "--tenant", "acme", "--store", storeDir, "--format", "json"}, &out, &errBuf); code != 0 {
		t.Fatalf("keys list failed: %s", errBuf.String())
	}
	if !strings.Contains(out.String(), created.KeyID) {
		t.Fatalf("keys list missing created key: %s", out.String())
	}
	out.Reset()
	if code := run([]string{"keys", "revoke", created.KeyID, "--tenant", "acme", "--store", storeDir}, &out, &errBuf); code != 0 {
		t.Fatalf("keys revoke failed: %s", errBuf.String())
	}
}

func allocationTarget(plan domain.PlacementPlan, pool string) int {
	for _, a := range plan.Allocations {
		if a.Pool == pool {
			return a.TargetReplicas
		}
	}
	return 0
}

var _ = time.Now

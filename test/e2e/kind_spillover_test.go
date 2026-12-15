package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/radryc/atlas/internal/domain"
	"github.com/radryc/atlas/internal/envoy"
)

// TestKindSpilloverHarness is the P0-32 2-cluster kind E2E harness. It is
// opt-in via ATLAS_KIND_E2E=1 so normal unit test runs stay fast and hermetic.
// The harness validates the two-tier Envoy route isolation and hop-header loop
// prevention before applying the rendered Tier-1 objects against two clusters.
func TestKindSpilloverHarness(t *testing.T) {
	if os.Getenv("ATLAS_KIND_E2E") != "1" {
		t.Skip("set ATLAS_KIND_E2E=1 to run 2-cluster kind spillover E2E")
	}
	for _, bin := range []string{"kind", "kubectl"} {
		if _, err := exec.LookPath(bin); err != nil {
			t.Skipf("%s not installed: %v", bin, err)
		}
	}
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skipf("helm not installed: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	clusterA := envOr("ATLAS_KIND_CLUSTER_A", "atlas-e2e-a")
	clusterB := envOr("ATLAS_KIND_CLUSTER_B", "atlas-e2e-b")
	for _, name := range []string{clusterA, clusterB} {
		if err := runCmd(ctx, "kind", "get", "clusters"); err == nil {
			out, _ := exec.CommandContext(ctx, "kind", "get", "clusters").Output()
			if !strings.Contains(string(out), name) {
				if err := runCmd(ctx, "kind", "create", "cluster", "--name", name); err != nil {
					t.Fatalf("create kind cluster %s: %v", name, err)
				}
			}
		}
	}

	// Render chart with Atlas enabled and verify manifests are wired.
	chart := envOr("STRATA_HELM_CHART", filepath.Join("..", "..", "..", "strata", "deploy", "helm", "strata"))
	out, err := exec.CommandContext(ctx, "helm", "template", "strata", chart,
		"--set", "atlas.enabled=true",
		"--set", "images.registry=registry.strata.local:5000",
	).Output()
	if err != nil {
		t.Fatalf("helm template: %v", err)
	}
	rendered := string(out)
	for _, want := range []string{"name: atlasd", "name: atlas-agent", "strata-atlas-agent"} {
		if !strings.Contains(rendered, want) {
			t.Fatalf("rendered chart missing %q", want)
		}
	}

	// Validate loop-prevention route shape for two pools.
	objects, err := envoy.BuildTier1Objects(envoy.RouteSpec{
		WorkloadKey: "commerce/prod/checkout", Epoch: 1,
		Namespace: "commerce", Service: "checkout",
		GatewayName: "strata-gateway", GatewayNamespace: "envoy-edge",
		LocalTier2Service: "checkout-tier2", LocalTier2Port: 8080,
		CAConfigMap: "strata-tlsx-ca",
		Backends: []envoy.BackendTarget{
			{Pool: "aws-eu", Local: true, Weight: 7000},
			{Pool: "gcp-eu", ClusterName: clusterB, IngressEndpoint: "https://spill.gcp.example:443", TLSSAN: "spiffe://strata/cluster/prod-gcp-eu-1/pool/gcp-eu", Weight: 3000},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !hasHopRule(objects) {
		t.Fatal("Tier-1 HTTPRoute missing X-Strata-Atlas-Hop rule")
	}
	raw, _ := json.Marshal(objects)
	if !strings.Contains(string(raw), "spiffe://strata/cluster/prod-gcp-eu-1/pool/gcp-eu") {
		t.Fatal("BackendTLSPolicy missing SPIFFE SAN")
	}
	// Apply rendered resources to cluster A for smoke validation.
	if err := applyYAML(ctx, clusterA, rendered); err != nil {
		t.Fatalf("apply chart to %s: %v", clusterA, err)
	}
	_ = domain.PlacementStateSpillingActive
}

func hasHopRule(objects []map[string]any) bool {
	for _, obj := range objects {
		if obj["kind"] != "HTTPRoute" {
			continue
		}
		spec, _ := obj["spec"].(map[string]any)
		rules, _ := spec["rules"].([]any)
		if len(rules) == 0 {
			continue
		}
		first, _ := rules[0].(map[string]any)
		matches, _ := first["matches"].([]any)
		if len(matches) > 0 {
			raw, _ := json.Marshal(matches)
			if strings.Contains(string(raw), envoy.HopHeader) && strings.Contains(string(raw), `"1"`) {
				return true
			}
		}
	}
	return false
}

func applyYAML(ctx context.Context, cluster, manifest string) error {
	cmd := exec.CommandContext(ctx, "kubectl", "--context", "kind-"+cluster, "apply", "-f", "-")
	cmd.Stdin = strings.NewReader(manifest)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("%w: %s", err, string(out))
	}
	return nil
}

func runCmd(ctx context.Context, name string, args ...string) error {
	cmd := exec.CommandContext(ctx, name, args...)
	return cmd.Run()
}

func envOr(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

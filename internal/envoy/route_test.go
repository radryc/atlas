package envoy

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func testRouteSpec() RouteSpec {
	return RouteSpec{
		WorkloadKey: "commerce/prod/checkout", Epoch: 1,
		Namespace: "commerce", Service: "checkout",
		GatewayName: "strata-gateway", GatewayNamespace: "envoy-edge",
		LocalTier2Service: "checkout-tier2", LocalTier2Port: 8080,
		CAConfigMap: "strata-tlsx-ca",
		Backends: []BackendTarget{
			{Pool: "aws-eu", Local: true, Weight: 7000},
			{Pool: "gcp-eu", ClusterName: "prod-gcp-eu-1", IngressEndpoint: "https://spill.gcp.example:443",
				TLSSAN: "spiffe://strata/cluster/prod-gcp-eu-1/pool/gcp-eu", Weight: 3000},
		},
	}
}

func TestBuildTier1ObjectsLoopPreventionAndMTLS(t *testing.T) {
	objs, err := BuildTier1Objects(testRouteSpec())
	if err != nil {
		t.Fatalf("BuildTier1Objects: %v", err)
	}
	if len(objs) != 3 {
		t.Fatalf("objects = %d, want 3 (route+backend+policy)", len(objs))
	}
	route := objs[0]
	if route["kind"] != "HTTPRoute" {
		t.Fatalf("first object kind = %v", route["kind"])
	}
	if !strings.Contains(stringify(route), "X-Strata-Atlas-Hop") || !strings.Contains(stringify(route), `"value":"1"`) {
		t.Fatalf("route missing hop header rule/filter: %s", stringify(route))
	}
	var backend, policy map[string]any
	for _, obj := range objs[1:] {
		switch obj["kind"] {
		case "Backend":
			backend = obj
		case "BackendTLSPolicy":
			policy = obj
		}
	}
	if backend == nil || policy == nil {
		t.Fatalf("missing backend/policy: %+v", objs)
	}
	if !strings.Contains(stringify(backend), `"fqdn":"spill.gcp.example"`) || !strings.Contains(stringify(backend), `"port":443`) {
		t.Fatalf("backend endpoint wrong: %s", stringify(backend))
	}
	if !strings.Contains(stringify(policy), "spiffe://strata/cluster/prod-gcp-eu-1/pool/gcp-eu") ||
		!strings.Contains(stringify(policy), "strata-tlsx-ca") {
		t.Fatalf("BackendTLSPolicy wrong: %s", stringify(policy))
	}
	if !IsHopped(map[string]string{"x-strata-atlas-hop": "1"}) {
		t.Fatal("hop header should be detected case-insensitively")
	}
	if IsHopped(map[string]string{HopHeader: "0"}) {
		t.Fatal("hop 0 must not be treated as looped")
	}
	hdrs := AddHopHeader(nil)
	if !IsHopped(hdrs) {
		t.Fatal("AddHopHeader did not set hop header")
	}
}

func stringify(v any) string {
	b, _ := jsonMarshal(v)
	return string(b)
}

func TestReconcilerMonotonicEpochAndFailStaticCache(t *testing.T) {
	client := &fakeApplyClient{}
	cachePath := t.TempDir() + "/route.json"
	rec := NewReconciler(client, cachePath)
	spec := testRouteSpec()
	if err := rec.Reconcile(context.Background(), spec); err != nil {
		t.Fatalf("reconcile epoch 1: %v", err)
	}
	if client.calls != 1 {
		t.Fatalf("apply calls = %d", client.calls)
	}
	cached, err := rec.LoadCache()
	if err != nil || cached.Epoch != 1 {
		t.Fatalf("cache = %+v err=%v", cached, err)
	}
	spec.Epoch = 2
	if err := rec.Reconcile(context.Background(), spec); err != nil {
		t.Fatalf("reconcile epoch 2: %v", err)
	}
	spec.Epoch = 1
	if err := rec.Reconcile(context.Background(), spec); !errors.Is(err, ErrStaleRouteEpoch) {
		t.Fatalf("stale epoch error = %v", err)
	}
	if client.calls != 2 {
		t.Fatalf("stale epoch must not call apply; calls=%d", client.calls)
	}

	// Apply failure leaves the cached route intact (fail-static).
	client.err = errors.New("apiserver down")
	spec.Epoch = 3
	if err := rec.Reconcile(context.Background(), spec); err == nil {
		t.Fatal("expected apply failure")
	}
	cached, err = rec.LoadCache()
	if err != nil || cached.Epoch != 2 {
		t.Fatalf("failed apply advanced cache: %+v err=%v", cached, err)
	}

	// A restarted reconciler rejects an epoch older than the persistent cache.
	restarted := NewReconciler(&fakeApplyClient{}, cachePath)
	spec.Epoch = 1
	if err := restarted.Reconcile(context.Background(), spec); !errors.Is(err, ErrStaleRouteEpoch) {
		t.Fatalf("restarted reconciler stale error = %v", err)
	}
}

type fakeApplyClient struct {
	calls int
	err   error
}

func (f *fakeApplyClient) Apply(_ context.Context, _ []map[string]any) error {
	f.calls++
	return f.err
}

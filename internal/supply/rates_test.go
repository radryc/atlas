package supply

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/radryc/atlas/internal/domain"
)

func bootstrapRate(pool string, vcpu, mem float64, now time.Time) domain.PoolRate {
	return domain.PoolRate{
		APIVersion: domain.APIVersionV1Alpha1, Kind: "PoolRate",
		Metadata: domain.ObjectMeta{Name: "rate-" + pool},
		Spec: domain.PoolRateSpec{
			Pool: pool, Currency: "USD", VCPUHourlyUSD: vcpu, MemoryGiBHourlyUSD: mem,
			EgressUSDPerGBTo: map[string]float64{"eu": 0.01}, Source: "bootstrap", UpdatedAt: now.Add(-24 * time.Hour),
		},
	}
}

func TestBlendRatesFreshDoctorAndStaleFallback(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	bootstrap := map[string]domain.PoolRate{
		"aws-eu": bootstrapRate("aws-eu", 0.05, 0.01, now),
		"gcp-eu": bootstrapRate("gcp-eu", 0.02, 0.004, now),
	}
	doctor := map[string]DoctorRate{
		"aws-eu": {Pool: "aws-eu", VCPUHourlyUSD: 0.031, MemoryGiBHourlyUSD: 0.007, UpdatedAt: now.Add(-2 * time.Hour), Source: "doctor-cost"},
		"gcp-eu": {Pool: "gcp-eu", VCPUHourlyUSD: 0.001, MemoryGiBHourlyUSD: 0.0001, UpdatedAt: now.Add(-72 * time.Hour), Source: "doctor-cost"},
	}
	blend := BlendRates(bootstrap, doctor, now, DoctorRateMaxAge)
	aws := blend.Rates["aws-eu"]
	if aws.Spec.Source != "doctor-cost" || aws.Spec.VCPUHourlyUSD != 0.031 || aws.Spec.MemoryGiBHourlyUSD != 0.007 {
		t.Fatalf("fresh doctor rate not blended: %+v", aws.Spec)
	}
	if aws.Spec.Currency != "USD" || aws.Spec.EgressUSDPerGBTo["eu"] != 0.01 || aws.Metadata.Name != "rate-aws-eu" {
		t.Fatalf("bootstrap metadata not preserved: %+v", aws)
	}
	gcp := blend.Rates["gcp-eu"]
	if gcp.Spec.Source != "bootstrap" || gcp.Spec.VCPUHourlyUSD != 0.02 {
		t.Fatalf("stale doctor rate should fall back to bootstrap: %+v", gcp.Spec)
	}
	if !blend.Stale || !blend.StalePools["gcp-eu"] || blend.StalePools["aws-eu"] {
		t.Fatalf("stale map wrong: %+v", blend)
	}
	if !blend.UsedDoctor {
		t.Fatal("expected usedDoctor=true")
	}
	if err := blend.Rates["aws-eu"].Validate(); err != nil {
		t.Fatalf("blended rate invalid: %v", err)
	}
}

func TestHTTPDoctorRateClient(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/cost/rates" || r.URL.Query().Get("tenant") != "acme" {
			t.Errorf("unexpected request %s?%s", r.URL.Path, r.URL.RawQuery)
		}
		if r.Header.Get("Authorization") != "Bearer tok" {
			t.Errorf("auth header = %q", r.Header.Get("Authorization"))
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"rates":{"aws-eu":{"pool":"aws-eu","vcpuHourlyUsd":0.03,"updatedAt":"2026-12-15T10:00:00Z","fresh":true}}}`))
	}))
	defer srv.Close()
	client := &HTTPDoctorRateClient{BaseURL: srv.URL, Token: "tok"}
	rates, err := client.Fetch(context.Background(), "acme")
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if rates["aws-eu"].VCPUHourlyUSD != 0.03 || !rates["aws-eu"].UpdatedAt.Equal(now.Add(-2*time.Hour)) {
		t.Fatalf("rates = %+v", rates)
	}
}

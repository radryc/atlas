package guard

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestDoctorDownstreamCheckerBlocksBreachingSLO(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("partition") != "prod" || r.URL.Query().Get("intent") != "serve" || r.URL.Query().Get("joins") != "db,cache" {
			t.Errorf("unexpected query: %s", r.URL.RawQuery)
		}
		if r.Header.Get("Authorization") != "Bearer tok" {
			t.Errorf("auth header = %q", r.Header.Get("Authorization"))
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/slos":
			_, _ = w.Write([]byte(`{"slos":[{"name":"db-availability","status":"breaching"}]}`))
		case "/v1/errors":
			_, _ = w.Write([]byte(`{"issues":[]}`))
		}
	}))
	defer srv.Close()
	checker := &DoctorDownstreamChecker{BaseURL: srv.URL, Token: "tok"}
	health, err := checker.CheckDownstream(context.Background(), DownstreamCheckRequest{
		Tenant: "acme", Partition: "prod", Intent: "serve", Joins: []string{"db", "cache"},
	})
	if err != nil {
		t.Fatalf("CheckDownstream: %v", err)
	}
	if health.Healthy || len(health.BreachingSLO) == 0 || !strings.Contains(health.BreachingSLO[0], "db-availability") {
		t.Fatalf("expected unhealthy SLO breach, got %+v", health)
	}
	res := Evaluate(Policy{DownstreamUnhealthy: !health.Healthy, LocalSaturated: false}, Snapshot{})
	if !res.DownstreamBlocked || res.Reasons[0] != "DOWNSTREAM_UNHEALTHY" {
		// compare string because domain import is avoided here
		t.Fatalf("guard should block downstream spillover: %+v", res)
	}
}

func TestDoctorDownstreamCheckerHealthyAndErrorRate(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/slos":
			_, _ = w.Write([]byte(`{"slos":[{"name":"db-ok","status":"healthy"}]}`))
		case "/v1/errors":
			_, _ = w.Write([]byte(`{"issues":[{"id":"issue-1","severity":"high","errorRate":0.08,"count":4}]}`))
		}
	}))
	defer srv.Close()
	checker := &DoctorDownstreamChecker{BaseURL: srv.URL}
	health, err := checker.CheckDownstream(context.Background(), DownstreamCheckRequest{
		Tenant: "acme", Partition: "prod", Intent: "serve", Joins: []string{"db"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if health.Healthy || health.ErrorRate < 0.08 || health.Detail == "" {
		t.Fatalf("expected error-rate breach, got %+v", health)
	}
	// No joins => healthy no-op.
	ok, err := checker.CheckDownstream(context.Background(), DownstreamCheckRequest{Partition: "prod"})
	if err != nil || !ok.Healthy {
		t.Fatalf("no-joins check = %+v err=%v", ok, err)
	}
}

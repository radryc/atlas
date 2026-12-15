package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/radryc/atlas/internal/domain"
)

func TestDoctorTimelineEmitter(t *testing.T) {
	var got map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/atlas/events" || r.Method != http.MethodPost {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer tok" {
			t.Errorf("auth = %q", r.Header.Get("Authorization"))
		}
		_ = json.NewDecoder(r.Body).Decode(&got)
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	plan := domain.PlacementPlan{
		Epoch: 7, WorkloadKey: "acme/prod/checkout", GeneratedAt: now, DwellUntil: now.Add(time.Minute),
		State:       domain.PlacementStateSpillingActive,
		Allocations: []domain.PoolAllocation{{Pool: "aws-eu", TargetReplicas: 2, TrafficWeight: 5000, State: domain.PoolHealthy}},
		Trace:       domain.DecisionTrace{Epoch: 7, Timestamp: now, Trigger: "utilization", Summary: "spilled", EstimatedSpendUSD: 0.12},
	}
	emitter := NewDoctorTimelineEmitter(srv.URL, "tok")
	if err := emitter.EmitDecision(context.Background(), plan); err != nil {
		t.Fatalf("EmitDecision: %v", err)
	}
	if got["workloadKey"] != "acme/prod/checkout" || got["tenant"] != "acme" || got["partition"] != "prod" || got["trigger"] != "utilization" {
		t.Fatalf("timeline payload = %+v", got)
	}
	if got["epoch"].(float64) != 7 {
		t.Fatalf("epoch = %v", got["epoch"])
	}
}

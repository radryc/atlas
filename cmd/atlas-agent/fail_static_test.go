package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/radryc/atlas/internal/agent"
	"github.com/radryc/atlas/internal/domain"
	"github.com/radryc/atlas/internal/store"
)

func TestAgentFailStaticAndMonotonicEpochOutage(t *testing.T) {
	cachePath := t.TempDir() + "/last-plan.json"
	cache := store.NewPlanCache(cachePath)
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	plan := &domain.PlacementPlan{
		Epoch: 5, WorkloadKey: "acme/prod/checkout",
		GeneratedAt: now, DwellUntil: now.Add(15 * time.Minute),
		State:       domain.PlacementStateSteadyLocal,
		Allocations: []domain.PoolAllocation{{Pool: "aws-eu", TargetReplicas: 2, TrafficWeight: 10000, State: domain.PoolHealthy}},
		Trace:       domain.DecisionTrace{Epoch: 5, Timestamp: now, Trigger: "steady", Summary: "cached"},
	}
	if err := cache.Accept(plan); err != nil {
		t.Fatal(err)
	}
	// Agent created with no stream (atlasd unreachable) stays fail-static.
	ag := agent.New(agent.Config{Pool: "aws-eu"}, nil, nil, nil, nil, cache)
	loaded, err := ag.FailStatic()
	if err != nil || loaded.Epoch != 5 {
		t.Fatalf("FailStatic = %+v err=%v", loaded, err)
	}
	if !ag.FailStaticActive() {
		t.Fatal("expected fail-static active")
	}
	// Out-of-order replay of an older epoch is rejected during reconnect.
	stale := *plan
	stale.Epoch = 4
	stale.Trace.Epoch = 4
	if err := ag.HandlePlan(context.Background(), &stale); !errors.Is(err, store.ErrStaleEpoch) {
		t.Fatalf("stale replay error = %v", err)
	}
	if cur, err := cache.CurrentEpoch(); err != nil || cur != 5 {
		t.Fatalf("cached epoch = %d err=%v", cur, err)
	}
}

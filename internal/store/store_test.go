package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/radryc/atlas/internal/domain"
)

func mc(reason string) MutationContext {
	return MutationContext{PrincipalID: "tester", Reason: reason, CorrelationID: "corr-1"}
}

func TestFSStoreCASListAudit(t *testing.T) {
	ctx := context.Background()
	s := NewFS(t.TempDir())
	path := PoolPath("aws-eu")

	if _, err := s.Put(ctx, path, []byte("v1"), "wrong", mc("create")); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("expected conflict for missing object with expectation, got %v", err)
	}
	created, err := s.Put(ctx, path, []byte("v1"), "", mc("create pool"))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if created.VersionID == "" {
		t.Fatal("expected version id")
	}
	if _, err := s.Put(ctx, path, []byte("v2"), "", mc("overwrite")); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("expected conflict on empty expected version, got %v", err)
	}
	if _, err := s.Put(ctx, path, []byte("v2"), created.VersionID, mc("update pool")); err != nil {
		t.Fatalf("update: %v", err)
	}
	got, err := s.Get(ctx, "/atlas/v1/"+path)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if string(got.Content) != "v2" {
		t.Fatalf("content = %q, want v2", got.Content)
	}
	if got.VersionID == created.VersionID {
		t.Fatal("version id should change on update")
	}

	// Add a YAML object and list by prefix.
	pool := domain.CapacityPool{
		APIVersion: domain.APIVersionV1Alpha1,
		Kind:       "CapacityPool",
		Metadata:   domain.ObjectMeta{Name: "p2"},
		Spec: domain.CapacityPoolSpec{
			Kind: domain.PoolKindAPI, Cloud: "openai", Region: "us-east-1", MarketTier: domain.TierAPI, Enabled: true,
			API: &domain.APIPoolSpec{Provider: "openai", BaseURL: "https://api.openai.com", SecretEnv: "OPENAI_API_KEY", Models: []string{"gpt"}},
		},
	}
	if _, err := PutYAML(ctx, s, PoolPath("p2"), pool, "", mc("create p2")); err != nil {
		t.Fatalf("put yaml: %v", err)
	}
	var decoded domain.CapacityPool
	if _, err := GetYAML(ctx, s, PoolPath("p2"), &decoded); err != nil {
		t.Fatalf("get yaml: %v", err)
	}
	if decoded.Metadata.Name != "p2" {
		t.Fatalf("decoded pool name = %q", decoded.Metadata.Name)
	}
	paths, err := s.List(ctx, "pools/")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(paths) != 2 {
		t.Fatalf("list = %v, want 2 pools", paths)
	}

	// CAS delete.
	if err := s.Delete(ctx, path, "stale", mc("delete")); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("expected delete conflict, got %v", err)
	}
	if err := s.Delete(ctx, path, got.VersionID, mc("delete pool")); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, err := s.Get(ctx, path); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected not found, got %v", err)
	}

	audit, err := s.AuditLog(ctx, 0)
	if err != nil {
		t.Fatalf("audit log: %v", err)
	}
	if len(audit) != 4 {
		t.Fatalf("audit records = %d, want 4", len(audit))
	}
	last := audit[len(audit)-1]
	if last.Op != "delete" || last.PrincipalID != "tester" || last.Reason != "delete pool" || last.CorrelationID != "corr-1" {
		t.Fatalf("unexpected audit record: %+v", last)
	}
	if audit[0].Path != "/atlas/v1/pools/aws-eu.yaml" || audit[0].ExpectedVersionID != "" {
		t.Fatalf("unexpected first audit record: %+v", audit[0])
	}
	limited, err := s.AuditLog(ctx, 2)
	if err != nil || len(limited) != 2 {
		t.Fatalf("limited audit = %v, err=%v", limited, err)
	}
}

func TestFSStoreRejectsInvalidPathAndContext(t *testing.T) {
	ctx := context.Background()
	s := NewFS(t.TempDir())
	if _, err := s.Get(ctx, "../../etc/passwd"); !errors.Is(err, ErrInvalidPath) {
		t.Fatalf("expected invalid path, got %v", err)
	}
	if _, err := s.Put(ctx, "freeze.yaml", []byte("x"), "", MutationContext{}); err == nil {
		t.Fatal("expected mutation context validation error")
	}
}

func TestPlanCacheEpochMonotonicity(t *testing.T) {
	cache := NewPlanCache(t.TempDir() + "/last-plan.json")
	if _, err := cache.Load(); !errors.Is(err, ErrNotFound) {
		t.Fatalf("empty cache error = %v", err)
	}
	plan := func(epoch int64) *domain.PlacementPlan {
		now := time.Date(2026, 12, 15, 0, 0, int(epoch), 0, time.UTC)
		return &domain.PlacementPlan{
			Epoch:       epoch,
			WorkloadKey: "t/p/s",
			GeneratedAt: now,
			DwellUntil:  now.Add(15 * time.Minute),
			State:       domain.PlacementStateSteadyLocal,
			Allocations: []domain.PoolAllocation{{Pool: "home", TargetReplicas: 1, TrafficWeight: 10000, State: domain.PoolHealthy}},
			Trace: domain.DecisionTrace{
				Epoch:     epoch,
				Timestamp: now,
				Trigger:   "steady",
				Summary:   "ok",
			},
		}
	}
	if err := cache.Accept(plan(2)); err != nil {
		t.Fatalf("accept epoch 2: %v", err)
	}
	if err := cache.Accept(plan(2)); !errors.Is(err, ErrStaleEpoch) {
		t.Fatalf("equal epoch should be rejected as stale, got %v", err)
	}
	if err := cache.Accept(plan(1)); !errors.Is(err, ErrStaleEpoch) {
		t.Fatalf("lower epoch should be rejected as stale, got %v", err)
	}
	if err := cache.Accept(plan(3)); err != nil {
		t.Fatalf("accept epoch 3: %v", err)
	}
	loaded, err := cache.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if loaded.Epoch != 3 {
		t.Fatalf("loaded epoch = %d, want 3", loaded.Epoch)
	}
	cur, err := cache.CurrentEpoch()
	if err != nil || cur != 3 {
		t.Fatalf("current epoch = %d, err=%v", cur, err)
	}
}

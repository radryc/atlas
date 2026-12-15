package store

import (
	"context"
	"testing"
	"time"
)

func TestLeaseManagerFencingAndExpiry(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	a := NewLeaseManager(NewFS(t.TempDir()), "atlasd-a", "eu-west-1", 15*time.Second)
	a.Now = func() time.Time { return now }
	ok, err := a.AcquireOrRenew(ctx)
	if err != nil || !ok {
		t.Fatalf("initial acquire = %v,%v", ok, err)
	}
	leader, err := a.CurrentLeader(ctx)
	if err != nil || leader.HolderID != "atlasd-a" || leader.Epoch != 1 {
		t.Fatalf("leader = %+v err=%v", leader, err)
	}
	if ok, _ := a.IsLeader(ctx); !ok {
		t.Fatal("a should be leader")
	}
	// Second contender cannot take active lease.
	b := NewLeaseManager(a.Store, "atlasd-b", "us-east-1", 15*time.Second)
	b.Now = func() time.Time { return now }
	if ok, err := b.AcquireOrRenew(ctx); err != nil || ok {
		t.Fatalf("b acquired active lease: ok=%v err=%v", ok, err)
	}
	// Renewal keeps fencing epoch stable.
	now = now.Add(10 * time.Second)
	if ok, err := a.AcquireOrRenew(ctx); err != nil || !ok {
		t.Fatalf("renew = %v,%v", ok, err)
	}
	leader, _ = a.CurrentLeader(ctx)
	if leader.Epoch != 1 || !leader.ExpiresAt.After(now) {
		t.Fatalf("renewed lease = %+v", leader)
	}
	// After expiry b takes over and bumps epoch.
	now = now.Add(20 * time.Second)
	if ok, err := b.AcquireOrRenew(ctx); err != nil || !ok {
		t.Fatalf("b takeover = %v,%v", ok, err)
	}
	leader, _ = b.CurrentLeader(ctx)
	if leader.HolderID != "atlasd-b" || leader.Epoch != 2 || leader.Region != "us-east-1" {
		t.Fatalf("b leader = %+v", leader)
	}
	if ok, _ := a.IsLeader(ctx); ok {
		t.Fatal("a must lose leadership after expiry")
	}
	if err := b.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if ok, err := a.AcquireOrRenew(ctx); err != nil || !ok {
		t.Fatalf("a reacquire after release = %v,%v", ok, err)
	}
}

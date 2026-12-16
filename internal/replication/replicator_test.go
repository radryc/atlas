package replication

import (
	"context"
	"errors"
	"testing"

	"github.com/radryc/atlas/internal/store"
)

type listWithGhost struct {
	store.Store
	ghost string
}

func (l listWithGhost) List(ctx context.Context, prefix string) ([]string, error) {
	paths, err := l.Store.List(ctx, prefix)
	if err != nil {
		return nil, err
	}
	return append(paths, l.ghost), nil
}

func TestReplicatorToleratesSourceDeleteDuringSync(t *testing.T) {
	ctx := context.Background()
	src := listWithGhost{Store: store.NewFS(t.TempDir()), ghost: "keys/default/ghost.yaml"}
	dst := store.NewFS(t.TempDir())
	rep := NewReplicator(src, dst)
	if _, err := rep.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce with vanished source path: %v", err)
	}
}

func TestReplicatorMirrorsObjectsAndDeletes(t *testing.T) {
	ctx := context.Background()
	src := store.NewFS(t.TempDir())
	dst := store.NewFS(t.TempDir())
	mc := store.MutationContext{PrincipalID: "test", Reason: "seed"}
	if _, err := src.Put(ctx, "pools/aws-eu.yaml", []byte("pool-v1"), "", mc); err != nil {
		t.Fatal(err)
	}
	if _, err := src.Put(ctx, "workloads/acme/prod/checkout.yaml", []byte("workload-v1"), "", mc); err != nil {
		t.Fatal(err)
	}
	rep := NewReplicator(src, dst)
	res, err := rep.SyncOnce(ctx)
	if err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	if res.Written != 2 || res.Deleted != 0 {
		t.Fatalf("first sync res = %+v", res)
	}
	obj, err := dst.Get(ctx, "pools/aws-eu.yaml")
	if err != nil || string(obj.Content) != "pool-v1" {
		t.Fatalf("dest object = %+v err=%v", obj, err)
	}
	// Update source object and delete another; second sync converges.
	srcObj, _ := src.Get(ctx, "pools/aws-eu.yaml")
	if _, err := src.Put(ctx, "pools/aws-eu.yaml", []byte("pool-v2"), srcObj.VersionID, mc); err != nil {
		t.Fatal(err)
	}
	w, _ := src.Get(ctx, "workloads/acme/prod/checkout.yaml")
	if err := src.Delete(ctx, "workloads/acme/prod/checkout.yaml", w.VersionID, mc); err != nil {
		t.Fatal(err)
	}
	res, err = rep.SyncOnce(ctx)
	if err != nil {
		t.Fatalf("SyncOnce 2: %v", err)
	}
	if res.Written != 1 || res.Deleted != 1 {
		t.Fatalf("second sync res = %+v", res)
	}
	obj, _ = dst.Get(ctx, "pools/aws-eu.yaml")
	if string(obj.Content) != "pool-v2" {
		t.Fatalf("dest content = %q", obj.Content)
	}
	if _, err := dst.Get(ctx, "workloads/acme/prod/checkout.yaml"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("deleted object still in dest: %v", err)
	}
	// Idempotent sync writes nothing.
	res, err = rep.SyncOnce(ctx)
	if err != nil || res.Written != 0 || res.Deleted != 0 {
		t.Fatalf("idempotent sync = %+v err=%v", res, err)
	}
}

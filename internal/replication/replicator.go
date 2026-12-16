// Package replication implements the Phase 4 /atlas/v1 state mirror used
// across MonoFS regions.
package replication

import (
	"context"
	"errors"
	"fmt"

	"github.com/radryc/atlas/internal/store"
)

type Replicator struct {
	Source store.Store
	Dest   store.Store
	// SkipLease excludes the active leader lease so a standby region can keep
	// its own lease ownership semantics.
	SkipLease bool
}

func NewReplicator(source, dest store.Store) *Replicator {
	return &Replicator{Source: source, Dest: dest, SkipLease: true}
}

type Result struct {
	Written int
	Deleted int
}

// SyncOnce mirrors every /atlas/v1 object from Source into Dest using CAS
// writes and removes objects deleted from the source.
func (r *Replicator) SyncOnce(ctx context.Context) (Result, error) {
	if r.Source == nil || r.Dest == nil {
		return Result{}, fmt.Errorf("replication: source and dest are required")
	}
	srcPaths, err := r.Source.List(ctx, "")
	if err != nil {
		return Result{}, err
	}
	dstPaths, err := r.Dest.List(ctx, "")
	if err != nil {
		return Result{}, err
	}
	srcSet := map[string]bool{}
	var res Result
	mc := store.MutationContext{PrincipalID: "system:atlas-replicator", Reason: "monofs /atlas/v1 region replication"}
	for _, p := range srcPaths {
		if r.SkipLease && p == store.LeaderLeasePath {
			continue
		}
		srcSet[p] = true
		obj, err := r.Source.Get(ctx, p)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				// The source deleted the object between List and Get.
				delete(srcSet, p)
				continue
			}
			return res, err
		}
		expected := ""
		if existing, err := r.Dest.Get(ctx, p); err == nil {
			if string(existing.Content) == string(obj.Content) {
				continue
			}
			expected = existing.VersionID
		} else if !errors.Is(err, store.ErrNotFound) {
			return res, err
		}
		if _, err := r.Dest.Put(ctx, p, obj.Content, expected, mc); err != nil {
			return res, err
		}
		res.Written++
	}
	for _, p := range dstPaths {
		if srcSet[p] || (r.SkipLease && p == store.LeaderLeasePath) {
			continue
		}
		existing, err := r.Dest.Get(ctx, p)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				continue
			}
			return res, err
		}
		if err := r.Dest.Delete(ctx, p, existing.VersionID, mc); err != nil && !errors.Is(err, store.ErrNotFound) {
			return res, err
		}
		res.Deleted++
	}
	return res, nil
}

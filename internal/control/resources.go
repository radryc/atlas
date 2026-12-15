package control

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/radryc/atlas/internal/domain"
	"github.com/radryc/atlas/internal/store"
)

type resourceBundle struct {
	workloads   []domain.WorkloadCapacity
	poolsets    map[string]domain.CapacityPoolSet
	pools       map[string]domain.CapacityPool
	rates       map[string]domain.PoolRate
	commitments map[string][]domain.Commitment
}

func (b *resourceBundle) poolsFor(set domain.CapacityPoolSet) []domain.CapacityPool {
	if len(set.Spec.Pools) > 0 {
		out := make([]domain.CapacityPool, 0, len(set.Spec.Pools))
		for _, name := range set.Spec.Pools {
			if p, ok := b.pools[name]; ok {
				out = append(out, p)
			}
		}
		return out
	}
	names := make([]string, 0, len(b.pools))
	for name := range b.pools {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]domain.CapacityPool, 0, len(names))
	for _, name := range names {
		out = append(out, b.pools[name])
	}
	return out
}

func (c *Controller) loadResources(ctx context.Context) (*resourceBundle, error) {
	b := &resourceBundle{
		poolsets:    map[string]domain.CapacityPoolSet{},
		pools:       map[string]domain.CapacityPool{},
		rates:       map[string]domain.PoolRate{},
		commitments: map[string][]domain.Commitment{},
	}
	load := func(prefix string, fn func(obj store.VersionedObject) error) error {
		paths, err := c.store.List(ctx, prefix)
		if err != nil {
			return err
		}
		for _, p := range paths {
			obj, err := c.store.Get(ctx, p)
			if err != nil {
				if errors.Is(err, store.ErrNotFound) {
					continue
				}
				return err
			}
			if err := fn(obj); err != nil {
				return fmt.Errorf("%s: %w", p, err)
			}
		}
		return nil
	}
	if err := load("poolsets/", func(obj store.VersionedObject) error {
		var v domain.CapacityPoolSet
		if err := domain.DecodeYAML(obj.Content, &v); err != nil {
			return err
		}
		if err := v.Validate(); err != nil {
			return err
		}
		b.poolsets[v.Metadata.Name] = v
		return nil
	}); err != nil {
		return nil, err
	}
	if err := load("pools/", func(obj store.VersionedObject) error {
		var v domain.CapacityPool
		if err := domain.DecodeYAML(obj.Content, &v); err != nil {
			return err
		}
		if err := v.Validate(); err != nil {
			return err
		}
		b.pools[v.Metadata.Name] = v
		return nil
	}); err != nil {
		return nil, err
	}
	if err := load("rates/", func(obj store.VersionedObject) error {
		var v domain.PoolRate
		if err := domain.DecodeYAML(obj.Content, &v); err != nil {
			return err
		}
		if err := v.Validate(); err != nil {
			return err
		}
		b.rates[v.Spec.Pool] = v
		return nil
	}); err != nil {
		return nil, err
	}
	if err := load("commitments/", func(obj store.VersionedObject) error {
		var v domain.Commitment
		if err := domain.DecodeYAML(obj.Content, &v); err != nil {
			return err
		}
		if err := v.Validate(); err != nil {
			return err
		}
		b.commitments[v.Spec.Pool] = append(b.commitments[v.Spec.Pool], v)
		return nil
	}); err != nil {
		return nil, err
	}
	if err := load("workloads/", func(obj store.VersionedObject) error {
		var v domain.WorkloadCapacity
		if err := domain.DecodeYAML(obj.Content, &v); err != nil {
			return err
		}
		if err := v.Validate(); err != nil {
			return err
		}
		b.workloads = append(b.workloads, v)
		return nil
	}); err != nil {
		return nil, err
	}
	sort.Slice(b.workloads, func(i, j int) bool {
		return workloadKey(b.workloads[i]) < workloadKey(b.workloads[j])
	})
	return b, nil
}

package envoy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

var ErrStaleRouteEpoch = errors.New("envoy: stale tier-1 route epoch")

type ApplyClient interface {
	Apply(ctx context.Context, objects []map[string]any) error
}

type CachedRoute struct {
	Epoch     int64            `json:"epoch"`
	Spec      RouteSpec        `json:"spec"`
	Objects   []map[string]any `json:"objects"`
	UpdatedAt time.Time        `json:"updatedAt"`
}

// Reconciler applies Tier-1 objects and persists a local fail-static cache.
// If the API apply fails, the previously applied routes remain in Envoy and
// the cache is not advanced.
type Reconciler struct {
	Client    ApplyClient
	CachePath string
	Now       func() time.Time

	mu        sync.Mutex
	lastEpoch map[string]int64
}

func NewReconciler(client ApplyClient, cachePath string) *Reconciler {
	return &Reconciler{Client: client, CachePath: cachePath, Now: time.Now, lastEpoch: map[string]int64{}}
}

func (r *Reconciler) Reconcile(ctx context.Context, spec RouteSpec) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if spec.Epoch <= 0 {
		return fmt.Errorf("envoy: epoch must be positive")
	}
	key := spec.WorkloadKey
	if key == "" {
		key = spec.Namespace + "/" + spec.Service
	}
	r.mu.Lock()
	if last := r.lastEpoch[key]; spec.Epoch < last {
		r.mu.Unlock()
		return fmt.Errorf("%w: got %d, last %d", ErrStaleRouteEpoch, spec.Epoch, last)
	}
	// If the cache has an epoch, never go backwards after restart.
	if len(r.lastEpoch) == 0 && r.CachePath != "" {
		if cached, err := r.LoadCache(); err == nil && cached.Spec.WorkloadKey == spec.WorkloadKey && spec.Epoch < cached.Epoch {
			r.mu.Unlock()
			return fmt.Errorf("%w: got %d, cached %d", ErrStaleRouteEpoch, spec.Epoch, cached.Epoch)
		}
	}
	r.mu.Unlock()

	objects, err := BuildTier1Objects(spec)
	if err != nil {
		return err
	}
	if r.Client != nil {
		if err := r.Client.Apply(ctx, objects); err != nil {
			return err
		}
	}
	now := time.Now
	if r.Now != nil {
		now = r.Now
	}
	cache := CachedRoute{Epoch: spec.Epoch, Spec: spec, Objects: objects, UpdatedAt: now().UTC()}
	if r.CachePath != "" {
		if err := writeCache(r.CachePath, &cache); err != nil {
			return err
		}
	}
	r.mu.Lock()
	r.lastEpoch[key] = spec.Epoch
	r.mu.Unlock()
	return nil
}

func (r *Reconciler) LoadCache() (*CachedRoute, error) {
	if r.CachePath == "" {
		return nil, os.ErrNotExist
	}
	data, err := os.ReadFile(r.CachePath)
	if err != nil {
		return nil, err
	}
	var cached CachedRoute
	if err := json.Unmarshal(data, &cached); err != nil {
		return nil, fmt.Errorf("envoy: decode route cache: %w", err)
	}
	if cached.Epoch <= 0 {
		return nil, fmt.Errorf("envoy: invalid cached route epoch %d", cached.Epoch)
	}
	return &cached, nil
}

func writeCache(path string, cache *CachedRoute) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(cache, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".route-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(append(data, '\n')); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return os.Rename(tmpName, path)
}

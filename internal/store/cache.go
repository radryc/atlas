package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/radryc/atlas/internal/domain"
)

const DefaultPlanCachePath = "/var/lib/atlas/last-plan.json"

// PlanCache is the fail-static local plan cache used by atlas-agent and
// atlas-gateway. It rejects stale/equal epoch plans to prevent split-brain or
// out-of-order replay after reconnecting.
type PlanCache struct {
	Path string

	mu  sync.Mutex
	now func() time.Time
}

func NewPlanCache(p string) *PlanCache {
	if p == "" {
		p = DefaultPlanCachePath
	}
	return &PlanCache{Path: filepath.Clean(p), now: time.Now}
}

func (c *PlanCache) Load() (*domain.PlacementPlan, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.loadLocked()
}

func (c *PlanCache) loadLocked() (*domain.PlacementPlan, error) {
	data, err := os.ReadFile(c.Path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: plan cache %s", ErrNotFound, c.Path)
		}
		return nil, err
	}
	var plan domain.PlacementPlan
	if err := json.Unmarshal(data, &plan); err != nil {
		return nil, fmt.Errorf("decode plan cache %s: %w", c.Path, err)
	}
	if err := plan.Validate(); err != nil {
		return nil, fmt.Errorf("invalid cached plan %s: %w", c.Path, err)
	}
	return &plan, nil
}

func (c *PlanCache) Save(plan *domain.PlacementPlan) error {
	if plan == nil {
		return errors.New("plan is nil")
	}
	if err := plan.Validate(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.saveLocked(plan)
}

func (c *PlanCache) saveLocked(plan *domain.PlacementPlan) error {
	data, err := json.MarshalIndent(plan, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return writeFileAtomic(c.Path, data, 0o644)
}

// Accept persists plan only if its epoch is strictly greater than the cached
// epoch. The first accepted plan establishes the baseline epoch.
func (c *PlanCache) Accept(plan *domain.PlacementPlan) error {
	if plan == nil {
		return errors.New("plan is nil")
	}
	if err := plan.Validate(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	existing, err := c.loadLocked()
	if err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	if existing != nil && plan.Epoch <= existing.Epoch {
		return fmt.Errorf("%w: received epoch %d, cached epoch %d", ErrStaleEpoch, plan.Epoch, existing.Epoch)
	}
	return c.saveLocked(plan)
}

func (c *PlanCache) CurrentEpoch() (int64, error) {
	plan, err := c.Load()
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return 0, nil
		}
		return 0, err
	}
	return plan.Epoch, nil
}

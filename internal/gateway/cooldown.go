package gateway

import (
	"sync"
	"time"
)

// Cooldowns tracks per-pool failover cooldown windows in the gateway's cached
// routing table (mirrored to atlasd through ReportGatewayUsage).
type Cooldowns struct {
	mu    sync.RWMutex
	until map[string]time.Time
}

func NewCooldowns() *Cooldowns { return &Cooldowns{until: map[string]time.Time{}} }

func (c *Cooldowns) Mark(pool string, now time.Time, d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.until[pool] = now.Add(d)
}

func (c *Cooldowns) Active(pool string, now time.Time) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	until, ok := c.until[pool]
	return ok && now.Before(until)
}

func (c *Cooldowns) Clear(pool string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.until, pool)
}

func (c *Cooldowns) ActivePools(now time.Time) []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var out []string
	for pool, until := range c.until {
		if now.Before(until) {
			out = append(out, pool)
		}
	}
	return out
}

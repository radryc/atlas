package control

import (
	"context"
	"sort"
	"time"
)

// RecordGatewayUsage appends usage samples and records per-pool cooldowns for
// upstream 429/502/503 responses. Phase 2 wires the gateway proxy to this.
func (c *Controller) RecordGatewayUsage(ctx context.Context, events []GatewayUsageEvent) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	now := c.nowUTC()
	c.gatewayMu.Lock()
	defer c.gatewayMu.Unlock()
	for _, ev := range events {
		if ev.Timestamp.IsZero() {
			ev.Timestamp = now
		}
		c.usage = append(c.usage, ev)
		if len(c.usage) > 10000 {
			c.usage = c.usage[len(c.usage)-10000:]
		}
		if ev.Pool != "" {
			switch ev.StatusCode {
			case 429:
				c.cooldowns[ev.Pool] = now.Add(30 * time.Second)
			case 502, 503, 504:
				c.cooldowns[ev.Pool] = now.Add(60 * time.Second)
			}
		}
	}
	return nil
}

func (c *Controller) ActiveCooldowns() []string {
	now := c.nowUTC()
	c.gatewayMu.RLock()
	defer c.gatewayMu.RUnlock()
	var out []string
	for pool, until := range c.cooldowns {
		if until.After(now) {
			out = append(out, pool)
		}
	}
	sort.Strings(out)
	return out
}

func (c *Controller) GatewayUsage() []GatewayUsageEvent {
	c.gatewayMu.RLock()
	defer c.gatewayMu.RUnlock()
	out := make([]GatewayUsageEvent, len(c.usage))
	copy(out, c.usage)
	return out
}

func (c *Controller) CurrentPlans() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	keys := make([]string, 0, len(c.plans))
	for k := range c.plans {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

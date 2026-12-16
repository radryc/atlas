package supply

import (
	"math/rand"
	"strings"
	"sync"
	"time"

	"github.com/radryc/atlas/internal/domain"
)

var CooldownSteps = []time.Duration{2 * time.Minute, 5 * time.Minute, 15 * time.Minute}

type cooldownEntry struct {
	level int
	until time.Time
	last  time.Time
}

// CooldownTracker implements exponential stockout cooldown: 2m -> 5m -> 15m
// with +/-20% jitter per step.
type CooldownTracker struct {
	mu      sync.Mutex
	now     func() time.Time
	jitter  func(time.Duration) time.Duration
	entries map[string]*cooldownEntry
}

func NewCooldownTracker() *CooldownTracker {
	r := rand.New(rand.NewSource(time.Now().UnixNano()))
	return &CooldownTracker{
		now:     time.Now,
		entries: map[string]*cooldownEntry{},
		jitter: func(d time.Duration) time.Duration {
			factor := 0.8 + r.Float64()*0.4
			return time.Duration(float64(d) * factor)
		},
	}
}

func (t *CooldownTracker) SetClock(now func() time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if now != nil {
		t.now = now
	}
}

func (t *CooldownTracker) SetJitter(fn func(time.Duration) time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if fn != nil {
		t.jitter = fn
	}
}

func (t *CooldownTracker) current() time.Time {
	if t.now == nil {
		return time.Now()
	}
	return t.now()
}

func (t *CooldownTracker) Trigger(pool string) time.Duration {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.current()
	entry := t.entries[pool]
	if entry == nil {
		entry = &cooldownEntry{}
		t.entries[pool] = entry
	}
	if !entry.until.IsZero() && !now.Before(entry.until) {
		// Previous cooldown expired -> start a fresh escalation cycle.
		entry.level = 0
	}
	level := entry.level
	if level >= len(CooldownSteps) {
		level = len(CooldownSteps) - 1
	}
	base := CooldownSteps[level]
	duration := base
	if t.jitter != nil {
		duration = t.jitter(base)
		if duration <= 0 {
			duration = base
		}
	}
	entry.level = level + 1
	entry.until = now.Add(duration)
	entry.last = now
	return duration
}

func (t *CooldownTracker) Active(pool string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	entry := t.entries[pool]
	if entry == nil || entry.until.IsZero() {
		return false
	}
	return t.current().Before(entry.until)
}

func (t *CooldownTracker) Remaining(pool string) time.Duration {
	t.mu.Lock()
	defer t.mu.Unlock()
	entry := t.entries[pool]
	if entry == nil || entry.until.IsZero() {
		return 0
	}
	now := t.current()
	if !now.Before(entry.until) {
		return 0
	}
	return entry.until.Sub(now)
}

func (t *CooldownTracker) Level(pool string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	if entry := t.entries[pool]; entry != nil {
		return entry.level
	}
	return 0
}

func (t *CooldownTracker) Reset(pool string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.entries, pool)
}

type CapacityEvent struct {
	Pool    string
	Kind    string
	Reason  string
	Message string
	At      time.Time
	Node    string
}

func ClassifyEvent(ev CapacityEvent) (stockout bool, preemption bool) {
	reason := strings.ToLower(strings.TrimSpace(ev.Reason))
	kind := strings.ToLower(strings.TrimSpace(ev.Kind))
	message := strings.ToLower(strings.TrimSpace(ev.Message))
	text := strings.Join([]string{kind, reason, message}, " ")
	if strings.Contains(text, "insufficientinstancecapacity") ||
		strings.Contains(text, "insufficientcapacity") ||
		strings.Contains(text, "insufficient capacity") ||
		strings.Contains(text, "no instance type") ||
		(strings.Contains(text, "nodeclaim") && strings.Contains(text, "insufficient")) ||
		(strings.Contains(text, "failedscheduling") && strings.Contains(text, "insufficient")) {
		stockout = true
	}
	// Scheduler FailedScheduling messages routinely include
	// "preemption: 0/1 nodes are available... Preemption is not helpful";
	// that is not a spot preemption signal. Match event reasons or explicit
	// preemption/termination statements instead of the bare word "preempt".
	preemptionReason := reason == "preempted" || reason == "preempting" ||
		reason == "spotinterruption" || reason == "nodeclaimtermination" ||
		reason == "terminationnotice" || reason == "tobedeleted" ||
		reason == "terminating"
	preemption = preemptionReason ||
		strings.Contains(reason, "spotinterruption") ||
		strings.Contains(reason, "termination") ||
		strings.Contains(message, "spot interruption") ||
		strings.Contains(message, "spotinterruption") ||
		strings.Contains(message, "tobedeleted") ||
		strings.Contains(message, "terminationnotice") ||
		strings.Contains(message, "nodeclaimtermination") ||
		strings.Contains(message, "will be terminated") ||
		strings.Contains(message, "preempted")
	return stockout, preemption
}

type SupplyEventState struct {
	Pool       string                 `json:"pool"`
	State      domain.PoolHealthState `json:"state"`
	Signal     string                 `json:"signal"`
	Until      time.Time              `json:"until,omitempty"`
	Preemption bool                   `json:"preemption,omitempty"`
}

// StockoutWatcher converts Kubernetes/cloud capacity events into Atlas pool
// state signals and cooldown windows.
type StockoutWatcher struct {
	Cooldowns *CooldownTracker
}

func NewStockoutWatcher() *StockoutWatcher {
	return &StockoutWatcher{Cooldowns: NewCooldownTracker()}
}

func (w *StockoutWatcher) Observe(events []CapacityEvent) []SupplyEventState {
	if w.Cooldowns == nil {
		w.Cooldowns = NewCooldownTracker()
	}
	var out []SupplyEventState
	for _, ev := range events {
		if strings.TrimSpace(ev.Pool) == "" {
			continue
		}
		stockout, preemption := ClassifyEvent(ev)
		if stockout {
			dur := w.Cooldowns.Trigger(ev.Pool)
			out = append(out, SupplyEventState{
				Pool:   ev.Pool,
				State:  domain.PoolStockoutCooldown,
				Signal: firstNonEmpty(ev.Reason, ev.Message, "stockout"),
				Until:  w.Cooldowns.current().Add(dur),
			})
		}
		if preemption {
			out = append(out, SupplyEventState{
				Pool:       ev.Pool,
				State:      domain.PoolPreempting,
				Signal:     firstNonEmpty(ev.Reason, ev.Message, "spot-preemption"),
				Preemption: true,
			})
		}
	}
	return out
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

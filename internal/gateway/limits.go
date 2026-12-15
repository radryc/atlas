package gateway

import (
	"sync"
	"time"
)

// Limiters enforces per-key sliding-window RPM/TPM, concurrency, and USD
// daily/monthly budgets.
type Limiters struct {
	mu         sync.Mutex
	requests   map[string][]time.Time
	tokens     map[string][]tokenSample
	concurrent map[string]int
	spend      map[string][]spendSample
}

type tokenSample struct {
	At     time.Time
	Tokens int64
}

type spendSample struct {
	At   time.Time
	Cost float64
}

func NewLimiters() *Limiters {
	return &Limiters{
		requests:   map[string][]time.Time{},
		tokens:     map[string][]tokenSample{},
		concurrent: map[string]int{},
		spend:      map[string][]spendSample{},
	}
}

func pruneTimes(in []time.Time, now time.Time) []time.Time {
	cutoff := now.Add(-time.Minute)
	idx := 0
	for idx < len(in) && !in[idx].After(cutoff) {
		idx++
	}
	if idx == 0 {
		return in
	}
	return append([]time.Time(nil), in[idx:]...)
}

func pruneTokens(in []tokenSample, now time.Time) []tokenSample {
	cutoff := now.Add(-time.Minute)
	idx := 0
	for idx < len(in) && !in[idx].At.After(cutoff) {
		idx++
	}
	if idx == 0 {
		return in
	}
	return append([]tokenSample(nil), in[idx:]...)
}

func pruneSpend(in []spendSample, now time.Time, window time.Duration) []spendSample {
	cutoff := now.Add(-window)
	idx := 0
	for idx < len(in) && !in[idx].At.After(cutoff) {
		idx++
	}
	if idx == 0 {
		return in
	}
	return append([]spendSample(nil), in[idx:]...)
}

// AllowRequest enforces requests-per-minute for one key. A zero limit means
// unlimited.
func (l *Limiters) AllowRequest(keyID string, rpmLimit int64, now time.Time) bool {
	if rpmLimit <= 0 {
		return true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	times := pruneTimes(l.requests[keyID], now)
	if int64(len(times)) >= rpmLimit {
		l.requests[keyID] = times
		return false
	}
	times = append(times, now)
	l.requests[keyID] = times
	return true
}

// AllowTokens enforces tokens-per-minute for one key.
func (l *Limiters) AllowTokens(keyID string, add, tpmLimit int64, now time.Time) bool {
	if tpmLimit <= 0 {
		return true
	}
	if add < 0 {
		add = 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	samples := pruneTokens(l.tokens[keyID], now)
	var total int64
	for _, s := range samples {
		total += s.Tokens
	}
	if total+add > tpmLimit {
		l.tokens[keyID] = samples
		return false
	}
	samples = append(samples, tokenSample{At: now, Tokens: add})
	l.tokens[keyID] = samples
	return true
}

// AcquireConcurrency reserves a concurrency slot. A zero limit is unlimited.
func (l *Limiters) AcquireConcurrency(keyID string, max int, now time.Time) (func(), bool) {
	_ = now
	if max <= 0 {
		return func() {}, true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.concurrent[keyID] >= max {
		return nil, false
	}
	l.concurrent[keyID]++
	released := false
	return func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		if released {
			return
		}
		released = true
		if l.concurrent[keyID] > 0 {
			l.concurrent[keyID]--
		}
	}, true
}

func (l *Limiters) Spend(keyID string, now time.Time, window time.Duration) float64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	samples := pruneSpend(l.spend[keyID], now, window)
	l.spend[keyID] = samples
	var total float64
	for _, s := range samples {
		total += s.Cost
	}
	return total
}

// CheckBudget verifies that existing spend plus projected cost stays inside
// daily/monthly limits. Zero limits disable the corresponding check.
func (l *Limiters) CheckBudget(keyID string, dailyLimit, monthlyLimit, projected float64, now time.Time) bool {
	if dailyLimit > 0 && l.Spend(keyID, now, 24*time.Hour)+projected > dailyLimit {
		return false
	}
	if monthlyLimit > 0 && l.Spend(keyID, now, 30*24*time.Hour)+projected > monthlyLimit {
		return false
	}
	return true
}

func (l *Limiters) RecordSpend(keyID string, cost float64, now time.Time) {
	if cost <= 0 {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.spend[keyID] = append(l.spend[keyID], spendSample{At: now, Cost: cost})
}

func (l *Limiters) ResetKey(keyID string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.requests, keyID)
	delete(l.tokens, keyID)
	delete(l.spend, keyID)
	l.concurrent[keyID] = 0
}

package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"
)

const LeaderLeasePath = ".lease/atlasd-leader.json"

type LeaderLease struct {
	HolderID  string    `json:"holderId"`
	Region    string    `json:"region,omitempty"`
	Epoch     int64     `json:"epoch"`
	Acquired  time.Time `json:"acquiredAt"`
	RenewedAt time.Time `json:"renewedAt"`
	ExpiresAt time.Time `json:"expiresAt"`
}

func (l LeaderLease) ValidAt(now time.Time) bool {
	return !l.ExpiresAt.IsZero() && now.Before(l.ExpiresAt)
}

// LeaseManager coordinates single-writer regional atlasd ownership through a
// CAS lease object in /atlas/v1/.lease/atlasd-leader.json. Taking over an
// expired/foreign lease increments the monotonic fencing Epoch.
type LeaseManager struct {
	Store    Store
	HolderID string
	Region   string
	TTL      time.Duration
	Now      func() time.Time

	mu sync.Mutex
}

func NewLeaseManager(st Store, holderID, region string, ttl time.Duration) *LeaseManager {
	if ttl <= 0 {
		ttl = 15 * time.Second
	}
	return &LeaseManager{Store: st, HolderID: holderID, Region: region, TTL: ttl, Now: time.Now}
}

func (m *LeaseManager) current(ctx context.Context) (*LeaderLease, string, error) {
	obj, err := m.Store.Get(ctx, LeaderLeasePath)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, "", nil
		}
		return nil, "", err
	}
	var lease LeaderLease
	if err := json.Unmarshal(obj.Content, &lease); err != nil {
		return nil, "", fmt.Errorf("store: decode leader lease: %w", err)
	}
	return &lease, obj.VersionID, nil
}

func (m *LeaseManager) now() time.Time {
	if m.Now != nil {
		return m.Now().UTC()
	}
	return time.Now().UTC()
}

// AcquireOrRenew returns true if this manager holds the active lease after the
// call. On CAS contention it returns false,nil so callers retry next tick.
func (m *LeaseManager) AcquireOrRenew(ctx context.Context) (bool, error) {
	if m == nil || m.Store == nil {
		return true, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	lease, version, err := m.current(ctx)
	if err != nil {
		return false, err
	}
	mc := MutationContext{PrincipalID: "system:atlasd-lease", Reason: "leader lease", CorrelationID: m.HolderID}
	if lease == nil {
		newLease := LeaderLease{HolderID: m.HolderID, Region: m.Region, Epoch: 1, Acquired: now, RenewedAt: now, ExpiresAt: now.Add(m.TTL)}
		data, _ := json.Marshal(newLease)
		if _, err := m.Store.Put(ctx, LeaderLeasePath, data, "", mc); err != nil {
			if errors.Is(err, ErrVersionConflict) {
				return false, nil
			}
			return false, err
		}
		return true, nil
	}
	if lease.HolderID == m.HolderID {
		lease.RenewedAt = now
		lease.ExpiresAt = now.Add(m.TTL)
		if m.Region != "" {
			lease.Region = m.Region
		}
	} else if lease.ValidAt(now) {
		return false, nil
	} else {
		lease.HolderID = m.HolderID
		lease.Region = m.Region
		lease.Epoch++
		lease.Acquired = now
		lease.RenewedAt = now
		lease.ExpiresAt = now.Add(m.TTL)
	}
	data, err := json.Marshal(lease)
	if err != nil {
		return false, err
	}
	if _, err := m.Store.Put(ctx, LeaderLeasePath, data, version, mc); err != nil {
		if errors.Is(err, ErrVersionConflict) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (m *LeaseManager) Release(ctx context.Context) error {
	if m == nil || m.Store == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	lease, version, err := m.current(ctx)
	if err != nil || lease == nil || lease.HolderID != m.HolderID {
		return err
	}
	mc := MutationContext{PrincipalID: "system:atlasd-lease", Reason: "release leader lease", CorrelationID: m.HolderID}
	if err := m.Store.Delete(ctx, LeaderLeasePath, version, mc); err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	return nil
}

func (m *LeaseManager) IsLeader(ctx context.Context) (bool, error) {
	if m == nil || m.Store == nil {
		return true, nil
	}
	lease, _, err := m.current(ctx)
	if err != nil {
		return false, err
	}
	if lease == nil {
		return false, nil
	}
	return lease.HolderID == m.HolderID && lease.ValidAt(m.now()), nil
}

func (m *LeaseManager) CurrentLeader(ctx context.Context) (*LeaderLease, error) {
	lease, _, err := m.current(ctx)
	return lease, err
}

var _ = os.ErrNotExist

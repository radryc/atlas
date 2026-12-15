package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/radryc/atlas/internal/domain"
)

// GossipNode exchanges supply snapshots directly between atlas-agent peers so
// surviving clusters can continue spillover decisions while atlasd is
// unreachable (Phase 4 v2 fallback).
type GossipNode struct {
	NodeID string
	Peers  []string
	Token  string
	Client *http.Client
	Now    func() time.Time

	mu         sync.RWMutex
	local      *domain.SupplySnapshot
	peerSupply map[string]domain.SupplySnapshot
}

func NewGossipNode(nodeID string, peers []string) *GossipNode {
	return &GossipNode{
		NodeID:     nodeID,
		Peers:      append([]string(nil), peers...),
		peerSupply: map[string]domain.SupplySnapshot{},
	}
}

func (g *GossipNode) now() time.Time {
	if g.Now != nil {
		return g.Now().UTC()
	}
	return time.Now().UTC()
}

func (g *GossipNode) UpdateLocal(snap domain.SupplySnapshot) {
	g.mu.Lock()
	defer g.mu.Unlock()
	cp := snap
	if cp.ObservedAt.IsZero() {
		cp.ObservedAt = g.now()
	}
	g.local = &cp
}

func (g *GossipNode) Local() (domain.SupplySnapshot, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.local == nil {
		return domain.SupplySnapshot{}, false
	}
	return *g.local, true
}

type gossipEnvelope struct {
	NodeID   string                  `json:"nodeId"`
	Supply   *domain.SupplySnapshot  `json:"supply,omitempty"`
	Snapshot []domain.SupplySnapshot `json:"snapshots,omitempty"`
}

func (g *GossipNode) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/gossip/supply", func(w http.ResponseWriter, r *http.Request) {
		if g.Token != "" && r.Header.Get("Authorization") != "Bearer "+g.Token {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		switch r.Method {
		case http.MethodGet:
			env := gossipEnvelope{NodeID: g.NodeID}
			if snap, ok := g.Local(); ok {
				env.Supply = &snap
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(env)
		case http.MethodPost:
			var env gossipEnvelope
			if err := json.NewDecoder(io.LimitReader(r.Body, 4<<20)).Decode(&env); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if env.NodeID == "" {
				http.Error(w, "nodeId is required", http.StatusBadRequest)
				return
			}
			g.mu.Lock()
			if env.Supply != nil {
				g.peerSupply[env.NodeID] = *env.Supply
			}
			for _, snap := range env.Snapshot {
				g.peerSupply[env.NodeID] = snap
			}
			g.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"ok":true}`))
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok","service":"atlas-agent-gossip"}`))
	})
	return mux
}

// FetchPeers pulls the latest snapshot from every configured peer. Partial
// failures are tolerated as long as at least one peer answers; the error
// reports failure details when none succeed.
func (g *GossipNode) FetchPeers(ctx context.Context) ([]domain.SupplySnapshot, error) {
	if len(g.Peers) == 0 {
		return nil, nil
	}
	client := g.Client
	if client == nil {
		client = &http.Client{Timeout: 2 * time.Second}
	}
	var out []domain.SupplySnapshot
	var errs []string
	for _, peer := range g.Peers {
		peer = strings.TrimRight(strings.TrimSpace(peer), "/")
		if peer == "" {
			continue
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, peer+"/gossip/supply", nil)
		if err != nil {
			errs = append(errs, err.Error())
			continue
		}
		if g.Token != "" {
			req.Header.Set("Authorization", "Bearer "+g.Token)
		}
		resp, err := client.Do(req)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", peer, err))
			continue
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		resp.Body.Close()
		if readErr != nil || resp.StatusCode != http.StatusOK {
			errs = append(errs, fmt.Sprintf("%s: HTTP %d", peer, resp.StatusCode))
			continue
		}
		var env gossipEnvelope
		if err := json.Unmarshal(body, &env); err != nil {
			errs = append(errs, fmt.Sprintf("%s: decode: %v", peer, err))
			continue
		}
		if env.Supply != nil && env.Supply.Pool != "" {
			out = append(out, *env.Supply)
			g.mu.Lock()
			g.peerSupply[env.NodeID] = *env.Supply
			g.mu.Unlock()
		}
		for _, snap := range env.Snapshot {
			if snap.Pool != "" {
				out = append(out, snap)
				g.mu.Lock()
				g.peerSupply[env.NodeID] = snap
				g.mu.Unlock()
			}
		}
	}
	if len(out) == 0 && len(errs) > 0 {
		return nil, errors.New("agent gossip: all peers failed: " + strings.Join(errs, "; "))
	}
	return out, nil
}

// BroadcastLocal POSTs this node's local snapshot to all peers.
func (g *GossipNode) BroadcastLocal(ctx context.Context) error {
	snap, ok := g.Local()
	if !ok || len(g.Peers) == 0 {
		return nil
	}
	client := g.Client
	if client == nil {
		client = &http.Client{Timeout: 2 * time.Second}
	}
	payload, _ := json.Marshal(gossipEnvelope{NodeID: g.NodeID, Supply: &snap})
	var errs []string
	sent := 0
	for _, peer := range g.Peers {
		peer = strings.TrimRight(strings.TrimSpace(peer), "/")
		if peer == "" {
			continue
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, peer+"/gossip/supply", strings.NewReader(string(payload)))
		if err != nil {
			errs = append(errs, err.Error())
			continue
		}
		req.Header.Set("Content-Type", "application/json")
		if g.Token != "" {
			req.Header.Set("Authorization", "Bearer "+g.Token)
		}
		resp, err := client.Do(req)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", peer, err))
			continue
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode/100 != 2 {
			errs = append(errs, fmt.Sprintf("%s: HTTP %d", peer, resp.StatusCode))
			continue
		}
		sent++
	}
	if sent == 0 && len(errs) > 0 {
		return errors.New("agent gossip: broadcast failed: " + strings.Join(errs, "; "))
	}
	return nil
}

// CollectSupply merges the local snapshot with best-effort peer snapshots.
func (g *GossipNode) CollectSupply(ctx context.Context) map[string]domain.SupplySnapshot {
	out := map[string]domain.SupplySnapshot{}
	if snap, ok := g.Local(); ok {
		out[snap.Pool] = snap
	}
	_, _ = g.FetchPeers(ctx)
	g.mu.RLock()
	for pool, snap := range g.peerSupply {
		_ = pool
		if snap.Pool != "" {
			out[snap.Pool] = snap
		}
	}
	g.mu.RUnlock()
	return out
}

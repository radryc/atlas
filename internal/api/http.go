package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/radryc/atlas/internal/control"
	"github.com/radryc/atlas/internal/domain"
	"github.com/radryc/atlas/internal/store"
)

type Server struct {
	Controller *control.Controller
	Store      store.Store
	Auth       Authenticator
	Version    string
	Now        func() time.Time
}

func NewServer(ctrl *control.Controller, auth Authenticator) *Server {
	if auth == nil {
		auth = StaticAuthenticator{Tokens: map[string]Principal{}}
	}
	return &Server{Controller: ctrl, Store: ctrl.Store(), Auth: auth, Now: time.Now, Version: "dev"}
}

func (s *Server) Handler() http.Handler {
	return http.HandlerFunc(s.serveHTTP)
}

func (s *Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/healthz" {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "service": "atlasd", "version": s.Version})
		return
	}
	if r.URL.Path == "/readyz" {
		if s.Store == nil {
			writeError(w, http.StatusServiceUnavailable, "not ready")
			return
		}
		if _, err := s.Store.List(r.Context(), "pools/"); err != nil {
			writeError(w, http.StatusServiceUnavailable, "store unavailable: "+err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "ready"})
		return
	}
	if !strings.HasPrefix(r.URL.Path, "/v1/") {
		writeError(w, http.StatusNotFound, "not found")
		return
	}
	principal, err := s.Auth.Authenticate(r.Context(), r)
	if err != nil {
		writeError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if err := s.dispatch(w, r, principal); err != nil {
		status := http.StatusInternalServerError
		switch {
		case errors.Is(err, ErrUnauthorized):
			status = http.StatusUnauthorized
		case errors.Is(err, ErrForbidden):
			status = http.StatusForbidden
		case errors.Is(err, store.ErrNotFound):
			status = http.StatusNotFound
		case errors.Is(err, store.ErrVersionConflict), errors.Is(err, store.ErrStaleEpoch):
			status = http.StatusConflict
		case errors.Is(err, errBadRequest):
			status = http.StatusBadRequest
		}
		writeError(w, status, err.Error())
	}
}

var errBadRequest = errors.New("bad request")

func badRequestf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", errBadRequest, fmt.Sprintf(format, args...))
}

func requireScope(p Principal, scope, tenant, partition string) error {
	if !p.HasScope(scope) {
		return fmt.Errorf("%w: missing scope %s", ErrForbidden, scope)
	}
	if !p.Allows(tenant, partition) {
		return fmt.Errorf("%w: tenant/partition access denied", ErrForbidden)
	}
	return nil
}

func (s *Server) dispatch(w http.ResponseWriter, r *http.Request, p Principal) error {
	rawPath := strings.TrimPrefix(r.URL.Path, "/v1/")
	rawPath = strings.Trim(rawPath, "/")
	parts := strings.Split(rawPath, "/")
	for i := range parts {
		decoded, err := url.PathUnescape(parts[i])
		if err == nil {
			parts[i] = decoded
		}
	}
	switch parts[0] {
	case "pools":
		return s.handlePools(w, r, p, parts[1:])
	case "poolsets":
		return s.handlePoolSets(w, r, p, parts[1:])
	case "rates":
		return s.handleRates(w, r, p, parts[1:])
	case "commitments":
		return s.handleCommitments(w, r, p, parts[1:])
	case "workloads":
		return s.handleWorkloads(w, r, p, parts[1:])
	case "plans":
		return s.handlePlans(w, r, p, parts[1:])
	case "decisions":
		return s.handleDecisions(w, r, p, parts[1:])
	case "simulate":
		return s.handleSimulate(w, r, p, parts[1:])
	case "freeze":
		return s.handleFreeze(w, r, p, parts[1:])
	case "unfreeze":
		return s.handleUnfreeze(w, r, p, parts[1:])
	case "keys":
		return s.handleKeys(w, r, p, parts[1:])
	default:
		return store.ErrNotFound
	}
}

// deletePath removes an object with CAS. When the caller did not provide an
// If-Match version, the current version is read and used as the expected CAS
// value (same semantics as virtual-key revocation and operator CLIs).
func (s *Server) deletePath(ctx context.Context, p string, expected string, principal Principal, reason string) error {
	if expected == "" {
		obj, err := s.Store.Get(ctx, p)
		if err != nil {
			return err
		}
		expected = obj.VersionID
	}
	return s.Store.Delete(ctx, p, expected, mutationCtx(principal, reason))
}

func mutationCtx(p Principal, reason string) store.MutationContext {
	if reason == "" {
		reason = "atlas API mutation"
	}
	return store.MutationContext{
		PrincipalID:   p.ID,
		Reason:        reason,
		CorrelationID: fmt.Sprintf("api-%d", time.Now().UTC().UnixNano()),
	}
}

func expectedVersion(r *http.Request) string {
	if v := strings.TrimSpace(r.Header.Get("If-Match")); v != "" {
		return strings.Trim(v, `"`)
	}
	if v := strings.TrimSpace(r.URL.Query().Get("versionId")); v != "" {
		return v
	}
	return ""
}

func readBody(r *http.Request, max int64) ([]byte, error) {
	if max <= 0 {
		max = 4 << 20
	}
	defer r.Body.Close()
	data, err := io.ReadAll(io.LimitReader(r.Body, max+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > max {
		return nil, badRequestf("request body too large")
	}
	return data, nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]any{"error": msg})
}

func (s *Server) handlePools(w http.ResponseWriter, r *http.Request, p Principal, rest []string) error {
	if len(rest) == 0 {
		if r.Method != http.MethodGet {
			return fmt.Errorf("%w: method not allowed", errBadRequest)
		}
		if err := requireScope(p, ScopeRead, "", ""); err != nil {
			return err
		}
		paths, err := s.Store.List(r.Context(), "pools/")
		if err != nil {
			return err
		}
		var pools []domain.CapacityPool
		for _, path := range paths {
			var pool domain.CapacityPool
			if _, err := store.GetYAML(r.Context(), s.Store, path, &pool); err != nil {
				return err
			}
			if !p.Allows("", "") {
				continue
			}
			pools = append(pools, pool)
		}
		if pools == nil {
			pools = []domain.CapacityPool{}
		}
		writeJSON(w, http.StatusOK, pools)
		return nil
	}
	if len(rest) == 2 && (rest[1] == "drain" || rest[1] == "restore") {
		return s.handleDrain(w, r, p, rest[0], rest[1])
	}
	if len(rest) != 1 {
		return store.ErrNotFound
	}
	name := rest[0]
	path := store.PoolPath(name)
	switch r.Method {
	case http.MethodGet:
		if err := requireScope(p, ScopeRead, "", ""); err != nil {
			return err
		}
		var pool domain.CapacityPool
		obj, err := store.GetYAML(r.Context(), s.Store, path, &pool)
		if err != nil {
			return err
		}
		w.Header().Set("X-Atlas-VersionId", obj.VersionID)
		writeJSON(w, http.StatusOK, pool)
		return nil
	case http.MethodPut:
		if err := requireScope(p, ScopeAdmin, "", ""); err != nil {
			return err
		}
		data, err := readBody(r, 0)
		if err != nil {
			return err
		}
		var pool domain.CapacityPool
		if err := domain.DecodeYAML(data, &pool); err != nil {
			return badRequestf("decode pool: %v", err)
		}
		if pool.Metadata.Name == "" {
			pool.Metadata.Name = name
		}
		if pool.Metadata.Name != name {
			return badRequestf("pool metadata.name %q does not match path %q", pool.Metadata.Name, name)
		}
		if err := pool.Validate(); err != nil {
			return badRequestf("%v", err)
		}
		svc, err := store.PutYAML(r.Context(), s.Store, path, pool, expectedVersion(r), mutationCtx(p, "put pool "+name))
		if err != nil {
			return err
		}
		w.Header().Set("X-Atlas-VersionId", svc.VersionID)
		writeJSON(w, http.StatusOK, pool)
		return nil
	case http.MethodDelete:
		if err := requireScope(p, ScopeAdmin, "", ""); err != nil {
			return err
		}
		return s.deletePath(r.Context(), path, expectedVersion(r), p, "delete pool "+name)
	default:
		return fmt.Errorf("%w: method not allowed", errBadRequest)
	}
}

func (s *Server) handlePoolSets(w http.ResponseWriter, r *http.Request, p Principal, rest []string) error {
	if len(rest) == 0 {
		if r.Method != http.MethodGet {
			return fmt.Errorf("%w: method not allowed", errBadRequest)
		}
		if err := requireScope(p, ScopeRead, "", ""); err != nil {
			return err
		}
		paths, err := s.Store.List(r.Context(), "poolsets/")
		if err != nil {
			return err
		}
		out := make([]domain.CapacityPoolSet, 0, len(paths))
		for _, path := range paths {
			var v domain.CapacityPoolSet
			if _, err := store.GetYAML(r.Context(), s.Store, path, &v); err != nil {
				return err
			}
			if !p.Allows(v.Spec.Tenant, "") {
				continue
			}
			out = append(out, v)
		}
		writeJSON(w, http.StatusOK, out)
		return nil
	}
	if len(rest) != 1 {
		return store.ErrNotFound
	}
	name := rest[0]
	path := store.PoolSetPath(name)
	switch r.Method {
	case http.MethodGet:
		if err := requireScope(p, ScopeRead, "", ""); err != nil {
			return err
		}
		var v domain.CapacityPoolSet
		obj, err := store.GetYAML(r.Context(), s.Store, path, &v)
		if err != nil {
			return err
		}
		if err := requireScope(p, ScopeRead, v.Spec.Tenant, ""); err != nil {
			return err
		}
		w.Header().Set("X-Atlas-VersionId", obj.VersionID)
		writeJSON(w, http.StatusOK, v)
		return nil
	case http.MethodPut:
		if err := requireScope(p, ScopeAdmin, "", ""); err != nil {
			return err
		}
		data, err := readBody(r, 0)
		if err != nil {
			return err
		}
		var v domain.CapacityPoolSet
		if err := domain.DecodeYAML(data, &v); err != nil {
			return badRequestf("decode poolset: %v", err)
		}
		if v.Metadata.Name == "" {
			v.Metadata.Name = name
		}
		if v.Metadata.Name != name {
			return badRequestf("poolset metadata.name %q does not match path %q", v.Metadata.Name, name)
		}
		if err := v.Validate(); err != nil {
			return badRequestf("%v", err)
		}
		svc, err := store.PutYAML(r.Context(), s.Store, path, v, expectedVersion(r), mutationCtx(p, "put poolset "+name))
		if err != nil {
			return err
		}
		w.Header().Set("X-Atlas-VersionId", svc.VersionID)
		writeJSON(w, http.StatusOK, v)
		return nil
	case http.MethodDelete:
		if err := requireScope(p, ScopeAdmin, "", ""); err != nil {
			return err
		}
		return s.deletePath(r.Context(), path, expectedVersion(r), p, "delete poolset "+name)
	default:
		return fmt.Errorf("%w: method not allowed", errBadRequest)
	}
}

func (s *Server) handleRates(w http.ResponseWriter, r *http.Request, p Principal, rest []string) error {
	switch r.Method {
	case http.MethodGet:
		if err := requireScope(p, ScopeRead, "", ""); err != nil {
			return err
		}
		if len(rest) == 1 {
			var v domain.PoolRate
			obj, err := store.GetYAML(r.Context(), s.Store, store.RatePath(rest[0]), &v)
			if err != nil {
				return err
			}
			w.Header().Set("X-Atlas-VersionId", obj.VersionID)
			writeJSON(w, http.StatusOK, v)
			return nil
		}
		paths, err := s.Store.List(r.Context(), "rates/")
		if err != nil {
			return err
		}
		out := make([]domain.PoolRate, 0, len(paths))
		for _, path := range paths {
			var v domain.PoolRate
			if _, err := store.GetYAML(r.Context(), s.Store, path, &v); err != nil {
				return err
			}
			out = append(out, v)
		}
		writeJSON(w, http.StatusOK, out)
		return nil
	case http.MethodPut:
		if err := requireScope(p, ScopeAdmin, "", ""); err != nil {
			return err
		}
		data, err := readBody(r, 0)
		if err != nil {
			return err
		}
		var v domain.PoolRate
		if err := domain.DecodeYAML(data, &v); err != nil {
			return badRequestf("decode rate: %v", err)
		}
		pool := v.Spec.Pool
		if len(rest) == 1 {
			pool = rest[0]
			v.Spec.Pool = pool
		}
		if pool == "" {
			return badRequestf("rate spec.pool is required")
		}
		if v.Metadata.Name == "" {
			v.Metadata.Name = "rate-" + pool
		}
		if err := v.Validate(); err != nil {
			return badRequestf("%v", err)
		}
		svc, err := store.PutYAML(r.Context(), s.Store, store.RatePath(pool), v, expectedVersion(r), mutationCtx(p, "put rate "+pool))
		if err != nil {
			return err
		}
		w.Header().Set("X-Atlas-VersionId", svc.VersionID)
		writeJSON(w, http.StatusOK, v)
		return nil
	case http.MethodDelete:
		if err := requireScope(p, ScopeAdmin, "", ""); err != nil {
			return err
		}
		if len(rest) != 1 {
			return badRequestf("rate pool name is required")
		}
		return s.deletePath(r.Context(), store.RatePath(rest[0]), expectedVersion(r), p, "delete rate "+rest[0])
	default:
		return fmt.Errorf("%w: method not allowed", errBadRequest)
	}
}

func (s *Server) handleCommitments(w http.ResponseWriter, r *http.Request, p Principal, rest []string) error {
	switch r.Method {
	case http.MethodGet:
		if err := requireScope(p, ScopeRead, "", ""); err != nil {
			return err
		}
		paths, err := s.Store.List(r.Context(), "commitments/")
		if err != nil {
			return err
		}
		if len(rest) == 1 {
			var v domain.Commitment
			obj, err := store.GetYAML(r.Context(), s.Store, store.CommitPath(rest[0]), &v)
			if err != nil {
				return err
			}
			w.Header().Set("X-Atlas-VersionId", obj.VersionID)
			writeJSON(w, http.StatusOK, v)
			return nil
		}
		out := make([]domain.Commitment, 0, len(paths))
		for _, path := range paths {
			var v domain.Commitment
			if _, err := store.GetYAML(r.Context(), s.Store, path, &v); err != nil {
				return err
			}
			out = append(out, v)
		}
		writeJSON(w, http.StatusOK, out)
		return nil
	case http.MethodPut:
		if err := requireScope(p, ScopeAdmin, "", ""); err != nil {
			return err
		}
		data, err := readBody(r, 0)
		if err != nil {
			return err
		}
		var v domain.Commitment
		if err := domain.DecodeYAML(data, &v); err != nil {
			return badRequestf("decode commitment: %v", err)
		}
		if len(rest) == 1 {
			v.Metadata.Name = rest[0]
		}
		if v.Metadata.Name == "" {
			return badRequestf("commitment metadata.name is required")
		}
		if err := v.Validate(); err != nil {
			return badRequestf("%v", err)
		}
		svc, err := store.PutYAML(r.Context(), s.Store, store.CommitPath(v.Metadata.Name), v, expectedVersion(r), mutationCtx(p, "put commitment "+v.Metadata.Name))
		if err != nil {
			return err
		}
		w.Header().Set("X-Atlas-VersionId", svc.VersionID)
		writeJSON(w, http.StatusOK, v)
		return nil
	case http.MethodDelete:
		if err := requireScope(p, ScopeAdmin, "", ""); err != nil {
			return err
		}
		if len(rest) != 1 {
			return badRequestf("commitment name is required")
		}
		return s.deletePath(r.Context(), store.CommitPath(rest[0]), expectedVersion(r), p, "delete commitment "+rest[0])
	default:
		return fmt.Errorf("%w: method not allowed", errBadRequest)
	}
}

func (s *Server) handleWorkloads(w http.ResponseWriter, r *http.Request, p Principal, rest []string) error {
	if len(rest) == 0 {
		if r.Method != http.MethodGet {
			return fmt.Errorf("%w: method not allowed", errBadRequest)
		}
		if err := requireScope(p, ScopeRead, "", ""); err != nil {
			return err
		}
		paths, err := s.Store.List(r.Context(), "workloads/")
		if err != nil {
			return err
		}
		out := make([]domain.WorkloadCapacity, 0, len(paths))
		for _, path := range paths {
			var v domain.WorkloadCapacity
			if _, err := store.GetYAML(r.Context(), s.Store, path, &v); err != nil {
				return err
			}
			if !p.Allows(v.Spec.Tenant, v.Spec.Partition) {
				continue
			}
			out = append(out, v)
		}
		writeJSON(w, http.StatusOK, out)
		return nil
	}
	if len(rest) != 3 {
		return store.ErrNotFound
	}
	tenant, partition, service := rest[0], rest[1], rest[2]
	path := store.WorkloadPath(tenant, partition, service)
	switch r.Method {
	case http.MethodGet:
		if err := requireScope(p, ScopeRead, tenant, partition); err != nil {
			return err
		}
		var v domain.WorkloadCapacity
		obj, err := store.GetYAML(r.Context(), s.Store, path, &v)
		if err != nil {
			return err
		}
		w.Header().Set("X-Atlas-VersionId", obj.VersionID)
		writeJSON(w, http.StatusOK, v)
		return nil
	case http.MethodPut:
		if err := requireScope(p, ScopeOperate, tenant, partition); err != nil {
			return err
		}
		data, err := readBody(r, 0)
		if err != nil {
			return err
		}
		var v domain.WorkloadCapacity
		if err := domain.DecodeYAML(data, &v); err != nil {
			return badRequestf("decode workload: %v", err)
		}
		if v.Spec.Tenant == "" {
			v.Spec.Tenant = tenant
		}
		if v.Spec.Partition == "" {
			v.Spec.Partition = partition
		}
		if v.Spec.Service == "" {
			v.Spec.Service = service
		}
		if v.Spec.Tenant != tenant || v.Spec.Partition != partition || v.Spec.Service != service {
			return badRequestf("workload identity does not match path")
		}
		if v.Metadata.Name == "" {
			v.Metadata.Name = service
		}
		if err := v.Validate(); err != nil {
			return badRequestf("%v", err)
		}
		svc, err := store.PutYAML(r.Context(), s.Store, path, v, expectedVersion(r), mutationCtx(p, "put workload "+tenant+"/"+partition+"/"+service))
		if err != nil {
			return err
		}
		w.Header().Set("X-Atlas-VersionId", svc.VersionID)
		writeJSON(w, http.StatusOK, v)
		return nil
	case http.MethodDelete:
		if err := requireScope(p, ScopeOperate, tenant, partition); err != nil {
			return err
		}
		return s.deletePath(r.Context(), path, expectedVersion(r), p, "delete workload "+tenant+"/"+partition+"/"+service)
	default:
		return fmt.Errorf("%w: method not allowed", errBadRequest)
	}
}

func (s *Server) handlePlans(w http.ResponseWriter, r *http.Request, p Principal, rest []string) error {
	if r.Method != http.MethodGet || len(rest) != 3 {
		return store.ErrNotFound
	}
	tenant, partition, service := rest[0], rest[1], rest[2]
	if err := requireScope(p, ScopeRead, tenant, partition); err != nil {
		return err
	}
	plan, err := s.Controller.GetPlan(r.Context(), tenant, partition, service)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, plan)
	return nil
}

func (s *Server) handleDecisions(w http.ResponseWriter, r *http.Request, p Principal, rest []string) error {
	if r.Method != http.MethodGet || len(rest) != 3 {
		return store.ErrNotFound
	}
	tenant, partition, service := rest[0], rest[1], rest[2]
	if err := requireScope(p, ScopeRead, tenant, partition); err != nil {
		return err
	}
	var epoch int64
	if raw := r.URL.Query().Get("epoch"); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v <= 0 {
			return badRequestf("invalid epoch %q", raw)
		}
		epoch = v
	}
	trace, err := s.Controller.GetDecision(r.Context(), tenant, partition, service, epoch)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, trace)
	return nil
}

type simulateRequest struct {
	Tenant    string   `json:"tenant"`
	Partition string   `json:"partition"`
	Service   string   `json:"service"`
	FailPools []string `json:"failPools,omitempty"`
	Replicas  int      `json:"replicas,omitempty"`
	Freeze    bool     `json:"freeze,omitempty"`
}

func (s *Server) handleSimulate(w http.ResponseWriter, r *http.Request, p Principal, rest []string) error {
	if r.Method != http.MethodPost || len(rest) != 0 {
		return fmt.Errorf("%w: method not allowed", errBadRequest)
	}
	data, err := readBody(r, 0)
	if err != nil {
		return err
	}
	var req simulateRequest
	if err := json.Unmarshal(data, &req); err != nil {
		return badRequestf("decode simulate request: %v", err)
	}
	if req.Tenant == "" || req.Partition == "" || req.Service == "" {
		return badRequestf("tenant, partition, and service are required")
	}
	if err := requireScope(p, ScopeRead, req.Tenant, req.Partition); err != nil {
		return err
	}
	key := strings.Join([]string{req.Tenant, req.Partition, req.Service}, "/")
	plan, err := s.Controller.Simulate(r.Context(), key, req.FailPools, req.Replicas, req.Freeze)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, plan)
	return nil
}

func (s *Server) handleDrain(w http.ResponseWriter, r *http.Request, p Principal, pool, action string) error {
	if r.Method != http.MethodPost {
		return fmt.Errorf("%w: method not allowed", errBadRequest)
	}
	if err := requireScope(p, ScopeOperate, "", ""); err != nil {
		return err
	}
	path := store.DrainPath(pool)
	if action == "restore" {
		obj, err := s.Store.Get(r.Context(), path)
		if err != nil {
			return err
		}
		if err := s.Store.Delete(r.Context(), path, obj.VersionID, mutationCtx(p, "restore pool "+pool)); err != nil {
			return err
		}
		writeJSON(w, http.StatusOK, map[string]any{"pool": pool, "drained": false})
		return nil
	}
	data, err := readBody(r, 0)
	if err != nil {
		return err
	}
	var req struct {
		Reason string `json:"reason"`
		TTL    string `json:"ttl,omitempty"`
	}
	if len(strings.TrimSpace(string(data))) > 0 {
		if err := json.Unmarshal(data, &req); err != nil {
			return badRequestf("decode drain request: %v", err)
		}
	}
	if req.Reason == "" {
		return badRequestf("reason is required")
	}
	now := s.Now().UTC()
	rec := domain.DrainRecord{Pool: pool, Reason: req.Reason, TTL: req.TTL, CreatedAt: now, CreatedBy: p.ID}
	if req.TTL != "" {
		d, err := time.ParseDuration(req.TTL)
		if err != nil || d <= 0 {
			return badRequestf("invalid ttl %q", req.TTL)
		}
		rec.ExpiresAt = now.Add(d)
	}
	if err := rec.Validate(); err != nil {
		return badRequestf("%v", err)
	}
	expected := ""
	if obj, err := s.Store.Get(r.Context(), path); err == nil {
		expected = obj.VersionID
	} else if !errors.Is(err, store.ErrNotFound) {
		return err
	}
	if _, err := store.PutYAML(r.Context(), s.Store, path, rec, expected, mutationCtx(p, "drain pool "+pool)); err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, rec)
	return nil
}

func (s *Server) handleFreeze(w http.ResponseWriter, r *http.Request, p Principal, rest []string) error {
	if r.Method != http.MethodPost || len(rest) != 0 {
		return fmt.Errorf("%w: method not allowed", errBadRequest)
	}
	if err := requireScope(p, ScopeOperate, "", ""); err != nil {
		return err
	}
	data, err := readBody(r, 0)
	if err != nil {
		return err
	}
	var req struct {
		Reason     string   `json:"reason"`
		Partition  string   `json:"partition,omitempty"`
		Partitions []string `json:"partitions,omitempty"`
	}
	if err := json.Unmarshal(data, &req); err != nil {
		return badRequestf("decode freeze request: %v", err)
	}
	if strings.TrimSpace(req.Reason) == "" {
		return badRequestf("reason is required")
	}
	parts := append([]string(nil), req.Partitions...)
	if req.Partition != "" {
		parts = append(parts, req.Partition)
	}
	if len(parts) == 0 && !p.HasScope(ScopeAdmin) {
		return fmt.Errorf("%w: global freeze requires %s", ErrForbidden, ScopeAdmin)
	}
	obj, err := s.Store.Get(r.Context(), store.FreezePath)
	expected := ""
	var state domain.FreezeState
	if err == nil {
		expected = obj.VersionID
		if err := domain.DecodeYAML(obj.Content, &state); err != nil {
			return err
		}
	} else if !errors.Is(err, store.ErrNotFound) {
		return err
	}
	state.Reason = req.Reason
	state.CreatedAt = s.Now().UTC()
	state.CreatedBy = p.ID
	if len(parts) == 0 {
		state.Global = true
	} else {
		seen := map[string]bool{}
		for _, existing := range state.Partitions {
			seen[existing] = true
		}
		for _, part := range parts {
			if err := requireScope(p, ScopeOperate, "", part); err != nil {
				return err
			}
			if !seen[part] {
				state.Partitions = append(state.Partitions, part)
				seen[part] = true
			}
		}
	}
	if err := state.Validate(); err != nil {
		return badRequestf("%v", err)
	}
	if _, err := store.PutYAML(r.Context(), s.Store, store.FreezePath, state, expected, mutationCtx(p, "freeze: "+req.Reason)); err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, state)
	return nil
}

func (s *Server) handleUnfreeze(w http.ResponseWriter, r *http.Request, p Principal, rest []string) error {
	if r.Method != http.MethodPost || len(rest) != 0 {
		return fmt.Errorf("%w: method not allowed", errBadRequest)
	}
	if err := requireScope(p, ScopeOperate, "", ""); err != nil {
		return err
	}
	data, err := readBody(r, 0)
	if err != nil {
		return err
	}
	var req struct {
		Partition string `json:"partition,omitempty"`
	}
	if len(strings.TrimSpace(string(data))) > 0 {
		if err := json.Unmarshal(data, &req); err != nil {
			return badRequestf("decode unfreeze request: %v", err)
		}
	}
	obj, err := s.Store.Get(r.Context(), store.FreezePath)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusOK, map[string]any{"frozen": false})
			return nil
		}
		return err
	}
	var state domain.FreezeState
	if err := domain.DecodeYAML(obj.Content, &state); err != nil {
		return err
	}
	if req.Partition == "" {
		if err := requireScope(p, ScopeAdmin, "", ""); err != nil {
			return err
		}
		if err := s.Store.Delete(r.Context(), store.FreezePath, obj.VersionID, mutationCtx(p, "unfreeze global")); err != nil {
			return err
		}
		writeJSON(w, http.StatusOK, map[string]any{"frozen": false})
		return nil
	}
	if err := requireScope(p, ScopeOperate, "", req.Partition); err != nil {
		return err
	}
	kept := state.Partitions[:0]
	for _, part := range state.Partitions {
		if part != req.Partition {
			kept = append(kept, part)
		}
	}
	state.Partitions = kept
	if !state.Global && len(state.Partitions) == 0 {
		if err := s.Store.Delete(r.Context(), store.FreezePath, obj.VersionID, mutationCtx(p, "unfreeze "+req.Partition)); err != nil {
			return err
		}
	} else if _, err := store.PutYAML(r.Context(), s.Store, store.FreezePath, state, obj.VersionID, mutationCtx(p, "unfreeze "+req.Partition)); err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, state)
	return nil
}

// handleKeys implements Phase 2 virtual key CRUD. Actual creation hashing is
// handled in internal/gateway; POST /v1/keys accepts a VirtualKey with
// keyHashSha256 already populated or a raw key to be hashed (returned once).
func (s *Server) handleKeys(w http.ResponseWriter, r *http.Request, p Principal, rest []string) error {
	if err := requireScope(p, ScopeOperate, "", ""); err != nil {
		return err
	}
	if len(rest) == 0 && r.Method == http.MethodGet {
		paths, err := s.Store.List(r.Context(), "keys/")
		if err != nil {
			return err
		}
		var out []domain.VirtualKey
		for _, path := range paths {
			var v domain.VirtualKey
			if _, err := store.GetYAML(r.Context(), s.Store, path, &v); err != nil {
				// A version record can outlive its node content after an
				// interrupted mutation or storage repair. Listing keys must not
				// fail entirely because one stale path is unreadable; the
				// read path retires such records when they are accessed.
				if errors.Is(err, store.ErrNotFound) {
					continue
				}
				return err
			}
			if !p.Allows(v.Tenant, v.Partition) {
				continue
			}
			out = append(out, v)
		}
		if out == nil {
			out = []domain.VirtualKey{}
		}
		writeJSON(w, http.StatusOK, out)
		return nil
	}
	if len(rest) == 0 && r.Method == http.MethodPost {
		data, err := readBody(r, 0)
		if err != nil {
			return err
		}
		var req struct {
			domain.VirtualKey
			RawKey string `json:"rawKey,omitempty"`
		}
		if err := json.Unmarshal(data, &req); err != nil {
			return badRequestf("decode key: %v", err)
		}
		key := req.VirtualKey
		if req.RawKey != "" {
			key.KeyHashSHA256 = hashVirtualKey(req.RawKey)
		}
		if err := requireScope(p, ScopeOperate, key.Tenant, key.Partition); err != nil {
			return err
		}
		if key.KeyID == "" {
			key.KeyID = fmt.Sprintf("key-%d", time.Now().UTC().UnixNano())
		}
		if err := key.Validate(); err != nil {
			return badRequestf("%v", err)
		}
		path := store.KeyPath(key.Tenant, key.KeyID)
		expected := ""
		if obj, err := s.Store.Get(r.Context(), path); err == nil {
			expected = obj.VersionID
		} else if !errors.Is(err, store.ErrNotFound) {
			return err
		}
		if _, err := store.PutYAML(r.Context(), s.Store, path, key, expected, mutationCtx(p, "put virtual key "+key.KeyID)); err != nil {
			return err
		}
		writeJSON(w, http.StatusCreated, key)
		return nil
	}
	if len(rest) == 2 && (r.Method == http.MethodDelete || r.Method == http.MethodGet) {
		tenant, keyID := rest[0], rest[1]
		if err := requireScope(p, ScopeOperate, tenant, ""); err != nil && r.Method == http.MethodDelete {
			return err
		}
		if r.Method == http.MethodGet {
			if err := requireScope(p, ScopeRead, tenant, ""); err != nil {
				return err
			}
			var key domain.VirtualKey
			obj, err := store.GetYAML(r.Context(), s.Store, store.KeyPath(tenant, keyID), &key)
			if err != nil {
				return err
			}
			w.Header().Set("X-Atlas-VersionId", obj.VersionID)
			writeJSON(w, http.StatusOK, key)
			return nil
		}
		obj, err := s.Store.Get(r.Context(), store.KeyPath(tenant, keyID))
		if err != nil {
			return err
		}
		return s.Store.Delete(r.Context(), store.KeyPath(tenant, keyID), obj.VersionID, mutationCtx(p, "revoke virtual key "+keyID))
	}
	if len(rest) == 1 && (r.Method == http.MethodGet || r.Method == http.MethodDelete) {
		keyID := rest[0]
		paths, err := s.Store.List(r.Context(), "keys/")
		if err != nil {
			return err
		}
		for _, path := range paths {
			var key domain.VirtualKey
			obj, err := store.GetYAML(r.Context(), s.Store, path, &key)
			if err != nil {
				continue
			}
			if key.KeyID != keyID {
				continue
			}
			if !p.Allows(key.Tenant, key.Partition) {
				return fmt.Errorf("%w: tenant/partition access denied", ErrForbidden)
			}
			if r.Method == http.MethodGet {
				if err := requireScope(p, ScopeRead, key.Tenant, key.Partition); err != nil {
					return err
				}
				w.Header().Set("X-Atlas-VersionId", obj.VersionID)
				writeJSON(w, http.StatusOK, key)
				return nil
			}
			if err := requireScope(p, ScopeOperate, key.Tenant, key.Partition); err != nil {
				return err
			}
			return s.Store.Delete(r.Context(), path, obj.VersionID, mutationCtx(p, "revoke virtual key "+keyID))
		}
		return store.ErrNotFound
	}
	return store.ErrNotFound
}

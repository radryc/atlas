// Package store implements Atlas's MonoFS-backed state layout (/atlas/v1/*)
// with optimistic concurrency (versionID CAS), mutation audit logging, and a
// fail-static local plan cache.
package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

var (
	ErrNotFound        = errors.New("atlas store: object not found")
	ErrVersionConflict = errors.New("atlas store: version conflict")
	ErrInvalidPath     = errors.New("atlas store: invalid path")
	ErrStaleEpoch      = errors.New("atlas store: stale placement plan epoch")
)

const (
	// DefaultRoot is the local root used when running outside a cluster. In
	// Kubernetes the root can point at a MonoFS FUSE mount.
	DefaultRoot = "/var/lib/atlas"
	auditPath   = ".audit/mutations.jsonl"
)

type MutationContext struct {
	PrincipalID   string `json:"principalId"`
	Reason        string `json:"reason"`
	CorrelationID string `json:"correlationId,omitempty"`
}

func (m MutationContext) Validate() error {
	if strings.TrimSpace(m.PrincipalID) == "" {
		return errors.New("mutation context: principalId is required")
	}
	if strings.TrimSpace(m.Reason) == "" {
		return errors.New("mutation context: reason is required")
	}
	return nil
}

type VersionedObject struct {
	Path      string    `json:"path"`
	Content   []byte    `json:"-"`
	VersionID string    `json:"versionId"`
	UpdatedAt time.Time `json:"updatedAt"`
}

type MutationRecord struct {
	Timestamp         time.Time `json:"timestamp"`
	Op                string    `json:"op"`
	Path              string    `json:"path"`
	ExpectedVersionID string    `json:"expectedVersionId,omitempty"`
	NewVersionID      string    `json:"newVersionId,omitempty"`
	PrincipalID       string    `json:"principalId"`
	Reason            string    `json:"reason"`
	CorrelationID     string    `json:"correlationId,omitempty"`
}

// Store is the durable Atlas state contract. Paths are relative to
// /atlas/v1 (e.g. "pools/aws-eu.yaml").
type Store interface {
	Get(ctx context.Context, p string) (VersionedObject, error)
	Put(ctx context.Context, p string, data []byte, expectedVersionID string, mc MutationContext) (VersionedObject, error)
	Delete(ctx context.Context, p string, expectedVersionID string, mc MutationContext) error
	List(ctx context.Context, prefix string) ([]string, error)
	AuditLog(ctx context.Context, limit int) ([]MutationRecord, error)
}

type versionMeta struct {
	VersionID string    `json:"versionId"`
	Revision  int64     `json:"revision"`
	UpdatedAt time.Time `json:"updatedAt"`
}

// FSStore stores Atlas objects under <root>/atlas/v1 using the MonoFS layout.
// CAS version metadata and the audit log live in dot-directories so normal
// MonoFS path listings remain clean.
type FSStore struct {
	root string
	now  func() time.Time

	mu sync.Mutex
}

func NewFS(root string) *FSStore {
	if strings.TrimSpace(root) == "" {
		root = DefaultRoot
	}
	return &FSStore{root: filepath.Clean(root), now: time.Now}
}

func (s *FSStore) Root() string { return s.root }

func normalizePath(p string) (string, error) {
	p = strings.TrimSpace(p)
	p = strings.ReplaceAll(p, "\\", "/")
	p = strings.TrimPrefix(p, "/")
	p = strings.TrimPrefix(p, "atlas/v1/")
	if p == "" || p == "." {
		return "", fmt.Errorf("%w: empty path", ErrInvalidPath)
	}
	clean := path.Clean(p)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") || strings.HasPrefix(clean, "/") {
		return "", fmt.Errorf("%w: %q escapes storage root", ErrInvalidPath, p)
	}
	for _, part := range strings.Split(clean, "/") {
		if part == ".." {
			return "", fmt.Errorf("%w: %q escapes storage root", ErrInvalidPath, p)
		}
	}
	return clean, nil
}

func (s *FSStore) objectPath(rel string) string {
	return filepath.Join(s.root, "atlas", "v1", filepath.FromSlash(rel))
}

func (s *FSStore) metaPath(rel string) string {
	return filepath.Join(s.root, ".atlas-meta", filepath.FromSlash(rel)+".json")
}

func versionID(prev string, revision int64, data []byte) string {
	h := sha256.New()
	fmt.Fprintf(h, "%s:%d:", prev, revision)
	h.Write(data)
	return hex.EncodeToString(h.Sum(nil))
}

func (s *FSStore) readMeta(rel string, data []byte, fallbackTime time.Time) (versionMeta, error) {
	raw, err := os.ReadFile(s.metaPath(rel))
	if err == nil {
		var m versionMeta
		if err := json.Unmarshal(raw, &m); err != nil {
			return versionMeta{}, fmt.Errorf("decode version metadata for %s: %w", rel, err)
		}
		return m, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return versionMeta{}, err
	}
	if data == nil {
		return versionMeta{}, ErrNotFound
	}
	// Objects seeded directly on a MonoFS mount (without metadata) get a
	// deterministic synthetic version until the first CAS update.
	return versionMeta{
		VersionID: versionID("", 1, data),
		Revision:  1,
		UpdatedAt: fallbackTime.UTC(),
	}, nil
}

func (s *FSStore) Get(ctx context.Context, p string) (VersionedObject, error) {
	if err := ctx.Err(); err != nil {
		return VersionedObject{}, err
	}
	rel, err := normalizePath(p)
	if err != nil {
		return VersionedObject{}, err
	}
	objPath := s.objectPath(rel)
	data, err := os.ReadFile(objPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return VersionedObject{}, fmt.Errorf("%w: %s", ErrNotFound, rel)
		}
		return VersionedObject{}, err
	}
	info, _ := os.Stat(objPath)
	var mod time.Time
	if info != nil {
		mod = info.ModTime()
	}
	meta, err := s.readMeta(rel, data, mod)
	if err != nil {
		return VersionedObject{}, err
	}
	return VersionedObject{
		Path:      "/atlas/v1/" + rel,
		Content:   data,
		VersionID: meta.VersionID,
		UpdatedAt: meta.UpdatedAt,
	}, nil
}

func (s *FSStore) Put(ctx context.Context, p string, data []byte, expectedVersionID string, mc MutationContext) (VersionedObject, error) {
	if err := ctx.Err(); err != nil {
		return VersionedObject{}, err
	}
	if err := mc.Validate(); err != nil {
		return VersionedObject{}, err
	}
	rel, err := normalizePath(p)
	if err != nil {
		return VersionedObject{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	objPath := s.objectPath(rel)
	existing, readErr := os.ReadFile(objPath)
	exists := readErr == nil
	if readErr != nil && !errors.Is(readErr, os.ErrNotExist) {
		return VersionedObject{}, readErr
	}
	var old versionMeta
	if exists {
		info, _ := os.Stat(objPath)
		var mod time.Time
		if info != nil {
			mod = info.ModTime()
		}
		old, err = s.readMeta(rel, existing, mod)
		if err != nil {
			return VersionedObject{}, err
		}
		if expectedVersionID == "" || expectedVersionID != old.VersionID {
			return VersionedObject{}, fmt.Errorf("%w: put %s expected %q, current %q", ErrVersionConflict, rel, expectedVersionID, old.VersionID)
		}
	} else if expectedVersionID != "" {
		return VersionedObject{}, fmt.Errorf("%w: put %s expected %q, object does not exist", ErrVersionConflict, rel, expectedVersionID)
	}

	next := versionMeta{
		VersionID: versionID(old.VersionID, old.Revision+1, data),
		Revision:  old.Revision + 1,
		UpdatedAt: s.now().UTC(),
	}
	if err := writeFileAtomic(objPath, data, 0o644); err != nil {
		return VersionedObject{}, err
	}
	metaBytes, err := json.Marshal(next)
	if err != nil {
		return VersionedObject{}, err
	}
	if err := writeFileAtomic(s.metaPath(rel), metaBytes, 0o644); err != nil {
		return VersionedObject{}, err
	}
	if err := s.appendAudit(MutationRecord{
		Timestamp:         next.UpdatedAt,
		Op:                "put",
		Path:              "/atlas/v1/" + rel,
		ExpectedVersionID: expectedVersionID,
		NewVersionID:      next.VersionID,
		PrincipalID:       mc.PrincipalID,
		Reason:            mc.Reason,
		CorrelationID:     mc.CorrelationID,
	}); err != nil {
		return VersionedObject{}, err
	}
	return VersionedObject{
		Path:      "/atlas/v1/" + rel,
		Content:   data,
		VersionID: next.VersionID,
		UpdatedAt: next.UpdatedAt,
	}, nil
}

func (s *FSStore) Delete(ctx context.Context, p string, expectedVersionID string, mc MutationContext) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := mc.Validate(); err != nil {
		return err
	}
	rel, err := normalizePath(p)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	objPath := s.objectPath(rel)
	existing, err := os.ReadFile(objPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: %s", ErrNotFound, rel)
		}
		return err
	}
	info, _ := os.Stat(objPath)
	var mod time.Time
	if info != nil {
		mod = info.ModTime()
	}
	old, err := s.readMeta(rel, existing, mod)
	if err != nil {
		return err
	}
	if expectedVersionID == "" || expectedVersionID != old.VersionID {
		return fmt.Errorf("%w: delete %s expected %q, current %q", ErrVersionConflict, rel, expectedVersionID, old.VersionID)
	}
	if err := os.Remove(objPath); err != nil {
		return err
	}
	if err := os.Remove(s.metaPath(rel)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	now := s.now().UTC()
	return s.appendAudit(MutationRecord{
		Timestamp:         now,
		Op:                "delete",
		Path:              "/atlas/v1/" + rel,
		ExpectedVersionID: expectedVersionID,
		PrincipalID:       mc.PrincipalID,
		Reason:            mc.Reason,
		CorrelationID:     mc.CorrelationID,
	})
}

func (s *FSStore) List(ctx context.Context, prefix string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	prefix = strings.TrimSpace(strings.ReplaceAll(prefix, "\\", "/"))
	prefix = strings.TrimPrefix(prefix, "/")
	prefix = strings.TrimPrefix(prefix, "atlas/v1/")
	prefix = strings.Trim(prefix, "/")
	base := filepath.Join(s.root, "atlas", "v1")
	var out []string
	err := filepath.WalkDir(base, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		if d.IsDir() {
			if d.Name() == ".audit" {
				return fs.SkipDir
			}
			return nil
		}
		rel, err := filepath.Rel(base, p)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if strings.HasPrefix(rel, ".audit/") {
			return nil
		}
		if prefix != "" && !strings.HasPrefix(rel, prefix) {
			return nil
		}
		if prefix != "" && !strings.HasSuffix(prefix, "/") && rel != prefix && !strings.HasPrefix(rel, prefix+"/") {
			return nil
		}
		out = append(out, rel)
		return nil
	})
	if err != nil {
		return nil, err
	}
	sortStrings(out)
	return out, nil
}

func (s *FSStore) AuditLog(ctx context.Context, limit int) ([]MutationRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(filepath.Join(s.root, "atlas", "v1", filepath.FromSlash(auditPath)))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var records []MutationRecord
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var rec MutationRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			return nil, fmt.Errorf("decode audit record: %w", err)
		}
		records = append(records, rec)
	}
	if limit > 0 && len(records) > limit {
		records = records[len(records)-limit:]
	}
	return records, nil
}

func (s *FSStore) appendAudit(rec MutationRecord) error {
	auditFile := filepath.Join(s.root, "atlas", "v1", filepath.FromSlash(auditPath))
	if err := os.MkdirAll(filepath.Dir(auditFile), 0o755); err != nil {
		return err
	}
	line, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(auditFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(append(line, '\n')); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

func writeFileAtomic(dst string, data []byte, mode os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(dst), ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Chmod(mode); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, dst); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return nil
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

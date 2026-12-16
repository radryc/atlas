package store

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	pb "github.com/radryc/monofs/api/proto"
	"github.com/radryc/monofs/pkg/pqtls"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// MonoFSConfig configures the live MonoFS-backed Atlas store. Atlas stores its
// state under the managed /atlas/v1/ MonoFS logical namespace, using the
// existing GuardianPath CAS/version/audit RPCs so versions are shared through
// MonoFS's persistent version store.
type MonoFSConfig struct {
	RouterAddr string
	Token      string
	Insecure   bool
	CAFile     string
	CertFile   string
	KeyFile    string
	ServerName string
	Timeout    time.Duration
}

type MonoFSStore struct {
	conn    *grpc.ClientConn
	client  pb.MonoFSRouterClient
	token   string
	timeout time.Duration
	seq     atomic.Uint64
}

func NewMonoFSStore(ctx context.Context, cfg MonoFSConfig) (*MonoFSStore, error) {
	if strings.TrimSpace(cfg.RouterAddr) == "" {
		return nil, errors.New("atlas monofs: RouterAddr is required")
	}
	if strings.TrimSpace(cfg.Token) == "" {
		return nil, errors.New("atlas monofs: Token is required")
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 15 * time.Second
	}
	var dialOpt grpc.DialOption
	if cfg.Insecure {
		dialOpt = grpc.WithTransportCredentials(insecure.NewCredentials())
	} else {
		tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: cfg.ServerName}
		if cfg.CAFile != "" {
			raw, err := os.ReadFile(cfg.CAFile)
			if err != nil {
				return nil, fmt.Errorf("atlas monofs: read CA: %w", err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(raw) {
				return nil, errors.New("atlas monofs: CA file has no certificates")
			}
			tlsCfg.RootCAs = pool
		}
		if cfg.CertFile != "" || cfg.KeyFile != "" {
			if cfg.CertFile == "" || cfg.KeyFile == "" {
				return nil, errors.New("atlas monofs: client cert and key must be set together")
			}
			pair, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
			if err != nil {
				return nil, fmt.Errorf("atlas monofs: load keypair: %w", err)
			}
			tlsCfg.Certificates = []tls.Certificate{pair}
		}
		tlsCfg, err := pqtls.Apply(tlsCfg)
		if err != nil {
			return nil, fmt.Errorf("atlas monofs: pqc tls: %w", err)
		}
		dialOpt = grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg))
	}
	conn, err := grpc.NewClient(cfg.RouterAddr, dialOpt)
	if err != nil {
		return nil, err
	}
	return &MonoFSStore{
		conn:    conn,
		client:  pb.NewMonoFSRouterClient(conn),
		token:   cfg.Token,
		timeout: cfg.Timeout,
	}, nil
}

func (s *MonoFSStore) Close() error {
	if s != nil && s.conn != nil {
		return s.conn.Close()
	}
	return nil
}

func (s *MonoFSStore) ctxWithTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	timeout := s.timeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	return context.WithTimeout(ctx, timeout)
}

// callCtx attaches both the GuardianPath RPC token field and the router's
// bearer authorization metadata. Policy-enforcing routers reject gRPC calls
// without the bearer metadata even when the request body carries GuardianToken.
func (s *MonoFSStore) callCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	callCtx, cancel := s.ctxWithTimeout(ctx)
	callCtx = metadata.AppendToOutgoingContext(callCtx, "authorization", "Bearer "+s.token)
	return callCtx, cancel
}

func (s *MonoFSStore) logicalPath(rel string) string {
	return "/atlas/v1/" + strings.TrimPrefix(rel, "/")
}

func mapMonoFSErr(err error, rel string) error {
	if err == nil {
		return nil
	}
	switch status.Code(err) {
	case codes.NotFound:
		return fmt.Errorf("%w: %s", ErrNotFound, rel)
	case codes.AlreadyExists, codes.FailedPrecondition, codes.Aborted:
		return fmt.Errorf("%w: %s: %v", ErrVersionConflict, rel, err)
	case codes.InvalidArgument:
		return fmt.Errorf("%w: %s: %v", ErrInvalidPath, rel, err)
	default:
		return err
	}
}

func (s *MonoFSStore) Get(ctx context.Context, p string) (VersionedObject, error) {
	if err := ctx.Err(); err != nil {
		return VersionedObject{}, err
	}
	rel, err := normalizePath(p)
	if err != nil {
		return VersionedObject{}, err
	}
	callCtx, cancel := s.callCtx(ctx)
	defer cancel()
	resp, err := s.client.ReadGuardianPath(callCtx, &pb.ReadGuardianPathRequest{
		GuardianToken: s.token,
		LogicalPath:   s.logicalPath(rel),
	})
	if err != nil {
		return VersionedObject{}, mapMonoFSErr(err, rel)
	}
	if !resp.GetFound() {
		return VersionedObject{}, fmt.Errorf("%w: %s", ErrNotFound, rel)
	}
	updated := time.Unix(resp.GetVersion().GetCommittedAt(), 0).UTC()
	return VersionedObject{
		Path:      "/atlas/v1/" + rel,
		Content:   append([]byte(nil), resp.GetContent()...),
		VersionID: resp.GetVersion().GetVersionId(),
		UpdatedAt: updated,
	}, nil
}

func (s *MonoFSStore) Put(ctx context.Context, p string, data []byte, expectedVersionID string, mc MutationContext) (VersionedObject, error) {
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
	obj, err := s.putRaw(ctx, rel, data, expectedVersionID, mc)
	if err != nil {
		return VersionedObject{}, err
	}
	if rel != auditPath && !strings.HasPrefix(rel, ".audit/") {
		rec := MutationRecord{
			Timestamp:         obj.UpdatedAt,
			Op:                "put",
			Path:              "/atlas/v1/" + rel,
			ExpectedVersionID: expectedVersionID,
			NewVersionID:      obj.VersionID,
			PrincipalID:       mc.PrincipalID,
			Reason:            mc.Reason,
			CorrelationID:     mc.CorrelationID,
		}
		if err := s.appendAudit(ctx, rec); err != nil {
			return VersionedObject{}, err
		}
	}
	return obj, nil
}

func (s *MonoFSStore) putRaw(ctx context.Context, rel string, data []byte, expectedVersionID string, mc MutationContext) (VersionedObject, error) {
	expected := expectedVersionID
	if expected == "" {
		expected = "absent"
	}
	callCtx, cancel := s.callCtx(ctx)
	defer cancel()
	resp, err := s.client.UpsertGuardianPaths(callCtx, &pb.UpsertGuardianPathsRequest{
		GuardianToken: s.token,
		Writes: []*pb.GuardianPathWrite{{
			LogicalPath:       s.logicalPath(rel),
			Content:           append([]byte(nil), data...),
			ExpectedVersionId: expected,
		}},
		Context: &pb.GuardianMutationContext{
			PrincipalId:   mc.PrincipalID,
			Reason:        mc.Reason,
			CorrelationId: mc.CorrelationID,
		},
	})
	if err != nil {
		return VersionedObject{}, mapMonoFSErr(err, rel)
	}
	if !resp.GetSuccess() {
		return VersionedObject{}, fmt.Errorf("atlas monofs: put %s rejected: %s", rel, resp.GetMessage())
	}
	versionID := ""
	committedAt := time.Now().UTC()
	if len(resp.GetVersions()) > 0 {
		versionID = resp.GetVersions()[0].GetVersionId()
		committedAt = time.Unix(resp.GetVersions()[0].GetCommittedAt(), 0).UTC()
	}
	return VersionedObject{
		Path:      "/atlas/v1/" + rel,
		Content:   append([]byte(nil), data...),
		VersionID: versionID,
		UpdatedAt: committedAt,
	}, nil
}

func (s *MonoFSStore) Delete(ctx context.Context, p string, expectedVersionID string, mc MutationContext) error {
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
	if expectedVersionID == "" {
		// Match FSStore semantics: a delete without an expected version is a
		// conflict if the object exists (use CAS for all mutations).
		obj, getErr := s.Get(ctx, rel)
		if getErr != nil {
			return getErr
		}
		if obj.VersionID != "" {
			return fmt.Errorf("%w: delete %s requires expected version %q", ErrVersionConflict, rel, obj.VersionID)
		}
	}
	callCtx, cancel := s.callCtx(ctx)
	defer cancel()
	resp, err := s.client.DeleteGuardianPaths(callCtx, &pb.DeleteGuardianPathsRequest{
		GuardianToken: s.token,
		Deletes: []*pb.GuardianPathDelete{{
			LogicalPath:       s.logicalPath(rel),
			ExpectedVersionId: expectedVersionID,
		}},
		Context: &pb.GuardianMutationContext{
			PrincipalId:   mc.PrincipalID,
			Reason:        mc.Reason,
			CorrelationId: mc.CorrelationID,
		},
	})
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return fmt.Errorf("%w: %s", ErrNotFound, rel)
		}
		return mapMonoFSErr(err, rel)
	}
	if !resp.GetSuccess() {
		return fmt.Errorf("atlas monofs: delete %s rejected: %s", rel, resp.GetMessage())
	}
	now := time.Now().UTC()
	if rel != auditPath && !strings.HasPrefix(rel, ".audit/") {
		if err := s.appendAudit(ctx, MutationRecord{
			Timestamp:         now,
			Op:                "delete",
			Path:              "/atlas/v1/" + rel,
			ExpectedVersionID: expectedVersionID,
			PrincipalID:       mc.PrincipalID,
			Reason:            mc.Reason,
			CorrelationID:     mc.CorrelationID,
		}); err != nil {
			return err
		}
	}
	return nil
}

func (s *MonoFSStore) listRaw(ctx context.Context, logicalPrefix string, limit int32) ([]*pb.GuardianFileVersion, error) {
	callCtx, cancel := s.callCtx(ctx)
	defer cancel()
	resp, err := s.client.ListGuardianPaths(callCtx, &pb.ListGuardianPathsRequest{
		GuardianToken: s.token,
		LogicalPrefix: logicalPrefix,
		Limit:         limit,
	})
	if err != nil {
		return nil, err
	}
	return resp.GetVersions(), nil
}

func (s *MonoFSStore) List(ctx context.Context, prefix string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	prefix = strings.TrimSpace(strings.ReplaceAll(prefix, "\\", "/"))
	prefix = strings.TrimPrefix(prefix, "/")
	prefix = strings.TrimPrefix(prefix, "atlas/v1/")
	prefix = strings.Trim(prefix, "/")
	logicalPrefix := "/atlas/v1"
	if prefix != "" {
		logicalPrefix = "/atlas/v1/" + prefix
	}
	versions, err := s.listRaw(ctx, logicalPrefix, 5000)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, nil
		}
		return nil, err
	}
	var out []string
	seen := map[string]bool{}
	for _, v := range versions {
		if v == nil || v.GetTombstone() {
			continue
		}
		lp := strings.TrimPrefix(v.GetLogicalPath(), "/atlas/v1/")
		if lp == v.GetLogicalPath() || strings.HasPrefix(lp, ".audit/") {
			continue
		}
		if prefix != "" && lp != prefix && !strings.HasPrefix(lp, prefix+"/") {
			continue
		}
		if !seen[lp] {
			seen[lp] = true
			out = append(out, lp)
		}
	}
	sort.Strings(out)
	return out, nil
}

func (s *MonoFSStore) appendAudit(ctx context.Context, rec MutationRecord) error {
	data, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	lastVersion := rec.Path
	if base := path.Base(lastVersion); base != "" {
		lastVersion = base
	}
	name := fmt.Sprintf(".audit/%020d-%06d-%s.json", rec.Timestamp.UTC().UnixNano(), s.seq.Add(1), sanitizeAuditPart(lastVersion))
	mc := MutationContext{PrincipalID: "system:atlas-store", Reason: "append mutation audit"}
	_, err = s.putRaw(ctx, name, data, "", mc)
	return err
}

func sanitizeAuditPart(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return "event"
	}
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() > 48 {
		return b.String()[:48]
	}
	return b.String()
}

func (s *MonoFSStore) AuditLog(ctx context.Context, limit int) ([]MutationRecord, error) {
	versions, err := s.listRaw(ctx, "/atlas/v1/.audit", 5000)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, nil
		}
		return nil, err
	}
	var paths []string
	for _, v := range versions {
		if v == nil || v.GetTombstone() {
			continue
		}
		lp := strings.TrimPrefix(v.GetLogicalPath(), "/atlas/v1/")
		if strings.HasPrefix(lp, ".audit/") {
			paths = append(paths, lp)
		}
	}
	sort.Strings(paths)
	var records []MutationRecord
	for _, p := range paths {
		obj, err := s.Get(ctx, p)
		if err != nil {
			continue
		}
		var rec MutationRecord
		if err := json.Unmarshal(obj.Content, &rec); err == nil {
			records = append(records, rec)
		}
	}
	sort.Slice(records, func(i, j int) bool { return records[i].Timestamp.Before(records[j].Timestamp) })
	if limit > 0 && len(records) > limit {
		records = records[len(records)-limit:]
	}
	return records, nil
}

// OpenFromEnv selects the MonoFS gRPC backend when ATLAS_MONOFS_ROUTER is set,
// otherwise the local MonoFS-layout filesystem backend rooted at root.
func OpenFromEnv(root string) (Store, func() error, error) {
	if strings.TrimSpace(root) == "" {
		root = DefaultRoot
	}
	router := strings.TrimSpace(os.Getenv("ATLAS_MONOFS_ROUTER"))
	if router == "" {
		return NewFS(root), func() error { return nil }, nil
	}
	token := firstEnv("ATLAS_MONOFS_TOKEN", "MONOFS_TOKEN", "GUARDIAN_MONOFS_TOKEN")
	if token == "" {
		return nil, nil, errors.New("atlas monofs: ATLAS_MONOFS_TOKEN/MONOFS_TOKEN is required")
	}
	allowPlaintext := envBool("ATLAS_MONOFS_ALLOW_PLAINTEXT") || envBool("GUARDIAN_MONOFS_ALLOW_PLAINTEXT")
	caFile := firstEnv("ATLAS_MONOFS_TLS_CA_FILE", "GUARDIAN_MONOFS_TLS_CA_FILE")
	certFile := firstEnv("ATLAS_MONOFS_TLS_CLIENT_CERT_FILE", "GUARDIAN_MONOFS_TLS_CLIENT_CERT_FILE")
	keyFile := firstEnv("ATLAS_MONOFS_TLS_CLIENT_KEY_FILE", "GUARDIAN_MONOFS_TLS_CLIENT_KEY_FILE")
	serverName := firstEnv("ATLAS_MONOFS_TLS_SERVER_NAME", "GUARDIAN_MONOFS_TLS_SERVER_NAME")
	if caFile == "" && certFile == "" && keyFile == "" {
		if mode := strings.ToLower(strings.TrimSpace(os.Getenv("STRATA_TLS_MODE"))); mode != "" && mode != "off" {
			caFile = os.Getenv("STRATA_TLS_CA_FILE")
			certFile = os.Getenv("STRATA_TLS_CERT_FILE")
			keyFile = os.Getenv("STRATA_TLS_KEY_FILE")
			if serverName == "" {
				serverName = os.Getenv("STRATA_TLS_SERVER_NAME")
			}
		}
	}
	insecureTransport := allowPlaintext && caFile == "" && certFile == ""
	st, err := NewMonoFSStore(context.Background(), MonoFSConfig{
		RouterAddr: router,
		Token:      token,
		Insecure:   insecureTransport,
		CAFile:     caFile,
		CertFile:   certFile,
		KeyFile:    keyFile,
		ServerName: serverName,
	})
	if err != nil {
		return nil, nil, err
	}
	return st, st.Close, nil
}

func firstEnv(keys ...string) string {
	for _, key := range keys {
		if v := strings.TrimSpace(os.Getenv(key)); v != "" {
			return v
		}
	}
	return ""
}

// FirstEnv and EnvBool are exported for callers (atlasd replication mirror)
// that open a second MonoFS transport from the same env conventions.
func FirstEnv(keys ...string) string { return firstEnv(keys...) }

func EnvBool(key string) bool { return envBool(key) }

func envBool(key string) bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(key))) {
	case "1", "true", "yes", "on", "enabled":
		return true
	}
	return false
}

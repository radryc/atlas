package store

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	pb "github.com/radryc/monofs/api/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// fakeGuardianRouter implements the subset of MonoFSRouter RPCs used by
// MonoFSStore with CAS versioning and prefix listing.
type fakeGuardianRouter struct {
	pb.UnimplementedMonoFSRouterServer
	mu      sync.Mutex
	objects map[string]fakeObject
	seq     int64
}

type fakeObject struct {
	content string
	version string
	updated time.Time
}

func (f *fakeGuardianRouter) ReadGuardianPath(_ context.Context, req *pb.ReadGuardianPathRequest) (*pb.ReadGuardianPathResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	obj, ok := f.objects[req.GetLogicalPath()]
	if !ok {
		return &pb.ReadGuardianPathResponse{Found: false}, nil
	}
	return &pb.ReadGuardianPathResponse{
		Found:   true,
		Content: []byte(obj.content),
		Version: &pb.GuardianFileVersion{LogicalPath: req.GetLogicalPath(), VersionId: obj.version, CommittedAt: obj.updated.Unix()},
	}, nil
}

func (f *fakeGuardianRouter) UpsertGuardianPaths(_ context.Context, req *pb.UpsertGuardianPathsRequest) (*pb.UpsertGuardianPathsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	versions := make([]*pb.GuardianFileVersion, 0, len(req.GetWrites()))
	for _, w := range req.GetWrites() {
		lp := w.GetLogicalPath()
		cur, exists := f.objects[lp]
		expected := w.GetExpectedVersionId()
		switch expected {
		case "":
		case "absent":
			if exists {
				return nil, status.Error(codes.AlreadyExists, "exists")
			}
		default:
			if !exists || cur.version != expected {
				return nil, status.Error(codes.FailedPrecondition, "version mismatch")
			}
		}
		f.seq++
		v := "v" + time.Unix(f.seq, 0).UTC().Format("150405") + "-" + expected
		now := time.Unix(1700000000+f.seq, 0).UTC()
		f.objects[lp] = fakeObject{content: string(w.GetContent()), version: v, updated: now}
		versions = append(versions, &pb.GuardianFileVersion{LogicalPath: lp, VersionId: v, CommittedAt: now.Unix()})
	}
	return &pb.UpsertGuardianPathsResponse{Success: true, Versions: versions}, nil
}

func (f *fakeGuardianRouter) DeleteGuardianPaths(_ context.Context, req *pb.DeleteGuardianPathsRequest) (*pb.DeleteGuardianPathsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, d := range req.GetDeletes() {
		lp := d.GetLogicalPath()
		cur, exists := f.objects[lp]
		if !exists {
			return nil, status.Error(codes.NotFound, "not found")
		}
		if d.GetExpectedVersionId() != "" && d.GetExpectedVersionId() != cur.version {
			return nil, status.Error(codes.FailedPrecondition, "version mismatch")
		}
		delete(f.objects, lp)
	}
	return &pb.DeleteGuardianPathsResponse{Success: true}, nil
}

func (f *fakeGuardianRouter) ListGuardianPaths(_ context.Context, req *pb.ListGuardianPathsRequest) (*pb.ListGuardianPathsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	prefix := req.GetLogicalPrefix()
	var versions []*pb.GuardianFileVersion
	for lp, obj := range f.objects {
		if lp == prefix || len(lp) > len(prefix) && lp[:len(prefix)] == prefix && (lp[len(prefix)] == '/' || prefix[len(prefix)-1] == '/') {
			versions = append(versions, &pb.GuardianFileVersion{LogicalPath: lp, VersionId: obj.version, CommittedAt: obj.updated.Unix()})
		}
	}
	return &pb.ListGuardianPathsResponse{Versions: versions}, nil
}

func TestMonoFSStoreCASListAudit(t *testing.T) {
	ctx := context.Background()
	router := &fakeGuardianRouter{objects: map[string]fakeObject{}}
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	pb.RegisterMonoFSRouterServer(srv, router)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	st := &MonoFSStore{conn: conn, client: pb.NewMonoFSRouterClient(conn), token: "tok", timeout: 5 * time.Second}
	mc := MutationContext{PrincipalID: "tester", Reason: "test", CorrelationID: "c1"}

	if _, err := st.Put(ctx, "pools/aws-eu.yaml", []byte("v1"), "", mc); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := st.Put(ctx, "pools/aws-eu.yaml", []byte("v2"), "", mc); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("create on existing should conflict: %v", err)
	}
	obj, err := st.Get(ctx, "pools/aws-eu.yaml")
	if err != nil || string(obj.Content) != "v1" {
		t.Fatalf("get = %+v err=%v", obj, err)
	}
	updated, err := st.Put(ctx, "pools/aws-eu.yaml", []byte("v2"), obj.VersionID, mc)
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	if updated.VersionID == "" || updated.VersionID == obj.VersionID {
		t.Fatalf("version not advanced: old=%q new=%q", obj.VersionID, updated.VersionID)
	}
	if _, err := st.Put(ctx, "workloads/acme/prod/checkout.yaml", []byte("workload"), "", mc); err != nil {
		t.Fatal(err)
	}
	paths, err := st.List(ctx, "pools/")
	if err != nil || len(paths) != 1 || paths[0] != "pools/aws-eu.yaml" {
		t.Fatalf("List pools = %v err=%v", paths, err)
	}
	all, err := st.List(ctx, "")
	if err != nil || len(all) != 2 {
		t.Fatalf("List all = %v err=%v", all, err)
	}
	if err := st.Delete(ctx, "pools/aws-eu.yaml", "bogus", mc); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("wrong expected delete = %v", err)
	}
	if err := st.Delete(ctx, "pools/aws-eu.yaml", updated.VersionID, mc); err != nil {
		t.Fatalf("delete = %v", err)
	}
	if _, err := st.Get(ctx, "pools/aws-eu.yaml"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("get deleted = %v", err)
	}
	audit, err := st.AuditLog(ctx, 0)
	if err != nil || len(audit) < 4 {
		t.Fatalf("audit = %+v err=%v", audit, err)
	}
	if audit[len(audit)-1].Op != "delete" || audit[0].PrincipalID != "tester" {
		t.Fatalf("unexpected audit records: %+v", audit)
	}
	raw, _ := json.Marshal(audit[0])
	if len(raw) == 0 {
		t.Fatal("empty audit json")
	}
}

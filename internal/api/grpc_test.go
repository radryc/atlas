package api

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/radryc/atlas/internal/control"
	"github.com/radryc/atlas/internal/store"
	atlasv1 "github.com/radryc/atlas/pkg/proto/atlas/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestGRPCReportSupplyAndAckPlan(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	st := store.NewFS(t.TempDir())
	resources := apiTestResources(now)
	// Seed pool/poolset/rate/workload directly in the store.
	mc := store.MutationContext{PrincipalID: "test", Reason: "seed"}
	for path, value := range map[string]any{
		store.PoolPath("aws-eu"):                       resources["pool"],
		store.PoolSetPath("prod-eu"):                   resources["poolset"],
		store.RatePath("aws-eu"):                       resources["rate"],
		store.WorkloadPath("acme", "prod", "checkout"): resources["workload"],
	} {
		if _, err := store.PutYAML(ctx, st, path, value, "", mc); err != nil {
			t.Fatalf("seed %s: %v", path, err)
		}
	}
	ctrl := control.New(st)
	ctrl.SetNow(func() time.Time { return now })

	lis := bufconn.Listen(1 << 20)
	grpcSrv := grpc.NewServer()
	atlasv1.RegisterAtlasControlServer(grpcSrv, NewGRPCServer(ctrl))
	go func() { _ = grpcSrv.Serve(lis) }()
	defer grpcSrv.Stop()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := atlasv1.NewAtlasControlClient(conn)
	stream, err := client.ReportSupply(ctx)
	if err != nil {
		t.Fatal(err)
	}
	snap := &atlasv1.SupplySnapshot{
		Pool: "aws-eu", ClusterName: "cluster-aws", ObservedAt: timestamppb.New(now),
		AllocatableCpuMillicores: 5000, RequestedCpuMillicores: 1000,
		AllocatableMemBytes: 5 << 30, RequestedMemBytes: 1 << 30,
		Workloads: []*atlasv1.WorkloadSupply{{
			Tenant: "acme", Partition: "prod", Service: "checkout",
			DesiredReplicas: 3, ReadyReplicas: 1, ObservedReleases: []string{"v1"},
		}},
	}
	if err := stream.Send(snap); err != nil {
		t.Fatalf("send supply: %v", err)
	}
	plan, err := stream.Recv()
	if err != nil {
		t.Fatalf("recv plan: %v", err)
	}
	if plan.GetEpoch() != 1 || plan.GetWorkloadKey() != "acme/prod/checkout" {
		t.Fatalf("unexpected plan: %+v", plan)
	}
	if len(plan.GetAllocations()) != 1 || plan.GetAllocations()[0].GetPool() != "aws-eu" {
		t.Fatalf("unexpected allocations: %+v", plan.GetAllocations())
	}

	ack, err := client.AckPlan(ctx, &atlasv1.PlanAck{Epoch: 0, WorkloadKey: "acme/prod/checkout"})
	if err == nil || ack != nil {
		t.Fatalf("invalid ack should fail: %+v %v", ack, err)
	}
	ack, err = client.AckPlan(ctx, &atlasv1.PlanAck{Epoch: 2, WorkloadKey: "acme/prod/checkout", Status: atlasv1.AckStatus_APPLIED})
	if err != nil || !ack.GetAccepted() || ack.GetCurrentEpoch() != 1 {
		t.Fatalf("ack epoch 2 failed: %+v %v", ack, err)
	}
	ack, err = client.AckPlan(ctx, &atlasv1.PlanAck{Epoch: 1, WorkloadKey: "acme/prod/checkout", Status: atlasv1.AckStatus_APPLIED})
	if err != nil || !ack.GetAccepted() {
		t.Fatalf("ack epoch 1 failed: %+v %v", ack, err)
	}
}

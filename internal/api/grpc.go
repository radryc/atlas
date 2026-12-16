package api

import (
	"context"
	"errors"
	"io"
	"log"
	"sync"
	"time"

	"github.com/radryc/atlas/internal/control"
	"github.com/radryc/atlas/internal/domain"
	atlasv1 "github.com/radryc/atlas/pkg/proto/atlas/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type GRPCServer struct {
	atlasv1.UnimplementedAtlasControlServer
	Controller *control.Controller

	mu   sync.Mutex
	acks map[string]int64
}

func NewGRPCServer(ctrl *control.Controller) *GRPCServer {
	return &GRPCServer{Controller: ctrl, acks: map[string]int64{}}
}

func (s *GRPCServer) ReportSupply(stream atlasv1.AtlasControl_ReportSupplyServer) error {
	ctx := stream.Context()
	planCh, cancel := s.Controller.Subscribe()
	defer cancel()

	// Send the current effective plans immediately so reconnecting or newly
	// started agents do not have to wait for the next placement change.
	for _, key := range s.Controller.CurrentPlans() {
		if plan, ok := s.Controller.CurrentPlan(key); ok {
			if err := stream.Send(placementPlanToProto(plan)); err != nil {
				return err
			}
		}
	}

	sendErr := make(chan error, 1)
	go func() {
		for {
			select {
			case <-ctx.Done():
				sendErr <- ctx.Err()
				return
			case plan, ok := <-planCh:
				if !ok {
					sendErr <- nil
					return
				}
				pb := placementPlanToProto(plan)
				if err := stream.Send(pb); err != nil {
					sendErr <- err
					return
				}
			}
		}
	}()

	recvErr := make(chan error, 1)
	go func() {
		for {
			pb, err := stream.Recv()
			if err != nil {
				if errors.Is(err, io.EOF) {
					recvErr <- nil
				} else {
					recvErr <- err
				}
				return
			}
			snap, err := supplyFromProto(pb)
			if err != nil {
				recvErr <- status.Errorf(codes.InvalidArgument, "invalid supply snapshot: %v", err)
				return
			}
			if err := s.Controller.UpsertSupply(ctx, snap); err != nil {
				recvErr <- status.Errorf(codes.InvalidArgument, "upsert supply: %v", err)
				return
			}
			// Detach from the agent stream context: the plan is persisted and
			// fanned out even if the peer disconnects while timeline emission
			// or replication is still in flight.
			rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			_, err = s.Controller.ReconcileAll(rctx)
			cancel()
			if err != nil {
				log.Printf("atlasd: reconcile after supply %s failed: %v", snap.Pool, err)
			}
		}
	}()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-recvErr:
		return err
	case err := <-sendErr:
		if err == nil {
			return nil
		}
		return err
	}
}

func (s *GRPCServer) ReportGatewayUsage(stream atlasv1.AtlasControl_ReportGatewayUsageServer) error {
	ctx := stream.Context()
	for {
		batch, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		events := make([]control.GatewayUsageEvent, 0, len(batch.GetUsage()))
		for _, ev := range batch.GetUsage() {
			ts := time.Time{}
			if ev.GetTimestamp() != nil {
				ts = ev.GetTimestamp().AsTime()
			}
			events = append(events, control.GatewayUsageEvent{
				GatewayID:    batch.GetGatewayId(),
				KeyID:        ev.GetKeyId(),
				Tenant:       ev.GetTenant(),
				Partition:    ev.GetPartition(),
				Pool:         ev.GetPool(),
				Model:        ev.GetModel(),
				InputTokens:  ev.GetInputTokens(),
				OutputTokens: ev.GetOutputTokens(),
				CostUSD:      ev.GetCostUsd(),
				StatusCode:   int(ev.GetStatusCode()),
				Timestamp:    ts,
			})
		}
		if err := s.Controller.RecordGatewayUsage(ctx, events); err != nil {
			return status.Errorf(codes.Internal, "record usage: %v", err)
		}
		plan := &atlasv1.APIPoolPlan{
			Epoch:         time.Now().UTC().UnixNano(),
			CooldownPools: s.Controller.ActiveCooldowns(),
		}
		if err := stream.Send(plan); err != nil {
			return err
		}
	}
}

func (s *GRPCServer) AckPlan(ctx context.Context, req *atlasv1.PlanAck) (*atlasv1.AckResponse, error) {
	if req.GetEpoch() <= 0 || req.GetWorkloadKey() == "" {
		return nil, status.Error(codes.InvalidArgument, "epoch and workload_key are required")
	}
	current := int64(0)
	if plan, ok := s.Controller.CurrentPlan(req.GetWorkloadKey()); ok {
		current = plan.Epoch
	}
	resp := &atlasv1.AckResponse{CurrentEpoch: current}
	if current > 0 && req.GetEpoch() < current {
		resp.Accepted = false
		resp.Message = "rejected stale epoch"
		return resp, nil
	}
	if req.GetStatus() == atlasv1.AckStatus_REJECTED_STALE_EPOCH {
		resp.Accepted = false
		resp.Message = "agent rejected stale epoch"
		return resp, nil
	}
	resp.Accepted = true
	resp.Message = "ack recorded"
	s.mu.Lock()
	s.acks[req.GetWorkloadKey()] = req.GetEpoch()
	s.mu.Unlock()
	return resp, nil
}

func supplyFromProto(pb *atlasv1.SupplySnapshot) (domain.SupplySnapshot, error) {
	snap := domain.SupplySnapshot{
		Pool:                  pb.GetPool(),
		ClusterName:           pb.GetClusterName(),
		AllocatableCPU:        pb.GetAllocatableCpuMillicores(),
		RequestedCPU:          pb.GetRequestedCpuMillicores(),
		AllocatableMemBytes:   pb.GetAllocatableMemBytes(),
		RequestedMemBytes:     pb.GetRequestedMemBytes(),
		AllocatableAccel:      int(pb.GetAllocatableAccel()),
		RequestedAccel:        int(pb.GetRequestedAccel()),
		StockoutSignals:       append([]string(nil), pb.GetStockoutSignals()...),
		PreemptionNotices:     int(pb.GetPreemptionNotices()),
		MeasuredRTTFromHomeMs: map[string]float64{},
	}
	if pb.GetObservedAt() != nil {
		snap.ObservedAt = pb.GetObservedAt().AsTime()
	}
	for k, v := range pb.GetMeasuredRttFromHomeMs() {
		snap.MeasuredRTTFromHomeMs[k] = v
	}
	for _, w := range pb.GetWorkloads() {
		snap.Workloads = append(snap.Workloads, domain.WorkloadSupply{
			Tenant:            w.GetTenant(),
			Partition:         w.GetPartition(),
			Service:           w.GetService(),
			DesiredReplicas:   int(w.GetDesiredReplicas()),
			ReadyReplicas:     int(w.GetReadyReplicas()),
			PendingReplicas:   int(w.GetPendingReplicas()),
			MaxPendingAgeSec:  int(w.GetMaxPendingAgeSec()),
			ObservedReleases:  append([]string(nil), w.GetObservedReleases()...),
			AvgCPUUtilization: w.GetAvgCpuUtilization(),
			AvgMemUtilization: w.GetAvgMemUtilization(),
			P99LatencyMs:      w.GetP99LatencyMs(),
			Error5xxRate:      w.GetError_5XxRate(),
			Error429Rate:      w.GetError_429Rate(),
			QueueDepth:        w.GetQueueDepth(),
		})
	}
	return snap, snap.Validate()
}

func placementPlanToProto(plan domain.PlacementPlan) *atlasv1.PlacementPlan {
	pb := &atlasv1.PlacementPlan{
		Epoch:       plan.Epoch,
		WorkloadKey: plan.WorkloadKey,
		GeneratedAt: timestamppb.New(plan.GeneratedAt),
		DwellUntil:  timestamppb.New(plan.DwellUntil),
		State:       plan.State,
		Trace:       decisionTraceToProto(plan.Trace),
	}
	for _, a := range plan.Allocations {
		pb.Allocations = append(pb.Allocations, &atlasv1.PoolAllocation{
			Pool:           a.Pool,
			TargetReplicas: int32(a.TargetReplicas),
			TrafficWeight:  int32(a.TrafficWeight),
			State:          string(a.State),
			EstHourlyUsd:   a.EstHourlyUSD,
		})
	}
	return pb
}

func decisionTraceToProto(trace domain.DecisionTrace) *atlasv1.DecisionTrace {
	pb := &atlasv1.DecisionTrace{
		Epoch:             trace.Epoch,
		Timestamp:         timestamppb.New(trace.Timestamp),
		Trigger:           trace.Trigger,
		ExpectedRelease:   trace.ExpectedRelease,
		EstimatedSpendUsd: trace.EstimatedSpendUSD,
		Summary:           trace.Summary,
	}
	for _, c := range trace.Candidates {
		pb.Candidates = append(pb.Candidates, &atlasv1.CandidateScore{
			Pool:             c.Pool,
			Accepted:         c.Accepted,
			RejectionReason:  string(c.RejectionReason),
			RejectionDetail:  c.RejectionDetail,
			ComputeCostUsd:   c.ComputeCostUSD,
			EgressCostUsd:    c.EgressCostUSD,
			RttPenalty:       c.RTTPenalty,
			ColdStartPenalty: c.ColdStartPenalty,
			CommitmentBonus:  c.CommitmentBonus,
			TotalScore:       c.TotalScore,
		})
	}
	return pb
}

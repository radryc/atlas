package agent

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/radryc/atlas/internal/domain"
	atlasv1 "github.com/radryc/atlas/pkg/proto/atlas/v1"
	"github.com/radryc/monofs/pkg/pqtls"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type GRPCStream struct {
	conn   *grpc.ClientConn
	stream atlasv1.AtlasControl_ReportSupplyClient
	cancel context.CancelFunc
}

type GRPCConfig struct {
	Addr             string
	CertFile         string
	KeyFile          string
	CAFile           string
	ServerName       string
	AllowedSPIFFEIDs []string
}

func OpenGRPCStream(ctx context.Context, cfg GRPCConfig) (*GRPCStream, error) {
	if strings.TrimSpace(cfg.Addr) == "" {
		return nil, errors.New("agent: atlasd address is required")
	}
	var dialOpt grpc.DialOption
	if cfg.CertFile != "" || cfg.CAFile != "" || cfg.KeyFile != "" {
		tlsCfg, err := buildClientTLS(cfg)
		if err != nil {
			return nil, err
		}
		dialOpt = grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg))
	} else {
		dialOpt = grpc.WithTransportCredentials(insecure.NewCredentials())
	}
	conn, err := grpc.NewClient(cfg.Addr, dialOpt)
	if err != nil {
		return nil, err
	}
	streamCtx, cancel := context.WithCancel(ctx)
	client := atlasv1.NewAtlasControlClient(conn)
	stream, err := client.ReportSupply(streamCtx)
	if err != nil {
		cancel()
		_ = conn.Close()
		return nil, err
	}
	return &GRPCStream{conn: conn, stream: stream, cancel: cancel}, nil
}

func buildClientTLS(cfg GRPCConfig) (*tls.Config, error) {
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: cfg.ServerName}
	if cfg.CAFile != "" {
		raw, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("agent: read CA: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(raw) {
			return nil, errors.New("agent: CA file has no certificates")
		}
		tlsCfg.RootCAs = pool
	}
	if cfg.CertFile != "" || cfg.KeyFile != "" {
		if cfg.CertFile == "" || cfg.KeyFile == "" {
			return nil, errors.New("agent: client cert and key must be set together")
		}
		pair, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("agent: load client keypair: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{pair}
	}
	if len(cfg.AllowedSPIFFEIDs) > 0 {
		allowed := map[string]bool{}
		for _, id := range cfg.AllowedSPIFFEIDs {
			allowed[id] = true
		}
		tlsCfg.VerifyPeerCertificate = func(_ [][]byte, chains [][]*x509.Certificate) error {
			if len(chains) == 0 || len(chains[0]) == 0 {
				return errors.New("agent: no peer certificate chain")
			}
			for _, uri := range chains[0][0].URIs {
				if allowed[uri.String()] {
					return nil
				}
			}
			return errors.New("agent: peer SPIFFE ID not allowed")
		}
	}
	return pqtls.Apply(tlsCfg)
}

func (s *GRPCStream) Close() error {
	if s.cancel != nil {
		s.cancel()
	}
	if s.stream != nil {
		_ = s.stream.CloseSend()
	}
	if s.conn != nil {
		return s.conn.Close()
	}
	return nil
}

func (s *GRPCStream) SendSnapshot(ctx context.Context, snap domain.SupplySnapshot) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	pb := &atlasv1.SupplySnapshot{
		Pool:                     snap.Pool,
		ClusterName:              snap.ClusterName,
		ObservedAt:               timestamppb.New(snap.ObservedAt),
		AllocatableCpuMillicores: snap.AllocatableCPU,
		RequestedCpuMillicores:   snap.RequestedCPU,
		AllocatableMemBytes:      snap.AllocatableMemBytes,
		RequestedMemBytes:        snap.RequestedMemBytes,
		AllocatableAccel:         int32(snap.AllocatableAccel),
		RequestedAccel:           int32(snap.RequestedAccel),
		StockoutSignals:          append([]string(nil), snap.StockoutSignals...),
		PreemptionNotices:        int32(snap.PreemptionNotices),
		MeasuredRttFromHomeMs:    map[string]float64{},
	}
	for k, v := range snap.MeasuredRTTFromHomeMs {
		pb.MeasuredRttFromHomeMs[k] = v
	}
	for _, w := range snap.Workloads {
		pb.Workloads = append(pb.Workloads, &atlasv1.WorkloadSupply{
			Tenant:            w.Tenant,
			Partition:         w.Partition,
			Service:           w.Service,
			DesiredReplicas:   int32(w.DesiredReplicas),
			ReadyReplicas:     int32(w.ReadyReplicas),
			PendingReplicas:   int32(w.PendingReplicas),
			MaxPendingAgeSec:  int32(w.MaxPendingAgeSec),
			ObservedReleases:  append([]string(nil), w.ObservedReleases...),
			AvgCpuUtilization: w.AvgCPUUtilization,
			AvgMemUtilization: w.AvgMemUtilization,
			P99LatencyMs:      w.P99LatencyMs,
			Error_5XxRate:     w.Error5xxRate,
			Error_429Rate:     w.Error429Rate,
			QueueDepth:        w.QueueDepth,
		})
	}
	return s.stream.Send(pb)
}

func (s *GRPCStream) RecvPlan(ctx context.Context) (*domain.PlacementPlan, error) {
	type result struct {
		plan *domain.PlacementPlan
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		pb, err := s.stream.Recv()
		if err != nil {
			ch <- result{err: err}
			return
		}
		ch <- result{plan: planFromProto(pb)}
	}()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case r := <-ch:
		return r.plan, r.err
	}
}

func planFromProto(pb *atlasv1.PlacementPlan) *domain.PlacementPlan {
	plan := &domain.PlacementPlan{
		Epoch:       pb.GetEpoch(),
		WorkloadKey: pb.GetWorkloadKey(),
		State:       pb.GetState(),
	}
	if pb.GetGeneratedAt() != nil {
		plan.GeneratedAt = pb.GetGeneratedAt().AsTime()
	}
	if pb.GetDwellUntil() != nil {
		plan.DwellUntil = pb.GetDwellUntil().AsTime()
	}
	for _, a := range pb.GetAllocations() {
		plan.Allocations = append(plan.Allocations, domain.PoolAllocation{
			Pool:           a.GetPool(),
			TargetReplicas: int(a.GetTargetReplicas()),
			TrafficWeight:  int(a.GetTrafficWeight()),
			State:          domain.PoolHealthState(a.GetState()),
			EstHourlyUSD:   a.GetEstHourlyUsd(),
		})
	}
	if tr := pb.GetTrace(); tr != nil {
		trace := domain.DecisionTrace{
			Epoch:             tr.GetEpoch(),
			Trigger:           tr.GetTrigger(),
			ExpectedRelease:   tr.GetExpectedRelease(),
			EstimatedSpendUSD: tr.GetEstimatedSpendUsd(),
			Summary:           tr.GetSummary(),
		}
		if tr.GetTimestamp() != nil {
			trace.Timestamp = tr.GetTimestamp().AsTime()
		}
		for _, c := range tr.GetCandidates() {
			trace.Candidates = append(trace.Candidates, domain.CandidateScore{
				Pool:             c.GetPool(),
				Accepted:         c.GetAccepted(),
				RejectionReason:  domain.RejectionReason(c.GetRejectionReason()),
				RejectionDetail:  c.GetRejectionDetail(),
				ComputeCostUSD:   c.GetComputeCostUsd(),
				EgressCostUSD:    c.GetEgressCostUsd(),
				RTTPenalty:       c.GetRttPenalty(),
				ColdStartPenalty: c.GetColdStartPenalty(),
				CommitmentBonus:  c.GetCommitmentBonus(),
				TotalScore:       c.GetTotalScore(),
			})
		}
		plan.Trace = trace
	}
	return plan
}

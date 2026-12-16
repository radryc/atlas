// Command atlas-gateway is Atlas's L7 API/LLM capacity proxy.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/radryc/atlas/internal/domain"
	"github.com/radryc/atlas/internal/gateway"
	"github.com/radryc/atlas/internal/store"
	"github.com/radryc/atlas/internal/telemetry"
	"github.com/radryc/atlas/internal/tlsconfig"
	atlasv1 "github.com/radryc/atlas/pkg/proto/atlas/v1"
	"github.com/radryc/monofs/pkg/pqtls"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gopkg.in/yaml.v3"
)

func main() {
	if err := run(); err != nil {
		log.Fatalf("atlas-gateway: %v", err)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	listen := envOr("ATLAS_GATEWAY_LISTEN", ":8080")
	storeRoot := envOr("ATLAS_STORE_DIR", store.DefaultRoot)

	shutdownTelemetry, err := telemetry.Init(ctx, telemetry.Config{ServiceName: "atlas-gateway", Endpoint: os.Getenv("ATLAS_OTEL_ENDPOINT")})
	if err != nil {
		return err
	}
	defer func() {
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownTelemetry(sctx)
	}()
	metrics, _ := telemetry.NewMetrics()

	st, closeStore, err := store.OpenFromEnv(storeRoot)
	if err != nil {
		return err
	}
	defer func() { _ = closeStore() }()
	pools, err := loadProviderPools(ctx, st)
	if err != nil {
		return err
	}
	gw := gateway.NewGateway(gateway.StoreKeyResolver{Store: st}, pools)
	reporter, flushReporter := buildReporter(ctx, metrics, gw)
	if flushReporter != nil {
		defer flushReporter()
	}
	gw.Reporter = reporter
	gw.Metrics = metrics

	httpTLSCfg, httpTLSEnabled, err := tlsconfig.ServerTLSHTTP(
		os.Getenv("ATLAS_TLS_CERT_FILE"),
		os.Getenv("ATLAS_TLS_KEY_FILE"),
		os.Getenv("ATLAS_TLS_CA_FILE"),
		false,
	)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	if httpTLSEnabled {
		listener = tls.NewListener(listener, httpTLSCfg)
	}
	srv := &http.Server{Addr: listen, Handler: gw, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		log.Printf("atlas-gateway: listening on %s (%d provider pools, tls=%v)", listen, len(pools), httpTLSEnabled)
		if err := srv.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("atlas-gateway: server error: %v", err)
		}
	}()
	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return srv.Shutdown(shutdownCtx)
}

type configFile struct {
	Pools []gateway.ProviderPool `yaml:"pools" json:"pools"`
}

func loadProviderPools(ctx context.Context, st store.Store) ([]gateway.ProviderPool, error) {
	if path := strings.TrimSpace(os.Getenv("ATLAS_GATEWAY_CONFIG")); path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		var cfg configFile
		if err := yaml.Unmarshal(raw, &cfg); err != nil {
			return nil, err
		}
		for i := range cfg.Pools {
			if cfg.Pools[i].APIKey == "" {
				cfg.Pools[i].APIKey = os.Getenv(cfg.Pools[i].Provider + "_API_KEY")
			}
		}
		return cfg.Pools, nil
	}
	paths, err := st.List(ctx, "pools/")
	if err != nil {
		return nil, err
	}
	rates := map[string]domain.PoolRate{}
	ratePaths, _ := st.List(ctx, "rates/")
	for _, p := range ratePaths {
		var r domain.PoolRate
		if _, err := store.GetYAML(ctx, st, p, &r); err == nil {
			rates[r.Spec.Pool] = r
		}
	}
	var out []gateway.ProviderPool
	for _, p := range paths {
		var pool domain.CapacityPool
		if _, err := store.GetYAML(ctx, st, p, &pool); err != nil {
			continue
		}
		if pool.Spec.Kind != domain.PoolKindAPI || pool.Spec.API == nil || !pool.Spec.Enabled {
			continue
		}
		api := pool.Spec.API
		rate := rates[pool.Metadata.Name]
		provider := gateway.ProviderPool{
			Name:           pool.Metadata.Name,
			Provider:       api.Provider,
			BaseURL:        api.BaseURL,
			APIKey:         os.Getenv(api.SecretEnv),
			Models:         append([]string(nil), api.Models...),
			InputPer1M:     rate.Spec.InputPer1MTokensUSD,
			OutputPer1M:    rate.Spec.OutputPer1MTokensUSD,
			RPMLimit:       api.RPMLimit,
			TPMLimit:       api.TPMLimit,
			MaxConcurrency: api.MaxConcurrency,
		}
		// Populate CapacityPoolSet membership so virtual-key AllowedPoolSets
		// ACLs are enforced by the gateway.
		setPaths, _ := st.List(ctx, "poolsets/")
		for _, sp := range setPaths {
			var set domain.CapacityPoolSet
			if _, err := store.GetYAML(ctx, st, sp, &set); err != nil {
				continue
			}
			for _, member := range set.Spec.Pools {
				if member == pool.Metadata.Name {
					provider.PoolSets = append(provider.PoolSets, set.Metadata.Name)
				}
			}
		}
		if provider.InputPer1M == 0 && provider.OutputPer1M == 0 {
			provider.InputPer1M = rate.Spec.VCPUHourlyUSD
			provider.OutputPer1M = rate.Spec.MemoryGiBHourlyUSD
		}
		out = append(out, provider)
	}
	return out, nil
}

func buildReporter(ctx context.Context, metrics *telemetry.Metrics, gw *gateway.Gateway) (gateway.UsageReporter, func()) {
	addr := strings.TrimSpace(os.Getenv("ATLAS_ATLASD_ADDR"))
	if addr == "" {
		return nil, nil
	}
	sender := &grpcUsageSender{addr: addr, gw: gw}
	rep := gateway.NewAsyncReporter(sender.send, 16)
	return rep, func() {
		fctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = rep.Flush(fctx)
		sender.close()
	}
}

type grpcUsageSender struct {
	addr   string
	gw     *gateway.Gateway
	mu     sync.Mutex
	conn   *grpc.ClientConn
	stream atlasv1.AtlasControl_ReportGatewayUsageClient
	gen    uint64
}

func (s *grpcUsageSender) dial(ctx context.Context) (*grpc.ClientConn, atlasv1.AtlasControl_ReportGatewayUsageClient, error) {
	opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	clientCfg, clientTLSEnabled, err := tlsconfig.ClientTLS(
		os.Getenv("ATLAS_TLS_CERT_FILE"),
		os.Getenv("ATLAS_TLS_KEY_FILE"),
		os.Getenv("ATLAS_TLS_CA_FILE"),
		os.Getenv("ATLAS_TLS_SERVER_NAME"),
		nil,
	)
	if err != nil {
		return nil, nil, err
	}
	if clientTLSEnabled {
		opts = []grpc.DialOption{grpc.WithTransportCredentials(credentials.NewTLS(clientCfg))}
	} else if cert, key, ca := os.Getenv("ATLAS_TLS_CERT_FILE"), os.Getenv("ATLAS_TLS_KEY_FILE"), os.Getenv("ATLAS_TLS_CA_FILE"); cert != "" || key != "" || ca != "" {
		tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: os.Getenv("ATLAS_TLS_SERVER_NAME")}
		if ca != "" {
			raw, err := os.ReadFile(ca)
			if err != nil {
				return nil, nil, err
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(raw) {
				return nil, nil, errors.New("CA file has no certificates")
			}
			tlsCfg.RootCAs = pool
		}
		if cert != "" || key != "" {
			pair, err := tls.LoadX509KeyPair(cert, key)
			if err != nil {
				return nil, nil, err
			}
			tlsCfg.Certificates = []tls.Certificate{pair}
		}
		tlsCfg, err = pqtls.Apply(tlsCfg)
		if err != nil {
			return nil, nil, err
		}
		opts = []grpc.DialOption{grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg))}
	}
	conn, err := grpc.NewClient(s.addr, opts...)
	if err != nil {
		return nil, nil, err
	}
	stream, err := atlasv1.NewAtlasControlClient(conn).ReportGatewayUsage(ctx)
	if err != nil {
		_ = conn.Close()
		return nil, nil, err
	}
	return conn, stream, nil
}

// connectLocked establishes the stream and starts a receiver that consumes
// APIPoolPlan responses from atlasd (cooldowns and pool weights).
func (s *grpcUsageSender) connectLocked(ctx context.Context) error {
	if s.stream != nil {
		return nil
	}
	conn, stream, err := s.dial(ctx)
	if err != nil {
		return err
	}
	s.conn = conn
	s.stream = stream
	s.gen++
	gen := s.gen
	go s.recvLoop(stream, gen)
	return nil
}

func (s *grpcUsageSender) recvLoop(stream atlasv1.AtlasControl_ReportGatewayUsageClient, gen uint64) {
	for {
		plan, err := stream.Recv()
		if err != nil {
			s.reset(gen)
			return
		}
		if s.gw == nil || plan == nil {
			continue
		}
		allocs := make([]domain.PoolAllocation, 0, len(plan.GetAllocations()))
		for _, a := range plan.GetAllocations() {
			allocs = append(allocs, domain.PoolAllocation{
				Pool:           a.GetPool(),
				TargetReplicas: int(a.GetTargetReplicas()),
				TrafficWeight:  int(a.GetTrafficWeight()),
				State:          domain.PoolHealthState(a.GetState()),
				EstHourlyUSD:   a.GetEstHourlyUsd(),
			})
		}
		if err := s.gw.ApplyAPIPoolPlan(plan.GetEpoch(), allocs, plan.GetCooldownPools()); err != nil && !errors.Is(err, gateway.ErrStaleAPIPoolPlan) {
			log.Printf("atlas-gateway: apply API pool plan failed: %v", err)
		}
	}
}

func (s *grpcUsageSender) reset(gen uint64) {
	s.mu.Lock()
	if s.gen != gen {
		s.mu.Unlock()
		return
	}
	conn := s.conn
	stream := s.stream
	s.conn = nil
	s.stream = nil
	s.mu.Unlock()
	if stream != nil {
		_ = stream.CloseSend()
	}
	if conn != nil {
		_ = conn.Close()
	}
}

func (s *grpcUsageSender) send(ctx context.Context, events []gateway.UsageEvent) error {
	s.mu.Lock()
	if err := s.connectLocked(ctx); err != nil {
		s.mu.Unlock()
		return err
	}
	batch := &atlasv1.GatewayUsageBatch{GatewayId: "atlas-gateway"}
	for _, ev := range events {
		batch.Usage = append(batch.Usage, &atlasv1.GatewayUsage{
			KeyId: ev.KeyID, Tenant: ev.Tenant, Partition: ev.Partition, Pool: ev.Pool, Model: ev.Model,
			InputTokens: ev.InputTokens, OutputTokens: ev.OutputTokens, CostUsd: ev.CostUSD,
			StatusCode: int32(ev.StatusCode), Timestamp: timestamppb.New(ev.Timestamp),
		})
	}
	if err := s.stream.Send(batch); err != nil {
		gen := s.gen
		s.mu.Unlock()
		s.reset(gen)
		return err
	}
	s.mu.Unlock()
	return nil
}

func (s *grpcUsageSender) close() {
	s.mu.Lock()
	conn := s.conn
	stream := s.stream
	s.conn = nil
	s.stream = nil
	s.gen++
	s.mu.Unlock()
	if stream != nil {
		_ = stream.CloseSend()
	}
	if conn != nil {
		_ = conn.Close()
	}
}

func envOr(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

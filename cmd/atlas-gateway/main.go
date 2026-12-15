// Command atlas-gateway is Atlas's L7 API/LLM capacity proxy.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"log"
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
	atlasv1 "github.com/radryc/atlas/pkg/proto/atlas/v1"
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

	st := store.NewFS(storeRoot)
	pools, err := loadProviderPools(ctx, st)
	if err != nil {
		return err
	}
	reporter, flushReporter := buildReporter(ctx, metrics)
	if flushReporter != nil {
		defer flushReporter()
	}
	gw := gateway.NewGateway(gateway.StoreKeyResolver{Store: st}, pools)
	gw.Reporter = reporter
	gw.Metrics = metrics

	srv := &http.Server{Addr: listen, Handler: gw, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		log.Printf("atlas-gateway: listening on %s (%d provider pools)", listen, len(pools))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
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

func loadProviderPools(ctx context.Context, st *store.FSStore) ([]gateway.ProviderPool, error) {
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
		if provider.InputPer1M == 0 && provider.OutputPer1M == 0 {
			provider.InputPer1M = rate.Spec.VCPUHourlyUSD
			provider.OutputPer1M = rate.Spec.MemoryGiBHourlyUSD
		}
		out = append(out, provider)
	}
	return out, nil
}

func buildReporter(ctx context.Context, metrics *telemetry.Metrics) (gateway.UsageReporter, func()) {
	addr := strings.TrimSpace(os.Getenv("ATLAS_ATLASD_ADDR"))
	if addr == "" {
		return nil, nil
	}
	sender := &grpcUsageSender{addr: addr}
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
	mu     sync.Mutex
	conn   *grpc.ClientConn
	stream atlasv1.AtlasControl_ReportGatewayUsageClient
}

func (s *grpcUsageSender) connect(ctx context.Context) error {
	if s.stream != nil {
		return nil
	}
	opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	if cert, key, ca := os.Getenv("ATLAS_TLS_CERT_FILE"), os.Getenv("ATLAS_TLS_KEY_FILE"), os.Getenv("ATLAS_TLS_CA_FILE"); cert != "" || key != "" || ca != "" {
		tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: os.Getenv("ATLAS_TLS_SERVER_NAME")}
		if ca != "" {
			raw, err := os.ReadFile(ca)
			if err != nil {
				return err
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(raw) {
				return errors.New("CA file has no certificates")
			}
			tlsCfg.RootCAs = pool
		}
		if cert != "" || key != "" {
			pair, err := tls.LoadX509KeyPair(cert, key)
			if err != nil {
				return err
			}
			tlsCfg.Certificates = []tls.Certificate{pair}
		}
		opts = []grpc.DialOption{grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg))}
	}
	conn, err := grpc.NewClient(s.addr, opts...)
	if err != nil {
		return err
	}
	stream, err := atlasv1.NewAtlasControlClient(conn).ReportGatewayUsage(ctx)
	if err != nil {
		_ = conn.Close()
		return err
	}
	s.conn = conn
	s.stream = stream
	return nil
}

func (s *grpcUsageSender) send(ctx context.Context, events []gateway.UsageEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.connect(ctx); err != nil {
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
		s.stream = nil
		if s.conn != nil {
			_ = s.conn.Close()
			s.conn = nil
		}
		return err
	}
	_, _ = s.stream.Recv()
	return nil
}

func (s *grpcUsageSender) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stream != nil {
		_ = s.stream.CloseSend()
		s.stream = nil
	}
	if s.conn != nil {
		_ = s.conn.Close()
		s.conn = nil
	}
}

func envOr(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

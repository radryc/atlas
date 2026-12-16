// Command atlasd is the Atlas capacity management control plane daemon.
package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/radryc/atlas/internal/api"
	"github.com/radryc/atlas/internal/control"
	"github.com/radryc/atlas/internal/guard"
	"github.com/radryc/atlas/internal/replication"
	"github.com/radryc/atlas/internal/store"
	"github.com/radryc/atlas/internal/supply"
	"github.com/radryc/atlas/internal/telemetry"
	"github.com/radryc/atlas/internal/tlsconfig"
	atlasv1 "github.com/radryc/atlas/pkg/proto/atlas/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func main() {
	if err := run(); err != nil {
		log.Fatalf("atlasd: %v", err)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	httpAddr := envOr("ATLAS_HTTP_LISTEN", ":8088")
	grpcAddr := envOr("ATLAS_GRPC_LISTEN", ":8089")
	storeRoot := envOr("ATLAS_STORE_DIR", store.DefaultRoot)
	interval := durationEnv("ATLAS_RECONCILE_INTERVAL", 5*time.Second)
	if interval <= 0 {
		interval = 5 * time.Second
	}

	shutdownTelemetry, err := telemetry.Init(ctx, telemetry.Config{
		ServiceName: "atlasd",
		Endpoint:    os.Getenv("ATLAS_OTEL_ENDPOINT"),
		Environment: os.Getenv("ATLAS_ENV"),
	})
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
	ctrl := control.New(st)
	ctrl.Metrics = metrics
	// Phase 4 HA: leased regional leadership per P2-30.
	if region := strings.TrimSpace(os.Getenv("ATLAS_REGION")); region != "" || strings.EqualFold(os.Getenv("ATLAS_HA_MODE"), "active-active") {
		holder, _ := os.Hostname()
		if holder == "" {
			holder = region
		}
		holder += "/" + region
		leaseTTL := durationEnv("ATLAS_LEASE_TTL", 15*time.Second)
		ctrl.Lease = store.NewLeaseManager(st, holder, region, leaseTTL)
		log.Printf("atlasd: HA lease ownership enabled holder=%s region=%s ttl=%s", holder, region, leaseTTL)
	}
	// Phase 4: optional /atlas/v1 state mirroring to a peer region store
	// (filesystem root or a second MonoFS router for cross-region mirroring).
	replicaDir := strings.TrimSpace(os.Getenv("ATLAS_REPLICA_DIR"))
	replicaRouter := strings.TrimSpace(os.Getenv("ATLAS_REPLICA_MONOFS_ROUTER"))
	var replicator *replication.Replicator
	if replicaRouter != "" {
		repToken := firstNonEmptyEnv("ATLAS_REPLICA_MONOFS_TOKEN", "ATLAS_MONOFS_TOKEN", "MONOFS_TOKEN")
		repStore, repErr := store.NewMonoFSStore(ctx, store.MonoFSConfig{
			RouterAddr: replicaRouter,
			Token:      repToken,
			Insecure:   store.EnvBool("ATLAS_REPLICA_MONOFS_ALLOW_PLAINTEXT") || store.EnvBool("ATLAS_MONOFS_ALLOW_PLAINTEXT"),
			CAFile:     store.FirstEnv("ATLAS_REPLICA_MONOFS_TLS_CA_FILE", "ATLAS_MONOFS_TLS_CA_FILE"),
			CertFile:   store.FirstEnv("ATLAS_REPLICA_MONOFS_TLS_CLIENT_CERT_FILE", "ATLAS_MONOFS_TLS_CLIENT_CERT_FILE"),
			KeyFile:    store.FirstEnv("ATLAS_REPLICA_MONOFS_TLS_CLIENT_KEY_FILE", "ATLAS_MONOFS_TLS_CLIENT_KEY_FILE"),
			ServerName: store.FirstEnv("ATLAS_REPLICA_MONOFS_TLS_SERVER_NAME", "ATLAS_MONOFS_TLS_SERVER_NAME"),
		})
		if repErr != nil {
			return repErr
		}
		defer func() { _ = repStore.Close() }()
		replicator = replication.NewReplicator(st, repStore)
		log.Printf("atlasd: /atlas/v1 replication mirror enabled router=%s", replicaRouter)
	} else if replicaDir != "" {
		replicator = replication.NewReplicator(st, store.NewFS(replicaDir))
		log.Printf("atlasd: /atlas/v1 replication mirror enabled dir=%s", replicaDir)
	}
	if doctorURL := strings.TrimSpace(os.Getenv("ATLAS_DOCTOR_URL")); doctorURL != "" {
		ctrl.Timeline = api.NewDoctorTimelineEmitter(doctorURL, os.Getenv("ATLAS_DOCTOR_TOKEN"))
		// Phase 3 joins gate is dark-shipped behind ATLAS_JOINS_GATE=false.
		if strings.EqualFold(os.Getenv("ATLAS_JOINS_GATE"), "true") {
			ctrl.DownstreamChecker = &guard.DoctorDownstreamChecker{BaseURL: doctorURL, Token: os.Getenv("ATLAS_DOCTOR_TOKEN")}
		}
	}

	auth, err := buildAuthenticator(ctx)
	if err != nil {
		return err
	}
	server := api.NewServer(ctrl, auth)
	server.Version = envOr("ATLAS_VERSION", "dev")

	httpTLSCfg, httpTLSEnabled, err := tlsconfig.ServerTLSHTTP(
		os.Getenv("ATLAS_TLS_CERT_FILE"),
		os.Getenv("ATLAS_TLS_KEY_FILE"),
		os.Getenv("ATLAS_TLS_CA_FILE"),
		false,
	)
	if err != nil {
		return err
	}
	grpcTLSCfg, grpcTLSEnabled, err := tlsconfig.ServerTLS(
		os.Getenv("ATLAS_TLS_CERT_FILE"),
		os.Getenv("ATLAS_TLS_KEY_FILE"),
		os.Getenv("ATLAS_TLS_CA_FILE"),
		false,
	)
	if err != nil {
		return err
	}

	httpSrv := &http.Server{Addr: httpAddr, Handler: server.Handler(), ReadHeaderTimeout: 10 * time.Second}
	httpListener, err := net.Listen("tcp", httpAddr)
	if err != nil {
		return err
	}
	if httpTLSEnabled {
		httpListener = tls.NewListener(httpListener, httpTLSCfg)
	}
	grpcListener, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		_ = httpListener.Close()
		return err
	}
	var grpcOpts []grpc.ServerOption
	if grpcTLSEnabled {
		grpcOpts = append(grpcOpts, grpc.Creds(credentials.NewTLS(grpcTLSCfg)))
	}
	grpcSrv := grpc.NewServer(grpcOpts...)
	atlasv1.RegisterAtlasControlServer(grpcSrv, api.NewGRPCServer(ctrl))

	errCh := make(chan error, 3)
	go func() {
		log.Printf("atlasd: HTTP API listening on %s (tls=%v)", httpAddr, httpTLSEnabled)
		if err := httpSrv.Serve(httpListener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	go func() {
		log.Printf("atlasd: gRPC AtlasControl listening on %s (tls=%v)", grpcAddr, grpcTLSEnabled)
		if err := grpcSrv.Serve(grpcListener); err != nil {
			errCh <- err
		}
	}()

	// Cost rate blending (Phase 3, ATLAS_COST_BLEND=true).
	costBlend := strings.EqualFold(os.Getenv("ATLAS_COST_BLEND"), "true")
	doctorRates := &supply.HTTPDoctorRateClient{
		BaseURL: os.Getenv("ATLAS_DOCTOR_URL"),
		Token:   os.Getenv("ATLAS_DOCTOR_TOKEN"),
	}
	refreshRates := func() {
		if !costBlend || strings.TrimSpace(doctorRates.BaseURL) == "" {
			return
		}
		rates, err := doctorRates.Fetch(ctx, envOr("ATLAS_TENANT", "default"))
		if err != nil {
			log.Printf("atlasd: doctor-cost rate blend failed: %v", err)
			return
		}
		ctrl.SetDoctorRates(rates)
	}

	// Reconcile loop.
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				refreshRates()
				if _, err := ctrl.ReconcileAll(ctx); err != nil {
					log.Printf("atlasd: reconcile failed: %v", err)
				}
				if replicator != nil {
					if _, err := replicator.SyncOnce(ctx); err != nil {
						log.Printf("atlasd: replication sync failed: %v", err)
					}
				}
			}
		}
	}()

	select {
	case <-ctx.Done():
	case err := <-errCh:
		stop()
		if err != nil {
			return err
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutdownCtx)
	// Agent supply streams are long-lived; do not block pod termination waiting
	// for them. Give in-flight unary RPCs a brief graceful window, then stop.
	stopped := make(chan struct{})
	go func() {
		grpcSrv.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		grpcSrv.Stop()
	}
	return nil
}

func buildAuthenticator(ctx context.Context) (api.Authenticator, error) {
	if strings.EqualFold(os.Getenv("ATLAS_AUTH_DISABLED"), "true") {
		log.Printf("atlasd: WARNING ATLAS_AUTH_DISABLED=true; API authentication is bypassed")
		return api.AllowAllAuthenticator{}, nil
	}
	if issuer := strings.TrimSpace(os.Getenv("ATLAS_OIDC_ISSUER")); issuer != "" {
		return api.NewOIDCAuthenticator(ctx, issuer, strings.TrimSpace(os.Getenv("ATLAS_OIDC_CLIENT_ID")))
	}
	if raw := strings.TrimSpace(os.Getenv("ATLAS_TOKENS_JSON")); raw != "" {
		var tokens map[string]api.Principal
		if err := json.Unmarshal([]byte(raw), &tokens); err != nil {
			return nil, err
		}
		return api.StaticAuthenticator{Tokens: tokens}, nil
	}
	if token := strings.TrimSpace(os.Getenv("ATLAS_TOKEN")); token != "" {
		return api.StaticAuthenticator{Tokens: map[string]api.Principal{
			token: api.AdminPrincipal("atlas-token"),
		}}, nil
	}
	return api.StaticAuthenticator{Tokens: map[string]api.Principal{}}, nil
}

func firstNonEmptyEnv(keys ...string) string {
	for _, key := range keys {
		if v := strings.TrimSpace(os.Getenv(key)); v != "" {
			return v
		}
	}
	return ""
}

func envOr(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func durationEnv(key string, def time.Duration) time.Duration {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}

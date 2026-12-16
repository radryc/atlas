// Command atlas-agent runs per-cluster supply collection, replica scaling,
// and Tier-1 Envoy route reconciliation with fail-static behavior.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/radryc/atlas/internal/agent"
	"github.com/radryc/atlas/internal/envoy"
	"github.com/radryc/atlas/internal/optimizer"
	"github.com/radryc/atlas/internal/store"
	"github.com/radryc/atlas/internal/supply"
	"github.com/radryc/atlas/internal/tlsconfig"
)

func main() {
	if err := run(); err != nil {
		log.Fatalf("atlas-agent: %v", err)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool := envOr("ATLAS_POOL", "")
	if pool == "" {
		return errors.New("ATLAS_POOL is required")
	}
	clusterName := envOr("ATLAS_CLUSTER_NAME", "cluster-"+pool)
	namespace := envOr("ATLAS_NAMESPACE", "")
	storeRoot := envOr("ATLAS_STORE_DIR", store.DefaultRoot)
	planCachePath := envOr("ATLAS_PLAN_CACHE", store.DefaultPlanCachePath)
	routeCachePath := envOr("ATLAS_ROUTE_CACHE", storeRoot+"/tier1-route.json")
	supplyInterval := durationEnv("ATLAS_SUPPLY_INTERVAL", 5*time.Second)
	if supplyInterval <= 0 {
		supplyInterval = 5 * time.Second
	}

	source, err := supply.NewKubeSource(supply.KubeConfig{
		Pool:         pool,
		ClusterName:  clusterName,
		Namespace:    namespace,
		HomePool:     os.Getenv("ATLAS_HOME_POOL"),
		HomeProbeURL: os.Getenv("ATLAS_HOME_PROBE_URL"),
		Kubeconfig:   os.Getenv("ATLAS_KUBECONFIG"),
	})
	if err != nil {
		return err
	}
	scaler := supply.NewKubeScaler(source.CoreClient())

	owned := map[string]bool{pool: true}
	if raw := strings.TrimSpace(os.Getenv("ATLAS_OWNED_POOLS")); raw != "" {
		for _, p := range strings.Split(raw, ",") {
			p = strings.TrimSpace(p)
			if p != "" {
				owned[p] = true
			}
		}
	}

	var routeReconciler agent.RouteReconciler
	var routeCfg *agent.RouteConfig
	if gw := strings.TrimSpace(os.Getenv("ATLAS_GATEWAY_NAME")); gw != "" {
		routeReconciler = envoy.NewReconciler(envoy.NewKubeApplyClient(source.DynamicClient()), routeCachePath)
		pools := map[string]envoy.BackendTarget{}
		if raw := strings.TrimSpace(os.Getenv("ATLAS_POOL_ENDPOINTS")); raw != "" {
			if err := json.Unmarshal([]byte(raw), &pools); err != nil {
				return err
			}
		}
		routeCfg = &agent.RouteConfig{
			Namespace:         envOr("ATLAS_ROUTE_NAMESPACE", namespace),
			Service:           strings.TrimSpace(os.Getenv("ATLAS_ROUTE_SERVICE")),
			GatewayName:       gw,
			GatewayNamespace:  strings.TrimSpace(os.Getenv("ATLAS_GATEWAY_NAMESPACE")),
			LocalTier2Service: strings.TrimSpace(os.Getenv("ATLAS_LOCAL_TIER2_SERVICE")),
			LocalTier2Port:    intEnv("ATLAS_LOCAL_TIER2_PORT", 0),
			CAConfigMap:       os.Getenv("ATLAS_CA_CONFIGMAP"),
			Pools:             pools,
		}
	}

	cfg := agent.Config{
		Pool:        pool,
		ClusterName: clusterName,
		Namespace:   namespace,
		Mode:        strings.ToLower(envOr("ATLAS_MODE", "observe")),
		OwnedPools:  owned,
		Route:       routeCfg,
	}
	planCache := store.NewPlanCache(planCachePath)

	// Phase 4 v2 fallback planning config (optional). When configured together
	// with peer gossip, atlas-agent recomputes a local plan on atlasd outage.
	var fallbackCfg *agent.FallbackConfig
	if path := strings.TrimSpace(os.Getenv("ATLAS_FALLBACK_CONFIG")); path != "" {
		sc, scErr := optimizer.LoadScenario(path)
		if scErr != nil {
			log.Printf("atlas-agent: fallback config %s invalid: %v", path, scErr)
		} else if in, inErr := sc.ToInput(); inErr != nil {
			log.Printf("atlas-agent: fallback config %s invalid: %v", path, inErr)
		} else {
			fallbackCfg = &agent.FallbackConfig{
				Workload:        in.Workload,
				PoolSet:         in.PoolSet,
				Pools:           in.Pools,
				Rates:           in.Rates,
				Commitments:     in.Commitments,
				Supply:          in.Supply,
				OutOfSyncPools:  in.OutOfSyncPools,
				ExpectedRelease: in.ExpectedRelease,
				PreviousRelease: in.PreviousRelease,
				PreviousPlan:    in.PreviousPlan,
				Guard:           in.Guard,
				Now:             in.Now,
			}
			log.Printf("atlas-agent: fallback planning config loaded from %s", path)
		}
	}

	// Phase 4 v2: peer-to-peer supply gossip fallback (optional).
	var gossipNode *agent.GossipNode
	if gossipListen := strings.TrimSpace(os.Getenv("ATLAS_GOSSIP_LISTEN")); gossipListen != "" {
		gossipNode = agent.NewGossipNode(clusterName+"/"+pool, splitCSV(os.Getenv("ATLAS_GOSSIP_PEERS")))
		gossipNode.Token = os.Getenv("ATLAS_GOSSIP_TOKEN")
		gossipSrv := &http.Server{Addr: gossipListen, Handler: gossipNode.Handler(), ReadHeaderTimeout: 5 * time.Second}
		go func() {
			log.Printf("atlas-agent: gossip listener on %s (%d peers)", gossipListen, len(gossipNode.Peers))
			if err := gossipSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Printf("atlas-agent: gossip server: %v", err)
			}
		}()
		defer func() {
			sctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = gossipSrv.Shutdown(sctx)
		}()
	}

	// Health endpoint.
	healthAddr := envOr("ATLAS_AGENT_HEALTH_LISTEN", ":8091")
	healthSrv := &http.Server{Addr: healthAddr, ReadHeaderTimeout: 5 * time.Second}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok","service":"atlas-agent"}`))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ready"}`))
	})
	healthSrv.Handler = mux
	go func() {
		if err := healthSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("atlas-agent: health server: %v", err)
		}
	}()
	defer func() {
		sctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = healthSrv.Shutdown(sctx)
	}()

	grpcCfg := agent.GRPCConfig{
		Addr:             envOr("ATLAS_ATLASD_ADDR", "localhost:8089"),
		CertFile:         os.Getenv("ATLAS_TLS_CERT_FILE"),
		KeyFile:          os.Getenv("ATLAS_TLS_KEY_FILE"),
		CAFile:           os.Getenv("ATLAS_TLS_CA_FILE"),
		ServerName:       os.Getenv("ATLAS_TLS_SERVER_NAME"),
		AllowedSPIFFEIDs: splitCSV(os.Getenv("ATLAS_TLS_ALLOWED_SPIFFE_IDS")),
	}
	if tlsEnv, tlsErr := tlsconfig.Load(); tlsErr != nil {
		return tlsErr
	} else if tlsEnv.Mode != tlsconfig.ModeOff {
		if grpcCfg.CertFile == "" {
			grpcCfg.CertFile = tlsEnv.CertFile
		}
		if grpcCfg.KeyFile == "" {
			grpcCfg.KeyFile = tlsEnv.KeyFile
		}
		if grpcCfg.CAFile == "" {
			grpcCfg.CAFile = tlsEnv.CAFile
		}
		if grpcCfg.ServerName == "" {
			grpcCfg.ServerName = tlsEnv.ServerName
		}
		if len(grpcCfg.AllowedSPIFFEIDs) == 0 {
			grpcCfg.AllowedSPIFFEIDs = tlsEnv.ExpectedSPIFFEIDs
		}
	}

	for ctx.Err() == nil {
		stream, err := agent.OpenGRPCStream(ctx, grpcCfg)
		if err != nil {
			log.Printf("atlas-agent: connect atlasd: %v; staying fail-static", err)
			ag := agent.New(cfg, source, nil, scaler, routeReconciler, planCache)
			ag.Gossip = gossipNode
			if plan, ferr := ag.FailStaticWithFallback(ctx, fallbackCfg); ferr == nil && plan != nil {
				log.Printf("atlas-agent: loaded fail-static plan epoch=%d workload=%s", plan.Epoch, plan.WorkloadKey)
			}
			sleepCtx(ctx, 2*time.Second)
			continue
		}
		ag := agent.New(cfg, source, stream, scaler, routeReconciler, planCache)
		ag.Gossip = gossipNode
		errCh := make(chan error, 2)
		go func() {
			ticker := time.NewTicker(supplyInterval)
			defer ticker.Stop()
			for {
				if err := ag.PushSupply(ctx); err != nil {
					errCh <- err
					return
				}
				if gossipNode != nil {
					_ = gossipNode.BroadcastLocal(ctx)
				}
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		}()
		go func() {
			for {
				if err := ag.ReceivePlan(ctx); err != nil {
					errCh <- err
					return
				}
			}
		}()
		select {
		case <-ctx.Done():
			_ = stream.Close()
			return nil
		case err := <-errCh:
			log.Printf("atlas-agent: stream disconnected: %v; entering fail-static", err)
			_ = stream.Close()
			if plan, ferr := ag.FailStaticWithFallback(ctx, fallbackCfg); ferr == nil && plan != nil {
				log.Printf("atlas-agent: fail-static plan epoch=%d workload=%s", plan.Epoch, plan.WorkloadKey)
			}
			sleepCtx(ctx, 2*time.Second)
		}
	}
	return nil
}

func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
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

func intEnv(key string, def int) int {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func splitCSV(raw string) []string {
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if p := strings.TrimSpace(part); p != "" {
			out = append(out, p)
		}
	}
	return out
}

package gateway

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/radryc/atlas/internal/domain"
	"github.com/radryc/atlas/internal/telemetry"
)

const (
	codeRateLimit       = "rate_limit_exceeded"
	codeBudgetExceeded  = "budget_exceeded"
	codeConcurrency     = "concurrency_limit_exceeded"
	codeNoProvider      = "no_capacity_pool"
	codeUpstreamFailed  = "upstream_unavailable"
	maxGatewayBodyBytes = 32 << 20
)

type ProviderPool struct {
	Name           string            `yaml:"name" json:"name"`
	Provider       string            `yaml:"provider" json:"provider"`
	BaseURL        string            `yaml:"baseUrl" json:"baseUrl"`
	APIKey         string            `yaml:"apiKey" json:"apiKey"`
	Models         []string          `yaml:"models" json:"models"`
	PoolSets       []string          `yaml:"poolSets,omitempty" json:"poolSets,omitempty"`
	InputPer1M     float64           `yaml:"inputPer1MTokensUsd" json:"inputPer1MTokensUsd"`
	OutputPer1M    float64           `yaml:"outputPer1MTokensUsd" json:"outputPer1MTokensUsd"`
	RPMLimit       int64             `yaml:"rpmLimit,omitempty" json:"rpmLimit,omitempty"`
	TPMLimit       int64             `yaml:"tpmLimit,omitempty" json:"tpmLimit,omitempty"`
	MaxConcurrency int               `yaml:"maxConcurrency,omitempty" json:"maxConcurrency,omitempty"`
	Headers        map[string]string `yaml:"headers,omitempty" json:"headers,omitempty"`
}

type UsageEvent struct {
	KeyID        string    `json:"keyId"`
	Tenant       string    `json:"tenant"`
	Partition    string    `json:"partition"`
	Pool         string    `json:"pool"`
	Model        string    `json:"model"`
	InputTokens  int64     `json:"inputTokens"`
	OutputTokens int64     `json:"outputTokens"`
	CostUSD      float64   `json:"costUsd"`
	StatusCode   int       `json:"statusCode"`
	Timestamp    time.Time `json:"timestamp"`
}

type UsageReporter interface {
	ReportUsage(ctx context.Context, ev UsageEvent) error
}

var ErrStaleAPIPoolPlan = errors.New("gateway: stale API pool plan epoch")

type Gateway struct {
	Keys       KeyResolver
	Pools      []ProviderPool
	Limiters   *Limiters
	Cooldowns  *Cooldowns
	HTTPClient *http.Client
	Now        func() time.Time
	Reporter   UsageReporter
	Metrics    *telemetry.Metrics

	planMu      sync.RWMutex
	planEpoch   int64
	poolWeights map[string]int
}

func NewGateway(keys KeyResolver, pools []ProviderPool) *Gateway {
	return &Gateway{
		Keys:        keys,
		Pools:       pools,
		Limiters:    NewLimiters(),
		Cooldowns:   NewCooldowns(),
		HTTPClient:  &http.Client{Timeout: 0},
		Now:         time.Now,
		poolWeights: map[string]int{},
	}
}

// ApplyAPIPoolPlan consumes an APIPoolPlan from atlasd (response to
// ReportGatewayUsage), updating per-pool weights and cooldowns with monotonic
// epoch ordering.
func (g *Gateway) ApplyAPIPoolPlan(epoch int64, allocations []domain.PoolAllocation, cooldownPools []string) error {
	g.planMu.Lock()
	defer g.planMu.Unlock()
	if epoch > 0 && g.planEpoch > 0 && epoch <= g.planEpoch {
		return ErrStaleAPIPoolPlan
	}
	if epoch > 0 {
		g.planEpoch = epoch
	}
	now := g.now()
	cooldownSet := map[string]bool{}
	for _, pool := range cooldownPools {
		pool = strings.TrimSpace(pool)
		if pool == "" {
			continue
		}
		cooldownSet[pool] = true
		if g.Cooldowns != nil {
			g.Cooldowns.Mark(pool, now, 30*time.Second)
		}
	}
	if g.poolWeights == nil {
		g.poolWeights = map[string]int{}
	}
	for _, alloc := range allocations {
		if strings.TrimSpace(alloc.Pool) == "" {
			continue
		}
		g.poolWeights[alloc.Pool] = alloc.TrafficWeight
		if !cooldownSet[alloc.Pool] && alloc.TrafficWeight > 0 && g.Cooldowns != nil {
			g.Cooldowns.Clear(alloc.Pool)
		}
	}
	return nil
}

func (g *Gateway) now() time.Time {
	if g.Now != nil {
		return g.Now().UTC()
	}
	return time.Now().UTC()
}

func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/healthz" || r.URL.Path == "/readyz" {
		writeGatewayJSON(w, http.StatusOK, map[string]any{"status": "ok", "service": "atlas-gateway"})
		return
	}
	rawKey := bearerToken(r)
	if rawKey == "" {
		writeGatewayError(w, http.StatusUnauthorized, "missing_api_key", "Authorization: Bearer <virtual-key> is required")
		return
	}
	ctx := r.Context()
	key, err := g.Keys.ResolveKey(ctx, rawKey)
	if err != nil {
		writeGatewayError(w, http.StatusUnauthorized, "invalid_api_key", "virtual key is invalid or disabled")
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxGatewayBodyBytes+1))
	if err != nil {
		writeGatewayError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	if len(body) > maxGatewayBodyBytes {
		writeGatewayError(w, http.StatusRequestEntityTooLarge, "bad_request", "request body too large")
		return
	}
	model := extractRequestModel(body)
	if model != "" && !keyAllowsModel(key, model) {
		writeGatewayError(w, http.StatusForbidden, "model_not_allowed", "virtual key is not allowed to use model "+model)
		return
	}
	candidates := g.candidatesForModel(model, key)
	if len(candidates) == 0 {
		writeGatewayError(w, http.StatusServiceUnavailable, codeNoProvider, "no API capacity pool supports the requested model and virtual-key poolSets")
		return
	}
	now := g.now()
	limiterKey := key.Tenant + "/" + key.KeyID
	if !g.Limiters.AllowRequest(limiterKey, key.RPMLimit, now) {
		writeGatewayError(w, http.StatusTooManyRequests, codeRateLimit, "virtual key RPM limit exceeded")
		return
	}
	estimatedInput := EstimateTokens(len(body))
	if !g.Limiters.AllowTokens(limiterKey, estimatedInput, key.TPMLimit, now) {
		writeGatewayError(w, http.StatusTooManyRequests, codeRateLimit, "virtual key TPM limit exceeded")
		return
	}
	releaseConcurrency, ok := g.Limiters.AcquireConcurrency(limiterKey, key.MaxConcurrency, now)
	if !ok {
		writeGatewayError(w, http.StatusTooManyRequests, codeConcurrency, "virtual key concurrency limit exceeded")
		return
	}
	defer releaseConcurrency()

	// Pre-check budget using the estimated prompt cost against the cheapest
	// compatible pool; actual spend is recorded after the response.
	estIn, estOut := estimatedInput, estimatedInput
	if len(candidates) > 0 {
		estCost := UsageCost(estIn, estOut, candidates[0].InputPer1M, candidates[0].OutputPer1M)
		if !g.Limiters.CheckBudget(limiterKey, key.DailyBudgetUSD, key.MonthlyBudgetUSD, estCost, now) {
			writeGatewayError(w, http.StatusTooManyRequests, codeBudgetExceeded, "virtual key budget exceeded")
			return
		}
	}

	var lastErr string
	tried := 0
	for _, pool := range candidates {
		if g.Cooldowns != nil && g.Cooldowns.Active(pool.Name, now) {
			lastErr = "pool in cooldown"
			continue
		}
		poolLimiterKey := "pool/" + pool.Name
		if !g.Limiters.AllowRequest(poolLimiterKey, pool.RPMLimit, now) {
			lastErr = fmt.Sprintf("pool %s RPM limit exceeded", pool.Name)
			continue
		}
		if !g.Limiters.AllowTokens(poolLimiterKey, estimatedInput, pool.TPMLimit, now) {
			lastErr = fmt.Sprintf("pool %s TPM limit exceeded", pool.Name)
			continue
		}
		releasePool, ok := g.Limiters.AcquireConcurrency(poolLimiterKey, pool.MaxConcurrency, now)
		if !ok {
			lastErr = fmt.Sprintf("pool %s concurrency limit exceeded", pool.Name)
			continue
		}
		tried++
		res := g.tryPool(ctx, w, r, body, key, model, pool, estimatedInput)
		releasePool()
		if res.done {
			return
		}
		lastErr = res.failoverReason
		if res.failover {
			status := res.status
			if status == 0 {
				status = http.StatusBadGateway
			}
			dur := 30 * time.Second
			if status == 502 || status == 503 || status == 504 {
				dur = 60 * time.Second
			}
			if g.Cooldowns != nil {
				g.Cooldowns.Mark(pool.Name, now, dur)
			}
			g.reportUsage(ctx, key, pool, model, Usage{}, 0, status, now)
		}
	}
	if tried == 0 {
		if lastErr != "" && strings.Contains(lastErr, "limit exceeded") {
			writeGatewayError(w, http.StatusTooManyRequests, codeRateLimit, lastErr)
			return
		}
		writeGatewayError(w, http.StatusTooManyRequests, codeRateLimit, "all compatible API pools are in cooldown")
		return
	}
	if lastErr == "" {
		lastErr = "all compatible API pools failed"
	}
	writeGatewayError(w, http.StatusServiceUnavailable, codeUpstreamFailed, lastErr)
}

type poolResult struct {
	done           bool
	failover       bool
	status         int
	failoverReason string
}

func (g *Gateway) tryPool(ctx context.Context, w http.ResponseWriter, r *http.Request, body []byte, key *domain.VirtualKey, model string, pool ProviderPool, estimatedInput int64) poolResult {
	upstreamReq, err := g.buildUpstreamRequest(ctx, r, body, pool)
	if err != nil {
		return poolResult{failover: true, status: http.StatusBadGateway, failoverReason: err.Error()}
	}
	client := g.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(upstreamReq)
	if err != nil {
		if errors.Is(ctx.Err(), context.Canceled) {
			return poolResult{done: true}
		}
		return poolResult{failover: true, status: http.StatusBadGateway, failoverReason: fmt.Sprintf("upstream %s unreachable: %v", pool.Name, err)}
	}
	if isFailoverStatus(resp.StatusCode) {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
		return poolResult{failover: true, status: resp.StatusCode, failoverReason: fmt.Sprintf("upstream %s returned %d", pool.Name, resp.StatusCode)}
	}

	now := g.now()
	isSSE := strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream")
	if isSSE {
		copyHeader(w.Header(), resp.Header)
		w.WriteHeader(resp.StatusCode)
		flusher, _ := w.(http.Flusher)
		usage := Usage{}
		fallbackOut := 0
		scanner := bufio.NewScanner(resp.Body)
		scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
		for scanner.Scan() {
			line := scanner.Text()
			if strings.HasPrefix(line, "data:") {
				payload := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
				if u, ok := ParseSSEData(payload); ok {
					mergeUsage(&usage, u)
				}
				fallbackOut += len(payload)
			}
			if _, err := io.WriteString(w, line+"\n"); err != nil {
				break
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
		resp.Body.Close()
		if !usage.Found {
			usage.Found = true
			usage.InputTokens = estimatedInput
			usage.OutputTokens = EstimateTokens(fallbackOut)
		} else if usage.InputTokens == 0 {
			usage.InputTokens = estimatedInput
		}
		cost := UsageCost(usage.InputTokens, usage.OutputTokens, pool.InputPer1M, pool.OutputPer1M)
		limiterKey := key.Tenant + "/" + key.KeyID
		if usage.OutputTokens > 0 {
			g.Limiters.AllowTokens(limiterKey, usage.OutputTokens, key.TPMLimit, now)
			g.Limiters.AllowTokens("pool/"+pool.Name, usage.OutputTokens, pool.TPMLimit, now)
		}
		g.Limiters.RecordSpend(limiterKey, cost, now)
		g.reportUsage(ctx, key, pool, model, usage, cost, resp.StatusCode, now)
		return poolResult{done: true}
	}

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, maxGatewayBodyBytes))
	resp.Body.Close()
	if err != nil {
		return poolResult{failover: true, status: http.StatusBadGateway, failoverReason: fmt.Sprintf("read upstream %s: %v", pool.Name, err)}
	}
	usage, found := ParseUsageJSON(respBody)
	if !found {
		usage.Found = true
		usage.InputTokens = estimatedInput
		usage.OutputTokens = EstimateTokens(len(respBody))
	}
	cost := UsageCost(usage.InputTokens, usage.OutputTokens, pool.InputPer1M, pool.OutputPer1M)
	limiterKey := key.Tenant + "/" + key.KeyID
	if usage.OutputTokens > 0 {
		g.Limiters.AllowTokens(limiterKey, usage.OutputTokens, key.TPMLimit, now)
		g.Limiters.AllowTokens("pool/"+pool.Name, usage.OutputTokens, pool.TPMLimit, now)
	}
	g.Limiters.RecordSpend(limiterKey, cost, now)
	copyHeader(w.Header(), resp.Header)
	w.Header().Set("Content-Length", strconv.Itoa(len(respBody)))
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(respBody)
	g.reportUsage(ctx, key, pool, model, usage, cost, resp.StatusCode, now)
	return poolResult{done: true}
}

func isFailoverStatus(status int) bool {
	switch status {
	case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

func (g *Gateway) reportUsage(ctx context.Context, key *domain.VirtualKey, pool ProviderPool, model string, usage Usage, cost float64, status int, now time.Time) {
	if g.Metrics != nil {
		attrs := telemetry.PoolAttrs(pool.Name, pool.Provider, "")
		if g.Metrics.GatewayRequests != nil {
			g.Metrics.GatewayRequests.Add(ctx, 1, attrs)
		}
		if g.Metrics.GatewayTokens != nil && usage.Total() > 0 {
			g.Metrics.GatewayTokens.Add(ctx, usage.Total(), attrs)
		}
	}
	if g.Reporter == nil {
		return
	}
	ev := UsageEvent{
		KeyID: key.KeyID, Tenant: key.Tenant, Partition: key.Partition,
		Pool: pool.Name, Model: model,
		InputTokens: usage.InputTokens, OutputTokens: usage.OutputTokens,
		CostUSD: cost, StatusCode: status, Timestamp: now,
	}
	_ = g.Reporter.ReportUsage(ctx, ev)
}

func (g *Gateway) candidatesForModel(model string, key *domain.VirtualKey) []ProviderPool {
	g.planMu.RLock()
	weights := make(map[string]int, len(g.poolWeights))
	for k, v := range g.poolWeights {
		weights[k] = v
	}
	g.planMu.RUnlock()
	var out []ProviderPool
	for _, pool := range g.Pools {
		if !poolSupportsModel(pool, model) {
			continue
		}
		if key != nil && !keyAllowsPoolSet(key, pool) {
			continue
		}
		if weight, ok := weights[pool.Name]; ok && weight <= 0 {
			continue
		}
		out = append(out, pool)
	}
	if len(weights) > 0 {
		index := make(map[string]int, len(out))
		for i, pool := range out {
			index[pool.Name] = i
		}
		sort.SliceStable(out, func(i, j int) bool {
			wi, iok := weights[out[i].Name]
			wj, jok := weights[out[j].Name]
			if iok != jok {
				return iok
			}
			if iok && wj != wi {
				return wi > wj
			}
			return index[out[i].Name] < index[out[j].Name]
		})
	}
	return out
}

func keyAllowsPoolSet(key *domain.VirtualKey, pool ProviderPool) bool {
	if len(pool.PoolSets) == 0 || len(key.AllowedPoolSets) == 0 {
		return true
	}
	allowed := map[string]bool{}
	for _, set := range key.AllowedPoolSets {
		set = strings.TrimSpace(set)
		if set == "*" {
			return true
		}
		if set != "" {
			allowed[set] = true
		}
	}
	for _, set := range pool.PoolSets {
		if allowed[strings.TrimSpace(set)] {
			return true
		}
	}
	return false
}

func poolSupportsModel(pool ProviderPool, model string) bool {
	if model == "" || len(pool.Models) == 0 {
		return true
	}
	for _, m := range pool.Models {
		if m == "*" || m == model {
			return true
		}
	}
	return false
}

func keyAllowsModel(key *domain.VirtualKey, model string) bool {
	if len(key.AllowedModels) == 0 {
		return true
	}
	for _, m := range key.AllowedModels {
		if m == "*" || m == model {
			return true
		}
	}
	return false
}

func extractRequestModel(body []byte) string {
	var req struct {
		Model string `json:"model"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return ""
	}
	return strings.TrimSpace(req.Model)
}

func (g *Gateway) buildUpstreamRequest(ctx context.Context, r *http.Request, body []byte, pool ProviderPool) (*http.Request, error) {
	target, err := upstreamURL(pool.BaseURL, r.URL)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, r.Method, target, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	for key, values := range r.Header {
		if strings.EqualFold(key, "Authorization") || strings.EqualFold(key, "Host") || strings.EqualFold(key, "Content-Length") {
			continue
		}
		for _, v := range values {
			req.Header.Add(key, v)
		}
	}
	for k, v := range pool.Headers {
		req.Header.Set(k, v)
	}
	switch strings.ToLower(strings.TrimSpace(pool.Provider)) {
	case "openai", "openai-compat", "":
		if pool.APIKey != "" {
			req.Header.Set("Authorization", "Bearer "+pool.APIKey)
		}
	case "anthropic":
		if pool.APIKey != "" {
			req.Header.Set("x-api-key", pool.APIKey)
		}
		if req.Header.Get("anthropic-version") == "" {
			req.Header.Set("anthropic-version", "2023-06-01")
		}
	case "gemini":
		if pool.APIKey != "" {
			req.Header.Set("x-goog-api-key", pool.APIKey)
		}
	default:
		if pool.APIKey != "" {
			req.Header.Set("Authorization", "Bearer "+pool.APIKey)
		}
	}
	req.Header.Set("Content-Length", strconv.Itoa(len(body)))
	return req, nil
}

func upstreamURL(base string, reqURL *url.URL) (string, error) {
	if strings.TrimSpace(base) == "" {
		return "", errors.New("provider baseUrl is empty")
	}
	u, err := url.Parse(strings.TrimRight(strings.TrimSpace(base), "/"))
	if err != nil {
		return "", err
	}
	basePath := strings.TrimRight(u.Path, "/")
	reqPath := reqURL.Path
	if basePath != "" && strings.HasSuffix(basePath, "/v1") && strings.HasPrefix(reqPath, "/v1/") {
		reqPath = strings.TrimPrefix(reqPath, "/v1")
	}
	u.Path = basePath + reqPath
	u.RawQuery = reqURL.RawQuery
	return u.String(), nil
}

func copyHeader(dst, src http.Header) {
	for k, values := range src {
		if strings.EqualFold(k, "Content-Length") || strings.EqualFold(k, "Transfer-Encoding") || strings.EqualFold(k, "Connection") {
			continue
		}
		dst.Del(k)
		for _, v := range values {
			dst.Add(k, v)
		}
	}
}

func bearerToken(r *http.Request) string {
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if auth == "" {
		return ""
	}
	parts := strings.Fields(auth)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "bearer") {
		return ""
	}
	return strings.TrimSpace(parts[1])
}

func writeGatewayError(w http.ResponseWriter, status int, code, message string) {
	writeGatewayJSON(w, status, map[string]any{"error": map[string]any{"type": code, "code": code, "message": message}})
}

func writeGatewayJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// AsyncReporter buffers usage events so reporting to atlasd never blocks a
// streaming response. It is used by cmd/atlas-gateway.
type AsyncReporter struct {
	mu      sync.Mutex
	buffer  []UsageEvent
	send    func(context.Context, []UsageEvent) error
	flushAt int
}

func NewAsyncReporter(send func(context.Context, []UsageEvent) error, flushAt int) *AsyncReporter {
	if flushAt <= 0 {
		flushAt = 32
	}
	return &AsyncReporter{send: send, flushAt: flushAt}
}

const maxAsyncReporterBuffer = 4096

func (a *AsyncReporter) requeue(batch []UsageEvent) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(batch) > maxAsyncReporterBuffer {
		batch = batch[len(batch)-maxAsyncReporterBuffer:]
	}
	if len(a.buffer)+len(batch) > maxAsyncReporterBuffer {
		keep := maxAsyncReporterBuffer - len(batch)
		if keep < 0 {
			keep = 0
		}
		if len(a.buffer) > keep {
			a.buffer = a.buffer[len(a.buffer)-keep:]
		}
	}
	a.buffer = append(batch, a.buffer...)
}

func (a *AsyncReporter) ReportUsage(ctx context.Context, ev UsageEvent) error {
	a.mu.Lock()
	a.buffer = append(a.buffer, ev)
	if len(a.buffer) < a.flushAt {
		a.mu.Unlock()
		return nil
	}
	batch := append([]UsageEvent(nil), a.buffer...)
	a.buffer = a.buffer[:0]
	a.mu.Unlock()
	if a.send == nil {
		return nil
	}
	flushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := a.send(flushCtx, batch); err != nil {
		a.requeue(batch)
		return err
	}
	return nil
}

func (a *AsyncReporter) Flush(ctx context.Context) error {
	a.mu.Lock()
	if len(a.buffer) == 0 {
		a.mu.Unlock()
		return nil
	}
	batch := append([]UsageEvent(nil), a.buffer...)
	a.buffer = a.buffer[:0]
	a.mu.Unlock()
	if a.send == nil {
		return nil
	}
	if err := a.send(ctx, batch); err != nil {
		a.requeue(batch)
		return err
	}
	return nil
}

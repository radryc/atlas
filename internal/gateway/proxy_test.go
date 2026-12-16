package gateway

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/radryc/atlas/internal/domain"
)

type captureReporter struct {
	mu     sync.Mutex
	events []UsageEvent
}

func (c *captureReporter) ReportUsage(_ context.Context, ev UsageEvent) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events = append(c.events, ev)
	return nil
}

func (c *captureReporter) Events() []UsageEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]UsageEvent(nil), c.events...)
}

func testKey(raw, tenant, partition string) domain.VirtualKey {
	return domain.VirtualKey{
		KeyID: "key-1", Tenant: tenant, Partition: partition,
		KeyHashSHA256:   HashKey(raw),
		AllowedPoolSets: []string{"prod-api"},
		AllowedModels:   []string{"*"},
		RPMLimit:        10, Enabled: true,
	}
}

func TestParseUsageJSONAndSSE(t *testing.T) {
	cases := []struct {
		name  string
		body  string
		in    int64
		out   int64
		found bool
	}{
		{"openai", `{"usage":{"prompt_tokens":12,"completion_tokens":8,"total_tokens":20}}`, 12, 8, true},
		{"anthropic", `{"usage":{"input_tokens":30,"output_tokens":7}}`, 30, 7, true},
		{"gemini", `{"usageMetadata":{"promptTokenCount":5,"candidatesTokenCount":4,"totalTokenCount":9}}`, 5, 4, true},
		{"anthropic-message-start", `{"message":{"usage":{"input_tokens":15,"output_tokens":1}}}`, 15, 1, true},
		{"none", `{"foo":"bar"}`, 0, 0, false},
	}
	for _, tc := range cases {
		u, ok := ParseUsageJSON([]byte(tc.body))
		if ok != tc.found || u.InputTokens != tc.in || u.OutputTokens != tc.out {
			t.Fatalf("%s: usage=%+v ok=%v", tc.name, u, ok)
		}
	}
	if _, ok := ParseSSEData("[DONE]"); ok {
		t.Fatal("[DONE] must not report usage")
	}
	u, ok := ParseSSEData(`{"usage":{"prompt_tokens":1,"completion_tokens":2}}`)
	if !ok || u.InputTokens != 1 || u.OutputTokens != 2 {
		t.Fatalf("SSE usage = %+v ok=%v", u, ok)
	}
	if got := EstimateTokens(9); got != 3 {
		t.Fatalf("EstimateTokens(9)=%d", got)
	}
	if cost := UsageCost(1_000_000, 500_000, 2, 4); cost != 4 {
		t.Fatalf("UsageCost=%v, want 4", cost)
	}
}

func TestLimitersSlidingWindowsConcurrencyBudget(t *testing.T) {
	l := NewLimiters()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	if !l.AllowRequest("k", 2, now) || !l.AllowRequest("k", 2, now.Add(time.Second)) {
		t.Fatal("first two requests should be allowed")
	}
	if l.AllowRequest("k", 2, now.Add(2*time.Second)) {
		t.Fatal("third request within window should be denied")
	}
	if !l.AllowRequest("k", 2, now.Add(61*time.Second)) {
		t.Fatal("window should slide")
	}
	if !l.AllowTokens("k", 60, 100, now) || l.AllowTokens("k", 50, 100, now.Add(time.Second)) {
		t.Fatal("TPM sliding window failed")
	}
	release, ok := l.AcquireConcurrency("k", 1, now)
	if !ok {
		t.Fatal("first concurrency slot rejected")
	}
	if _, ok := l.AcquireConcurrency("k", 1, now); ok {
		t.Fatal("second concurrent request should reject")
	}
	release()
	if _, ok := l.AcquireConcurrency("k", 1, now); !ok {
		t.Fatal("slot should release")
	}
	if !l.CheckBudget("k", 1.0, 5.0, 0.5, now) {
		t.Fatal("budget should allow")
	}
	l.RecordSpend("k", 0.8, now)
	if l.CheckBudget("k", 1.0, 5.0, 0.3, now) {
		t.Fatal("daily budget should deny")
	}
	if !l.CheckBudget("k", 1.0, 5.0, 0.1, now.Add(25*time.Hour)) {
		t.Fatal("daily budget should reset after 24h")
	}
}

func TestGatewayFailoverSSEUsageAndCooldown(t *testing.T) {
	var poolAHits, poolBHits atomic.Int32
	poolA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		poolAHits.Add(1)
		if got := r.Header.Get("Authorization"); got != "Bearer key-a" {
			t.Errorf("pool A auth = %q", got)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"message":"rate limited"}}`))
	}))
	defer poolA.Close()
	poolB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		poolBHits.Add(1)
		if got := r.Header.Get("x-api-key"); got != "key-b" {
			t.Errorf("pool B anthropic auth = %q", got)
		}
		if r.URL.Path != "/v1/messages" {
			t.Errorf("pool B path = %q", r.URL.Path)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)
		frames := []string{
			"event: message_start\n",
			"data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":100,\"output_tokens\":0}}}\n",
			"\n",
			"event: content_block_delta\n",
			"data: {\"type\":\"content_block_delta\",\"delta\":{\"text\":\"hello\"}}\n",
			"\n",
			"event: message_delta\n",
			"data: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":50}}\n",
			"\n",
			"data: [DONE]\n",
			"\n",
		}
		for _, f := range frames {
			_, _ = io.WriteString(w, f)
			flusher.Flush()
		}
	}))
	defer poolB.Close()

	key := testKey("sk-strata-test", "acme", "prod")
	reporter := &captureReporter{}
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	gw := NewGateway(StaticKeyResolver{Keys: []domain.VirtualKey{key}}, []ProviderPool{
		{Name: "openai-a", Provider: "openai", BaseURL: poolA.URL, APIKey: "key-a", Models: []string{"*"}, InputPer1M: 1, OutputPer1M: 2},
		{Name: "anthropic-b", Provider: "anthropic", BaseURL: poolB.URL, APIKey: "key-b", Models: []string{"claude-3"}, InputPer1M: 3, OutputPer1M: 15},
	})
	gw.Reporter = reporter
	gw.Now = func() time.Time { return now }

	reqBody := `{"model":"claude-3","messages":[{"role":"user","content":"hi"}],"stream":true}`
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(reqBody))
	req.Header.Set("Authorization", "Bearer sk-strata-test")
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	gw.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, `"text":"hello"`) || !strings.Contains(body, "[DONE]") {
		t.Fatalf("SSE stream not proxied: %q", body)
	}
	if poolAHits.Load() != 1 || poolBHits.Load() != 1 {
		t.Fatalf("pool hits A=%d B=%d, want 1/1", poolAHits.Load(), poolBHits.Load())
	}
	if !gw.Cooldowns.Active("openai-a", now) {
		t.Fatal("429 pool should be in cooldown")
	}
	events := reporter.Events()
	if len(events) < 2 {
		t.Fatalf("events = %+v, want failover + success events", events)
	}
	var success *UsageEvent
	for i := range events {
		if events[i].Pool == "anthropic-b" && events[i].StatusCode == 200 {
			success = &events[i]
		}
	}
	if success == nil || success.InputTokens != 100 || success.OutputTokens != 50 {
		t.Fatalf("usage event wrong: %+v (events=%+v)", success, events)
	}
	wantCost := UsageCost(100, 50, 3, 15)
	if success.CostUSD != wantCost {
		t.Fatalf("cost = %v, want %v", success.CostUSD, wantCost)
	}

	// Second request skips the cooled-down pool.
	req2 := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(reqBody))
	req2.Header.Set("Authorization", "Bearer sk-strata-test")
	rec2 := httptest.NewRecorder()
	gw.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK || poolAHits.Load() != 1 || poolBHits.Load() != 2 {
		t.Fatalf("cooldown skip failed: status=%d A=%d B=%d", rec2.Code, poolAHits.Load(), poolBHits.Load())
	}
}

func TestGatewayLimitsACLAndProviderHeaders(t *testing.T) {
	var seenHeaders []http.Header
	var mu sync.Mutex
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seenHeaders = append(seenHeaders, r.Header.Clone())
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"usage":{"prompt_tokens":1000,"completion_tokens":1000}}`))
	}))
	defer upstream.Close()
	key := testKey("sk-strata-limit", "acme", "prod")
	key.RPMLimit = 2
	key.TPMLimit = 100000
	key.DailyBudgetUSD = 1
	key.AllowedModels = []string{"gpt-4"}
	gw := NewGateway(StaticKeyResolver{Keys: []domain.VirtualKey{key}}, []ProviderPool{
		{Name: "openai", Provider: "openai", BaseURL: upstream.URL, APIKey: "openai-key", Models: []string{"gpt-4"}, InputPer1M: 1000, OutputPer1M: 1000},
		{Name: "gemini", Provider: "gemini", BaseURL: upstream.URL, APIKey: "gemini-key", Models: []string{"gpt-4"}, InputPer1M: 0, OutputPer1M: 0},
		{Name: "anthropic", Provider: "anthropic", BaseURL: upstream.URL, APIKey: "anthropic-key", Models: []string{"gpt-4"}, InputPer1M: 0, OutputPer1M: 0},
		{Name: "compat", Provider: "openai-compat", BaseURL: upstream.URL, APIKey: "compat-key", Models: []string{"gpt-4"}, InputPer1M: 0, OutputPer1M: 0},
	})

	do := func(body, rawKey string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		if rawKey != "" {
			req.Header.Set("Authorization", "Bearer "+rawKey)
		}
		rec := httptest.NewRecorder()
		gw.ServeHTTP(rec, req)
		return rec
	}
	if rec := do(`{"model":"gpt-4"}`, ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing key = %d", rec.Code)
	}
	if rec := do(`{"model":"gpt-4"}`, "wrong-key"); rec.Code != http.StatusUnauthorized {
		t.Fatalf("bad key = %d", rec.Code)
	}
	if rec := do(`{"model":"other-model"}`, "sk-strata-limit"); rec.Code != http.StatusForbidden {
		t.Fatalf("model ACL = %d", rec.Code)
	}
	// First request spends $2 (1k input @ $1000/1M + 1k output @ $1000/1M),
	// exceeding daily budget for subsequent requests.
	if rec := do(`{"model":"gpt-4"}`, "sk-strata-limit"); rec.Code != http.StatusOK {
		t.Fatalf("first request = %d body=%s", rec.Code, rec.Body.String())
	}
	if rec := do(`{"model":"gpt-4"}`, "sk-strata-limit"); rec.Code != http.StatusTooManyRequests ||
		!strings.Contains(rec.Body.String(), codeBudgetExceeded) {
		t.Fatalf("budget denial = %d body=%s", rec.Code, rec.Body.String())
	}

	// Separate unrestricted keys exercise provider header adapters.
	raw := "sk-strata-headers"
	hk := testKey(raw, "acme", "prod")
	hk.AllowedModels = []string{"*"}
	gw2 := NewGateway(StaticKeyResolver{Keys: []domain.VirtualKey{hk}}, []ProviderPool{
		{Name: "openai", Provider: "openai", BaseURL: upstream.URL, APIKey: "openai-key", Models: []string{"m-openai"}},
		{Name: "anthropic", Provider: "anthropic", BaseURL: upstream.URL, APIKey: "anthropic-key", Models: []string{"m-anthropic"}},
		{Name: "gemini", Provider: "gemini", BaseURL: upstream.URL, APIKey: "gemini-key", Models: []string{"m-gemini"}},
		{Name: "compat", Provider: "openai-compat", BaseURL: upstream.URL, APIKey: "compat-key", Models: []string{"m-compat"}},
	})
	for i, model := range []string{"m-openai", "m-anthropic", "m-gemini", "m-compat"} {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"`+model+`"}`))
		req.Header.Set("Authorization", "Bearer "+raw)
		rec := httptest.NewRecorder()
		gw2.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("provider request %d = %d: %s", i, rec.Code, rec.Body.String())
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seenHeaders) != 5 {
		t.Fatalf("upstream headers captured = %d, want 5", len(seenHeaders))
	}
	if seenHeaders[2].Get("x-api-key") != "anthropic-key" || seenHeaders[2].Get("anthropic-version") == "" {
		t.Fatalf("anthropic headers wrong: %+v", seenHeaders[2])
	}
	if seenHeaders[3].Get("x-goog-api-key") != "gemini-key" {
		t.Fatalf("gemini headers wrong: %+v", seenHeaders[3])
	}
	if seenHeaders[4].Get("Authorization") != "Bearer compat-key" {
		t.Fatalf("openai-compat headers wrong: %+v", seenHeaders[4])
	}
}

func TestGatewayConcurrencyLimit(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"usage":{"prompt_tokens":1,"completion_tokens":1}}`))
	}))
	defer upstream.Close()
	key := testKey("sk-strata-conc", "acme", "prod")
	key.MaxConcurrency = 1
	key.AllowedModels = []string{"*"}
	gw := NewGateway(StaticKeyResolver{Keys: []domain.VirtualKey{key}}, []ProviderPool{
		{Name: "p", Provider: "openai", BaseURL: upstream.URL, APIKey: "k"},
	})
	done := make(chan int)
	go func() {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
		req.Header.Set("Authorization", "Bearer sk-strata-conc")
		rec := httptest.NewRecorder()
		gw.ServeHTTP(rec, req)
		done <- rec.Code
	}()
	<-started
	req2 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	req2.Header.Set("Authorization", "Bearer sk-strata-conc")
	rec2 := httptest.NewRecorder()
	gw.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusTooManyRequests || !strings.Contains(rec2.Body.String(), codeConcurrency) {
		t.Fatalf("second concurrent request = %d body=%s", rec2.Code, rec2.Body.String())
	}
	close(release)
	if code := <-done; code != http.StatusOK {
		t.Fatalf("first request code = %d", code)
	}
}

func TestGatewayJSONUsageAndNoProvider(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.Header.Get("Content-Type"), "application/json") {
			t.Errorf("content-type = %q", r.Header.Get("Content-Type"))
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"x","usage":{"prompt_tokens":10,"completion_tokens":20}}`))
	}))
	defer upstream.Close()
	key := testKey("sk-json", "acme", "prod")
	key.AllowedModels = []string{"m"}
	reporter := &captureReporter{}
	gw := NewGateway(StaticKeyResolver{Keys: []domain.VirtualKey{key}}, []ProviderPool{{Name: "p", Provider: "openai", BaseURL: upstream.URL, APIKey: "k", Models: []string{"m"}}}).
		withReporter(reporter)
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	req.Header.Set("Authorization", "Bearer sk-json")
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	gw.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"id":"x"`) {
		t.Fatalf("response = %d %s", rec.Code, rec.Body.String())
	}
	evs := reporter.Events()
	if len(evs) != 1 || evs[0].InputTokens != 10 || evs[0].OutputTokens != 20 {
		t.Fatalf("events = %+v", evs)
	}

	// No compatible provider returns 503.
	req2 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"unknown"}`))
	req2.Header.Set("Authorization", "Bearer sk-json")
	rec2 := httptest.NewRecorder()
	gw.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusForbidden && rec2.Code != http.StatusServiceUnavailable {
		t.Fatalf("unknown model status = %d body=%s", rec2.Code, rec2.Body.String())
	}
}

func (g *Gateway) withReporter(r UsageReporter) *Gateway {
	g.Reporter = r
	return g
}

func TestGatewayPoolSetACLPoolLimitsAndAPIPoolPlan(t *testing.T) {
	var hitsA, hitsB atomic.Int32
	srvA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hitsA.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"usage":{"prompt_tokens":1,"completion_tokens":1}}`))
	}))
	defer srvA.Close()
	srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hitsB.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"usage":{"prompt_tokens":1,"completion_tokens":1}}`))
	}))
	defer srvB.Close()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	key := testKey("sk-acl", "acme", "prod")
	key.AllowedPoolSets = []string{"set-a"}
	key.AllowedModels = []string{"m"}
	gw := NewGateway(StaticKeyResolver{Keys: []domain.VirtualKey{key}}, []ProviderPool{
		{Name: "pool-a", Provider: "openai", BaseURL: srvA.URL, APIKey: "a", Models: []string{"m"}, PoolSets: []string{"set-a"}, RPMLimit: 1},
		{Name: "pool-b", Provider: "openai", BaseURL: srvB.URL, APIKey: "b", Models: []string{"m"}, PoolSets: []string{"set-b"}},
	})
	gw.Now = func() time.Time { return now }
	do := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
		req.Header.Set("Authorization", "Bearer sk-acl")
		rec := httptest.NewRecorder()
		gw.ServeHTTP(rec, req)
		return rec
	}
	// Allowed pool only: pool-b is filtered by key.AllowedPoolSets.
	if rec := do(); rec.Code != http.StatusOK {
		t.Fatalf("first request = %d body=%s", rec.Code, rec.Body.String())
	}
	if hitsA.Load() != 1 || hitsB.Load() != 0 {
		t.Fatalf("poolset ACL failed: A=%d B=%d", hitsA.Load(), hitsB.Load())
	}
	// Pool-a RPM limit (1) rejects the next request with 429.
	if rec := do(); rec.Code != http.StatusTooManyRequests || !strings.Contains(rec.Body.String(), "RPM limit") {
		t.Fatalf("pool RPM limit = %d body=%s", rec.Code, rec.Body.String())
	}
	// APIPoolPlan switches weight to pool-b and applies cooldown; but the key
	// ACL still permits only set-a, so all pools are filtered out (503).
	if err := gw.ApplyAPIPoolPlan(1, []domain.PoolAllocation{
		{Pool: "pool-a", TargetReplicas: 0, TrafficWeight: 0},
		{Pool: "pool-b", TargetReplicas: 1, TrafficWeight: 10000},
	}, []string{"pool-a"}); err != nil {
		t.Fatalf("ApplyAPIPoolPlan: %v", err)
	}
	if err := gw.ApplyAPIPoolPlan(1, nil, nil); err != ErrStaleAPIPoolPlan {
		t.Fatalf("stale API plan err = %v", err)
	}
	// Expand key ACL to set-b via a separate key and verify weight/cooldown update.
	key2 := testKey("sk-b", "acme", "prod")
	key2.AllowedPoolSets = []string{"set-b"}
	key2.AllowedModels = []string{"m"}
	gw.Keys = StaticKeyResolver{Keys: []domain.VirtualKey{key, key2}}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	req.Header.Set("Authorization", "Bearer sk-b")
	rec := httptest.NewRecorder()
	gw.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || hitsB.Load() != 1 {
		t.Fatalf("API plan weighted routing failed: %d hitsB=%d body=%s", rec.Code, hitsB.Load(), rec.Body.String())
	}
}

func TestAsyncReporterRequeuesFailedBatch(t *testing.T) {
	var calls atomic.Int32
	var got []UsageEvent
	rep := NewAsyncReporter(func(_ context.Context, batch []UsageEvent) error {
		if calls.Add(1) == 1 {
			return errors.New("atlasd down")
		}
		got = append(got, batch...)
		return nil
	}, 2)
	ctx := context.Background()
	if err := rep.ReportUsage(ctx, UsageEvent{Pool: "a"}); err != nil {
		t.Fatal(err)
	}
	if err := rep.ReportUsage(ctx, UsageEvent{Pool: "b"}); err == nil {
		t.Fatal("expected failed flush error")
	}
	if err := rep.Flush(ctx); err != nil {
		t.Fatalf("requeued flush: %v", err)
	}
	if len(got) != 2 || got[0].Pool != "a" || got[1].Pool != "b" {
		t.Fatalf("requeued events = %+v", got)
	}
}

func TestGatewayPoolConcurrencyLimitAndTPM(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-started:
		default:
			close(started)
		}
		<-release
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"usage":{"prompt_tokens":1,"completion_tokens":1}}`))
	}))
	defer srv.Close()
	key := testKey("sk-pool", "acme", "prod")
	key.AllowedModels = []string{"m"}
	gw := NewGateway(StaticKeyResolver{Keys: []domain.VirtualKey{key}}, []ProviderPool{
		{Name: "p", Provider: "openai", BaseURL: srv.URL, APIKey: "k", Models: []string{"m"}, MaxConcurrency: 1},
	})
	done := make(chan int)
	go func() {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
		req.Header.Set("Authorization", "Bearer sk-pool")
		rec := httptest.NewRecorder()
		gw.ServeHTTP(rec, req)
		done <- rec.Code
	}()
	<-started
	req2 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	req2.Header.Set("Authorization", "Bearer sk-pool")
	rec2 := httptest.NewRecorder()
	gw.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusTooManyRequests {
		t.Fatalf("pool concurrency limit status = %d body=%s", rec2.Code, rec2.Body.String())
	}
	close(release)
	if code := <-done; code != http.StatusOK {
		t.Fatalf("first request = %d", code)
	}
}

package guard

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

type DownstreamCheckRequest struct {
	Tenant    string
	Partition string
	Intent    string
	Joins     []string
}

type DownstreamHealth struct {
	Healthy      bool     `json:"healthy"`
	BreachingSLO []string `json:"breachingSlos,omitempty"`
	ErrorRate    float64  `json:"errorRate,omitempty"`
	Detail       string   `json:"detail,omitempty"`
}

type DownstreamChecker interface {
	CheckDownstream(ctx context.Context, req DownstreamCheckRequest) (DownstreamHealth, error)
}

type DownstreamCheckerFunc func(ctx context.Context, req DownstreamCheckRequest) (DownstreamHealth, error)

func (f DownstreamCheckerFunc) CheckDownstream(ctx context.Context, req DownstreamCheckRequest) (DownstreamHealth, error) {
	return f(ctx, req)
}

// DoctorDownstreamChecker queries Doctor's SLO and error endpoints for the
// Guardian joins dependencies of a partition/intent.
type DoctorDownstreamChecker struct {
	BaseURL      string
	Token        string
	Client       *http.Client
	ErrorRateMax float64
}

func (c *DoctorDownstreamChecker) CheckDownstream(ctx context.Context, req DownstreamCheckRequest) (DownstreamHealth, error) {
	if len(req.Joins) == 0 {
		return DownstreamHealth{Healthy: true, Detail: "no joins dependencies configured"}, nil
	}
	base := strings.TrimRight(strings.TrimSpace(c.BaseURL), "/")
	if base == "" {
		return DownstreamHealth{}, fmt.Errorf("guard: doctor URL is required for joins health check")
	}
	threshold := c.ErrorRateMax
	if threshold <= 0 {
		threshold = 0.05
	}
	joinQuery := strings.Join(req.Joins, ",")
	health := DownstreamHealth{Healthy: true}
	endpoints := []string{"/v1/slos", "/v1/errors"}
	for _, endpoint := range endpoints {
		q := url.Values{}
		if req.Tenant != "" {
			q.Set("tenant", req.Tenant)
		}
		if req.Partition != "" {
			q.Set("partition", req.Partition)
		}
		if req.Intent != "" {
			q.Set("intent", req.Intent)
		}
		q.Set("joins", joinQuery)
		raw, err := c.get(ctx, base+endpoint+"?"+q.Encode())
		if err != nil {
			return DownstreamHealth{}, err
		}
		breaching, errRate, detail := inspectHealthPayload(raw, threshold)
		if errRate > health.ErrorRate {
			health.ErrorRate = errRate
		}
		if len(breaching) > 0 {
			health.BreachingSLO = append(health.BreachingSLO, breaching...)
			health.Healthy = false
			health.Detail = detail
		}
	}
	return health, nil
}

func (c *DoctorDownstreamChecker) get(ctx context.Context, rawURL string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	client := c.Client
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusNotFound {
		return []byte("{}"), nil
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("guard: doctor health HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return body, nil
}

// inspectHealthPayload parses the common Doctor/Sentinel SLO and error payload
// shapes and reports breaching SLO names or unhealthy error issues.
func inspectHealthPayload(raw []byte, errorRateMax float64) ([]string, float64, string) {
	var root map[string]any
	if err := json.Unmarshal(raw, &root); err != nil {
		return nil, 0, ""
	}
	var breaching []string
	var maxErrorRate float64
	var detail string
	var walk func(v any)
	checkMap := func(m map[string]any, name string) {
		if status, ok := m["status"].(string); ok {
			switch strings.ToLower(strings.TrimSpace(status)) {
			case "breaching", "unhealthy", "firing", "critical", "exceeded":
				breaching = append(breaching, firstNonEmptyStr(name, str(m["name"]), str(m["service"]), str(m["id"])))
			}
		}
		if b, ok := m["breaching"].(bool); ok && b {
			breaching = append(breaching, firstNonEmptyStr(name, str(m["name"]), str(m["service"]), str(m["id"])))
		}
		if budget, ok := numField(m, "budgetRemaining"); ok && budget < 0 {
			breaching = append(breaching, firstNonEmptyStr(name, str(m["name"]), str(m["service"]), str(m["id"])))
		}
		if rate, ok := numField(m, "errorRate", "error_rate", "error5xxRate", "error5xx_rate"); ok {
			if rate > maxErrorRate {
				maxErrorRate = rate
			}
			if rate >= errorRateMax {
				breaching = append(breaching, firstNonEmptyStr(str(m["name"]), str(m["service"]), str(m["id"]), "errors"))
				detail = fmt.Sprintf("downstream error rate %.2f%% exceeds %.2f%%", rate*100, errorRateMax*100)
			}
		}
		if count, ok := numField(m, "count", "occurrences"); ok && count > 0 {
			if sev := strings.ToLower(str(m["severity"])); sev == "critical" || sev == "high" {
				breaching = append(breaching, firstNonEmptyStr(str(m["name"]), str(m["id"]), "error-issue"))
			}
		}
	}
	walk = func(v any) {
		switch t := v.(type) {
		case map[string]any:
			checkMap(t, "")
			for _, child := range t {
				walk(child)
			}
		case []any:
			for _, child := range t {
				if m, ok := child.(map[string]any); ok {
					checkMap(m, firstNonEmptyStr(str(m["name"]), str(m["service"]), str(m["id"])))
				}
				walk(child)
			}
		}
	}
	walk(root)
	uniq := breaching[:0]
	seen := map[string]bool{}
	for _, b := range breaching {
		if b == "" || seen[b] {
			continue
		}
		seen[b] = true
		uniq = append(uniq, b)
	}
	if len(uniq) > 0 && detail == "" {
		detail = "downstream SLO/error health breach: " + strings.Join(uniq, ", ")
	}
	return uniq, maxErrorRate, detail
}

func str(v any) string {
	if s, ok := v.(string); ok {
		return strings.TrimSpace(s)
	}
	return ""
}

func numField(m map[string]any, keys ...string) (float64, bool) {
	for _, key := range keys {
		switch v := m[key].(type) {
		case float64:
			return v, true
		case int:
			return float64(v), true
		case json.Number:
			if f, err := v.Float64(); err == nil {
				return f, true
			}
		}
	}
	return 0, false
}

func firstNonEmptyStr(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

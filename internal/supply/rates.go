package supply

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/radryc/atlas/internal/domain"
)

const DoctorRateMaxAge = 48 * time.Hour

type DoctorRate struct {
	Pool                 string    `json:"pool"`
	Currency             string    `json:"currency,omitempty"`
	VCPUHourlyUSD        float64   `json:"vcpuHourlyUsd"`
	MemoryGiBHourlyUSD   float64   `json:"memoryGiBHourlyUsd"`
	AccelHourlyUSD       float64   `json:"accelHourlyUsd"`
	InputPer1MTokensUSD  float64   `json:"inputPer1MTokensUsd"`
	OutputPer1MTokensUSD float64   `json:"outputPer1MTokensUsd"`
	UpdatedAt            time.Time `json:"updatedAt"`
	Source               string    `json:"source,omitempty"`
	Fresh                bool      `json:"fresh,omitempty"`
	Stale                bool      `json:"stale,omitempty"`
}

type RateBlend struct {
	Rates      map[string]domain.PoolRate
	StalePools map[string]bool
	UsedDoctor bool
	Stale      bool
}

// BlendRates overlays fresh doctor-cost effective rates onto bootstrap
// PoolRate documents. Freshness threshold is 48h (DoctorRateMaxAge); stale or
// missing doctor rates fall back to the declarative YAML and mark the pool
// stale for metrics/UI.
func BlendRates(bootstrap map[string]domain.PoolRate, doctor map[string]DoctorRate, now time.Time, maxAge time.Duration) RateBlend {
	if maxAge <= 0 {
		maxAge = DoctorRateMaxAge
	}
	out := make(map[string]domain.PoolRate, len(bootstrap)+len(doctor))
	for pool, r := range bootstrap {
		out[pool] = r
	}
	stale := map[string]bool{}
	usedDoctor := false
	pools := map[string]bool{}
	for pool := range bootstrap {
		pools[pool] = true
	}
	for pool := range doctor {
		pools[pool] = true
	}
	for pool := range pools {
		base, hasBase := out[pool]
		dr, hasDoctor := doctor[pool]
		fresh := false
		if hasDoctor {
			if dr.UpdatedAt.IsZero() {
				if !dr.Stale && dr.Fresh {
					// Some callers omit timestamps but explicitly mark fresh.
					fresh = true
				}
			} else {
				age := now.Sub(dr.UpdatedAt)
				fresh = age >= -5*time.Minute && age <= maxAge
			}
			if dr.Stale {
				fresh = false
			}
		}
		if !fresh {
			stale[pool] = true
			if hasBase {
				out[pool] = base
			} else if hasDoctor {
				rate := rateFromDoctor(dr, pool)
				rate.Spec.Source = "bootstrap"
				if rate.Spec.UpdatedAt.IsZero() {
					rate.Spec.UpdatedAt = dr.UpdatedAt
				}
				out[pool] = rate
			}
			continue
		}
		rate := rateFromDoctor(dr, pool)
		if hasBase {
			rate.Metadata = base.Metadata
			rate.Spec.Currency = firstNonEmptyString(dr.Currency, base.Spec.Currency, "USD")
			if dr.VCPUHourlyUSD == 0 {
				rate.Spec.VCPUHourlyUSD = base.Spec.VCPUHourlyUSD
			}
			if dr.MemoryGiBHourlyUSD == 0 {
				rate.Spec.MemoryGiBHourlyUSD = base.Spec.MemoryGiBHourlyUSD
			}
			if dr.AccelHourlyUSD == 0 {
				rate.Spec.AccelHourlyUSD = base.Spec.AccelHourlyUSD
			}
			if dr.InputPer1MTokensUSD == 0 {
				rate.Spec.InputPer1MTokensUSD = base.Spec.InputPer1MTokensUSD
			}
			if dr.OutputPer1MTokensUSD == 0 {
				rate.Spec.OutputPer1MTokensUSD = base.Spec.OutputPer1MTokensUSD
			}
			rate.Spec.EgressUSDPerGBTo = base.Spec.EgressUSDPerGBTo
		} else {
			rate.Spec.Currency = firstNonEmptyString(dr.Currency, "USD")
		}
		if rate.Spec.UpdatedAt.IsZero() {
			rate.Spec.UpdatedAt = now
		}
		out[pool] = rate
		usedDoctor = true
	}
	return RateBlend{Rates: out, StalePools: stale, UsedDoctor: usedDoctor, Stale: len(stale) > 0}
}

func rateFromDoctor(dr DoctorRate, pool string) domain.PoolRate {
	updated := dr.UpdatedAt
	return domain.PoolRate{
		APIVersion: domain.APIVersionV1Alpha1,
		Kind:       "PoolRate",
		Metadata:   domain.ObjectMeta{Name: "rate-" + pool},
		Spec: domain.PoolRateSpec{
			Pool:                 pool,
			Currency:             firstNonEmptyString(dr.Currency, "USD"),
			VCPUHourlyUSD:        dr.VCPUHourlyUSD,
			MemoryGiBHourlyUSD:   dr.MemoryGiBHourlyUSD,
			AccelHourlyUSD:       dr.AccelHourlyUSD,
			InputPer1MTokensUSD:  dr.InputPer1MTokensUSD,
			OutputPer1MTokensUSD: dr.OutputPer1MTokensUSD,
			Source:               "doctor-cost",
			UpdatedAt:            updated,
		},
	}
}

func firstNonEmptyString(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

// HTTPDoctorRateClient fetches /v1/cost/rates from doctor-query.
type HTTPDoctorRateClient struct {
	BaseURL string
	Token   string
	Client  *http.Client
}

func (c *HTTPDoctorRateClient) Fetch(ctx context.Context, tenant string) (map[string]DoctorRate, error) {
	base := strings.TrimRight(strings.TrimSpace(c.BaseURL), "/")
	if base == "" {
		return nil, fmt.Errorf("supply: doctor URL is required")
	}
	url := base + "/v1/cost/rates"
	if strings.TrimSpace(tenant) != "" {
		url += "?tenant=" + tenant
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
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
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("supply: doctor rates HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, err
	}
	var wrapper struct {
		Rates map[string]DoctorRate `json:"rates"`
	}
	if err := json.Unmarshal(raw, &wrapper); err == nil && wrapper.Rates != nil {
		return wrapper.Rates, nil
	}
	var direct map[string]DoctorRate
	if err := json.Unmarshal(raw, &direct); err != nil {
		return nil, fmt.Errorf("supply: decode doctor rates: %w", err)
	}
	return direct, nil
}

package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/radryc/atlas/internal/domain"
)

// DoctorTimelineEmitter publishes PlacementPlan decision traces to Doctor's
// /v1/atlas/events timeline endpoint.
type DoctorTimelineEmitter struct {
	BaseURL string
	Token   string
	Client  *http.Client
}

func NewDoctorTimelineEmitter(baseURL, token string) *DoctorTimelineEmitter {
	return &DoctorTimelineEmitter{BaseURL: strings.TrimRight(strings.TrimSpace(baseURL), "/"), Token: token}
}

func (e *DoctorTimelineEmitter) EmitDecision(ctx context.Context, plan domain.PlacementPlan) error {
	if e == nil || strings.TrimSpace(e.BaseURL) == "" {
		return nil
	}
	payload := map[string]any{
		"kind":              "atlas.decision",
		"workloadKey":       plan.WorkloadKey,
		"epoch":             plan.Epoch,
		"timestamp":         plan.GeneratedAt.UTC().Format(time.RFC3339Nano),
		"trigger":           plan.Trace.Trigger,
		"state":             plan.State,
		"expectedRelease":   plan.Trace.ExpectedRelease,
		"estimatedSpendUsd": plan.Trace.EstimatedSpendUSD,
		"summary":           plan.Trace.Summary,
		"allocations":       plan.Allocations,
		"trace":             plan.Trace,
	}
	if parts := strings.Split(plan.WorkloadKey, "/"); len(parts) == 3 {
		payload["tenant"] = parts[0]
		payload["partition"] = parts[1]
		payload["service"] = parts[2]
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.BaseURL+"/v1/atlas/events", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if e.Token != "" {
		req.Header.Set("Authorization", "Bearer "+e.Token)
	}
	client := e.Client
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("atlas: doctor timeline HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return nil
}

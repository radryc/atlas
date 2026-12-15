package gateway

import (
	"encoding/json"
	"fmt"
	"strings"
)

type Usage struct {
	InputTokens  int64
	OutputTokens int64
	TotalTokens  int64
	Found        bool
}

func (u Usage) Total() int64 {
	if u.TotalTokens > 0 {
		return u.TotalTokens
	}
	return u.InputTokens + u.OutputTokens
}

// ParseUsageJSON extracts usage metadata from OpenAI, Anthropic, Gemini, and
// OpenAI-compatible JSON payloads.
func ParseUsageJSON(data []byte) (Usage, bool) {
	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		return Usage{}, false
	}
	return parseUsageMap(raw)
}

func parseUsageMap(raw map[string]any) (Usage, bool) {
	var u Usage
	if usage, ok := raw["usage"].(map[string]any); ok {
		u.InputTokens = int64Field(usage, "prompt_tokens", "input_tokens")
		u.OutputTokens = int64Field(usage, "completion_tokens", "output_tokens")
		u.TotalTokens = int64Field(usage, "total_tokens")
		if u.InputTokens > 0 || u.OutputTokens > 0 || u.TotalTokens > 0 {
			u.Found = true
			return u, true
		}
	}
	if meta, ok := raw["usageMetadata"].(map[string]any); ok {
		u.InputTokens = int64Field(meta, "promptTokenCount")
		u.OutputTokens = int64Field(meta, "candidatesTokenCount")
		u.TotalTokens = int64Field(meta, "totalTokenCount")
		if u.InputTokens > 0 || u.OutputTokens > 0 || u.TotalTokens > 0 {
			u.Found = true
			return u, true
		}
	}
	// Anthropic streams usage in message_start.message.usage and
	// message_delta.usage.
	if msg, ok := raw["message"].(map[string]any); ok {
		if usage, ok := msg["usage"].(map[string]any); ok {
			u.InputTokens = int64Field(usage, "input_tokens", "prompt_tokens")
			u.OutputTokens = int64Field(usage, "output_tokens", "completion_tokens")
			if u.InputTokens > 0 || u.OutputTokens > 0 {
				u.Found = true
				return u, true
			}
		}
	}
	if delta, ok := raw["delta"].(map[string]any); ok {
		if u.OutputTokens == 0 {
			if v, ok := delta["stop_reason"].(string); ok && v != "" {
				// no token info here; other frames carry usage
			}
		}
	}
	return Usage{}, false
}

func int64Field(m map[string]any, keys ...string) int64 {
	for _, key := range keys {
		switch v := m[key].(type) {
		case float64:
			return int64(v)
		case int64:
			return v
		case int:
			return int64(v)
		case json.Number:
			if n, err := v.Int64(); err == nil {
				return n
			}
		}
	}
	return 0
}

// ParseSSEData extracts usage from an SSE data payload (without the "data: "
// prefix). It returns false for [DONE], heartbeats, and frames without usage.
func ParseSSEData(payload string) (Usage, bool) {
	payload = strings.TrimSpace(payload)
	if payload == "" || payload == "[DONE]" {
		return Usage{}, false
	}
	var raw map[string]any
	if err := json.Unmarshal([]byte(payload), &raw); err != nil {
		return Usage{}, false
	}
	return parseUsageMap(raw)
}

// mergeUsage keeps the maximum counts observed across SSE frames because
// providers split input/output usage across message_start and message_delta.
func mergeUsage(dst *Usage, src Usage) {
	if !src.Found {
		return
	}
	dst.Found = true
	if src.InputTokens > dst.InputTokens {
		dst.InputTokens = src.InputTokens
	}
	if src.OutputTokens > dst.OutputTokens {
		dst.OutputTokens = src.OutputTokens
	}
	if src.TotalTokens > dst.TotalTokens {
		dst.TotalTokens = src.TotalTokens
	}
}

func EstimateTokens(bytes int) int64 {
	if bytes <= 0 {
		return 0
	}
	t := int64((bytes + 3) / 4)
	if t < 1 {
		t = 1
	}
	return t
}

func UsageCost(inputTokens, outputTokens int64, inputPer1M, outputPer1M float64) float64 {
	return (float64(inputTokens)/1_000_000.0)*inputPer1M + (float64(outputTokens)/1_000_000.0)*outputPer1M
}

func mergeUsageError(frame string) error {
	return fmt.Errorf("gateway: invalid SSE frame %q", frame)
}

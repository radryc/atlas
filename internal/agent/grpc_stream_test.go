package agent

import (
	"crypto/tls"
	"testing"
)

func TestBuildClientTLSAppliesPQC(t *testing.T) {
	t.Setenv("STRATA_TLS_MODE", "required")
	t.Setenv("STRATA_TLS_PQC", "required")
	cfg, err := buildClientTLS(GRPCConfig{ServerName: "atlasd"})
	if err != nil {
		t.Fatalf("buildClientTLS: %v", err)
	}
	if cfg.MinVersion != tls.VersionTLS13 {
		t.Fatalf("MinVersion = %x, want TLS 1.3", cfg.MinVersion)
	}
	if len(cfg.CurvePreferences) == 0 || cfg.CurvePreferences[0] != tls.X25519MLKEM768 {
		t.Fatalf("CurvePreferences = %v, want X25519MLKEM768 first", cfg.CurvePreferences)
	}
}

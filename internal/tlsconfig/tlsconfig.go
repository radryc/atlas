// Package tlsconfig adapts the shared STRATA_TLS_* and STRATA_TLS_PQC
// environment contract for Atlas daemons and clients with hot-reloading
// certificates, SPIFFE URI SAN verification, and post-quantum hybrid ML-KEM
// TLS 1.3 key exchange via github.com/radryc/monofs/pkg/pqtls.
package tlsconfig

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/radryc/monofs/pkg/pqtls"
)

// Mode controls whether a service speaks plaintext, TLS, or mTLS.
type Mode string

const (
	ModeOff      Mode = "off"
	ModeOptional Mode = "optional"
	ModeRequired Mode = "required"
)

// Default paths used by the local PKI installer and Kubernetes mounts.
const (
	DefaultDir      = "/var/run/secrets/strata-tls"
	DefaultCertFile = DefaultDir + "/tls.crt"
	DefaultKeyFile  = DefaultDir + "/tls.key"
	DefaultCAFile   = DefaultDir + "/ca.crt"
)

// EnvConfig is the standard STRATA_TLS_* contract shared across Strata.
type EnvConfig struct {
	Mode              Mode
	CertFile          string
	KeyFile           string
	CAFile            string
	ServerName        string
	RequireClientCert bool
	AllowedSPIFFEIDs  []string
	ExpectedSPIFFEIDs []string
	PQC               string
}

// Load reads and validates STRATA_TLS_* from the process environment.
func Load() (EnvConfig, error) {
	cfg := EnvConfig{
		Mode:       Mode(strings.ToLower(strings.TrimSpace(os.Getenv("STRATA_TLS_MODE")))),
		CertFile:   envOrDefault("STRATA_TLS_CERT_FILE", DefaultCertFile),
		KeyFile:    envOrDefault("STRATA_TLS_KEY_FILE", DefaultKeyFile),
		CAFile:     envOrDefault("STRATA_TLS_CA_FILE", DefaultCAFile),
		ServerName: strings.TrimSpace(os.Getenv("STRATA_TLS_SERVER_NAME")),
	}
	if cfg.Mode == "" {
		cfg.Mode = ModeOff
	}
	switch cfg.Mode {
	case ModeOff, ModeOptional, ModeRequired:
	default:
		return EnvConfig{}, fmt.Errorf("tlsconfig: invalid STRATA_TLS_MODE %q (want off, optional or required)", cfg.Mode)
	}

	pqc := strings.ToLower(strings.TrimSpace(os.Getenv("STRATA_TLS_PQC")))
	if pqc == "" {
		pqc = "preferred"
	}
	switch pqc {
	case "off", "preferred", "required":
	default:
		return EnvConfig{}, fmt.Errorf("tlsconfig: invalid STRATA_TLS_PQC %q (want off, preferred or required)", pqc)
	}
	cfg.PQC = pqc

	requireClient := envOrDefault("STRATA_TLS_REQUIRE_CLIENT_CERT", "true")
	val, err := strconv.ParseBool(requireClient)
	if err != nil {
		return EnvConfig{}, fmt.Errorf("tlsconfig: invalid STRATA_TLS_REQUIRE_CLIENT_CERT: %w", err)
	}
	cfg.RequireClientCert = val
	cfg.AllowedSPIFFEIDs = splitList(os.Getenv("STRATA_TLS_ALLOWED_SPIFFE_IDS"))
	cfg.ExpectedSPIFFEIDs = splitList(os.Getenv("STRATA_TLS_EXPECTED_SPIFFE_IDS"))
	return cfg, nil
}

// ApplyPQC applies the shared STRATA_TLS_PQC policy to cfg.
func ApplyPQC(cfg *tls.Config) (*tls.Config, error) {
	return pqtls.Apply(cfg)
}

// ServerTLS builds a *tls.Config for an Atlas gRPC or TLS server.
func ServerTLS(legacyCert, legacyKey, legacyCA string, requireClient bool) (*tls.Config, bool, error) {
	env, err := Load()
	if err != nil {
		return nil, false, err
	}

	legacyCert = strings.TrimSpace(legacyCert)
	legacyKey = strings.TrimSpace(legacyKey)
	legacyCA = strings.TrimSpace(legacyCA)

	if env.Mode == ModeOff {
		if legacyCert == "" && legacyKey == "" {
			return nil, false, nil
		}
		if (legacyCert == "") != (legacyKey == "") {
			return nil, false, errors.New("tlsconfig: server TLS requires both a certificate and a key")
		}
		tlsCfg, err := buildServerTLS(legacyCert, legacyKey, legacyCA, requireClient || legacyCA != "", nil)
		if err != nil {
			return nil, false, err
		}
		tlsCfg, err = ApplyPQC(tlsCfg)
		if err != nil {
			return nil, false, err
		}
		return tlsCfg, true, nil
	}

	certFile := firstNonEmpty(strings.TrimSpace(os.Getenv("STRATA_TLS_CERT_FILE")), legacyCert, env.CertFile)
	keyFile := firstNonEmpty(strings.TrimSpace(os.Getenv("STRATA_TLS_KEY_FILE")), legacyKey, env.KeyFile)
	caFile := firstNonEmpty(strings.TrimSpace(os.Getenv("STRATA_TLS_CA_FILE")), legacyCA, env.CAFile)

	if env.Mode == ModeOptional && strings.TrimSpace(os.Getenv("STRATA_TLS_CERT_FILE")) == "" && legacyCert == "" {
		if _, statErr := os.Stat(certFile); statErr != nil {
			return nil, false, nil
		}
	}
	if certFile == "" || keyFile == "" {
		return nil, false, fmt.Errorf("tlsconfig: STRATA_TLS_MODE=%s requires STRATA_TLS_CERT_FILE and STRATA_TLS_KEY_FILE", env.Mode)
	}

	reqClient := env.RequireClientCert || requireClient
	if env.Mode == ModeOptional && caFile != "" && !fileExists(caFile) && !requireClient {
		caFile = ""
		reqClient = false
	}

	tlsCfg, err := buildServerTLS(certFile, keyFile, caFile, reqClient, env.AllowedSPIFFEIDs)
	if err != nil {
		return nil, false, err
	}
	tlsCfg, err = ApplyPQC(tlsCfg)
	if err != nil {
		return nil, false, err
	}
	return tlsCfg, true, nil
}

// ServerTLSHTTP builds a *tls.Config for an Atlas HTTP server. Optional mode
// keeps HTTP plaintext unless an explicit legacy certificate is supplied.
func ServerTLSHTTP(legacyCert, legacyKey, legacyCA string, requireClient bool) (*tls.Config, bool, error) {
	env, err := Load()
	if err != nil {
		return nil, false, err
	}
	if env.Mode == ModeOptional && strings.TrimSpace(legacyCert) == "" {
		return nil, false, nil
	}
	return ServerTLS(legacyCert, legacyKey, legacyCA, requireClient)
}

// ClientTLS builds a *tls.Config for outbound Atlas gRPC or HTTP calls.
func ClientTLS(legacyCert, legacyKey, legacyCA, serverName string, allowedSPIFFE []string) (*tls.Config, bool, error) {
	env, err := Load()
	if err != nil {
		return nil, false, err
	}

	legacyCert = strings.TrimSpace(legacyCert)
	legacyKey = strings.TrimSpace(legacyKey)
	legacyCA = strings.TrimSpace(legacyCA)
	serverName = strings.TrimSpace(serverName)

	if env.Mode == ModeOff {
		if legacyCert == "" && legacyKey == "" && legacyCA == "" && serverName == "" && len(allowedSPIFFE) == 0 {
			return nil, false, nil
		}
		if (legacyCert == "") != (legacyKey == "") {
			return nil, false, errors.New("tlsconfig: client TLS requires both a certificate and a key")
		}
		tlsCfg, err := buildClientTLS(legacyCert, legacyKey, legacyCA, serverName, allowedSPIFFE)
		if err != nil {
			return nil, false, err
		}
		tlsCfg, err = ApplyPQC(tlsCfg)
		if err != nil {
			return nil, false, err
		}
		return tlsCfg, true, nil
	}

	certFile := firstNonEmpty(strings.TrimSpace(os.Getenv("STRATA_TLS_CERT_FILE")), legacyCert, env.CertFile)
	keyFile := firstNonEmpty(strings.TrimSpace(os.Getenv("STRATA_TLS_KEY_FILE")), legacyKey, env.KeyFile)
	caFile := firstNonEmpty(strings.TrimSpace(os.Getenv("STRATA_TLS_CA_FILE")), legacyCA, env.CAFile)
	effServerName := firstNonEmpty(env.ServerName, serverName)

	if strings.TrimSpace(os.Getenv("STRATA_TLS_CERT_FILE")) == "" && legacyCert == "" {
		if !fileExists(certFile) || !fileExists(keyFile) {
			certFile, keyFile = "", ""
		}
	}
	if (certFile == "") != (keyFile == "") {
		return nil, false, errors.New("tlsconfig: client TLS requires both a certificate and a key")
	}

	if strings.TrimSpace(os.Getenv("STRATA_TLS_CA_FILE")) == "" && legacyCA == "" && !fileExists(caFile) {
		if env.Mode == ModeRequired {
			return nil, false, fmt.Errorf("tlsconfig: STRATA_TLS_CA_FILE %q is not readable in required mode", caFile)
		}
		caFile = ""
	}

	spiffe := allowedSPIFFE
	if len(spiffe) == 0 {
		spiffe = env.ExpectedSPIFFEIDs
	}
	tlsCfg, err := buildClientTLS(certFile, keyFile, caFile, effServerName, spiffe)
	if err != nil {
		return nil, false, err
	}
	tlsCfg, err = ApplyPQC(tlsCfg)
	if err != nil {
		return nil, false, err
	}
	return tlsCfg, true, nil
}

// VerifyPeerSPIFFE enforces that the verified peer leaf cert contains at
// least one URI SAN matching allowedIDs.
func VerifyPeerSPIFFE(allowedIDs []string) func(rawCerts [][]byte, verifiedChains [][]*x509.Certificate) error {
	allowed := make(map[string]struct{}, len(allowedIDs))
	for _, id := range allowedIDs {
		if id = strings.TrimSpace(id); id != "" {
			allowed[id] = struct{}{}
		}
	}
	return func(_ [][]byte, verifiedChains [][]*x509.Certificate) error {
		if len(verifiedChains) == 0 || len(verifiedChains[0]) == 0 {
			return errors.New("tlsconfig: no verified peer certificate chain")
		}
		leaf := verifiedChains[0][0]
		for _, uri := range leaf.URIs {
			if _, ok := allowed[uri.String()]; ok {
				return nil
			}
		}
		got := make([]string, 0, len(leaf.URIs))
		for _, uri := range leaf.URIs {
			got = append(got, uri.String())
		}
		return fmt.Errorf("tlsconfig: peer certificate SPIFFE IDs %v not in allowlist", got)
	}
}

func buildServerTLS(certFile, keyFile, caFile string, requireClient bool, allowedSPIFFE []string) (*tls.Config, error) {
	reloader, err := newCertReloader(certFile, keyFile)
	if err != nil {
		return nil, err
	}
	cfg := &tls.Config{
		MinVersion:     tls.VersionTLS12,
		GetCertificate: reloader.GetCertificate,
	}
	if caFile != "" {
		pool, err := loadCAPool(caFile)
		if err != nil {
			return nil, err
		}
		cfg.ClientCAs = pool
	}
	if requireClient {
		if caFile == "" {
			return nil, errors.New("tlsconfig: CAFile is required when client certs are required")
		}
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
	} else if caFile != "" {
		cfg.ClientAuth = tls.VerifyClientCertIfGiven
	}
	if len(allowedSPIFFE) > 0 {
		cfg.VerifyPeerCertificate = VerifyPeerSPIFFE(allowedSPIFFE)
	}
	return cfg, nil
}

func buildClientTLS(certFile, keyFile, caFile, serverName string, allowedSPIFFE []string) (*tls.Config, error) {
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: serverName,
	}
	if certFile != "" || keyFile != "" {
		reloader, err := newCertReloader(certFile, keyFile)
		if err != nil {
			return nil, err
		}
		cfg.GetClientCertificate = reloader.GetClientCertificate
	}
	if caFile != "" {
		pool, err := loadCAPool(caFile)
		if err != nil {
			return nil, err
		}
		cfg.RootCAs = pool
	}
	if len(allowedSPIFFE) > 0 {
		cfg.VerifyPeerCertificate = VerifyPeerSPIFFE(allowedSPIFFE)
	}
	return cfg, nil
}

type certReloader struct {
	certFile    string
	keyFile     string
	mu          sync.RWMutex
	cert        *tls.Certificate
	certModTime time.Time
	keyModTime  time.Time
}

func newCertReloader(certFile, keyFile string) (*certReloader, error) {
	if certFile == "" || keyFile == "" {
		return nil, errors.New("tlsconfig: both CertFile and KeyFile must be provided")
	}
	r := &certReloader{certFile: certFile, keyFile: keyFile}
	if _, err := r.reload(); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *certReloader) reload() (*tls.Certificate, error) {
	certInfo, err := os.Stat(r.certFile)
	if err != nil {
		return nil, fmt.Errorf("tlsconfig: stat cert %q: %w", r.certFile, err)
	}
	keyInfo, err := os.Stat(r.keyFile)
	if err != nil {
		return nil, fmt.Errorf("tlsconfig: stat key %q: %w", r.keyFile, err)
	}
	pair, err := tls.LoadX509KeyPair(r.certFile, r.keyFile)
	if err != nil {
		return nil, fmt.Errorf("tlsconfig: load keypair (%q, %q): %w", r.certFile, r.keyFile, err)
	}
	if pair.Leaf == nil && len(pair.Certificate) > 0 {
		if leaf, parseErr := x509.ParseCertificate(pair.Certificate[0]); parseErr == nil {
			pair.Leaf = leaf
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cert = &pair
	r.certModTime = certInfo.ModTime()
	r.keyModTime = keyInfo.ModTime()
	return r.cert, nil
}

func (r *certReloader) getCertificate() (*tls.Certificate, error) {
	certInfo, err := os.Stat(r.certFile)
	if err != nil {
		return nil, fmt.Errorf("tlsconfig: stat cert %q: %w", r.certFile, err)
	}
	keyInfo, err := os.Stat(r.keyFile)
	if err != nil {
		return nil, fmt.Errorf("tlsconfig: stat key %q: %w", r.keyFile, err)
	}
	r.mu.RLock()
	cached := r.cert
	unchanged := cached != nil &&
		certInfo.ModTime().Equal(r.certModTime) &&
		keyInfo.ModTime().Equal(r.keyModTime)
	r.mu.RUnlock()
	if unchanged {
		return cached, nil
	}
	return r.reload()
}

func (r *certReloader) GetCertificate(_ *tls.ClientHelloInfo) (*tls.Certificate, error) {
	return r.getCertificate()
}

func (r *certReloader) GetClientCertificate(_ *tls.CertificateRequestInfo) (*tls.Certificate, error) {
	return r.getCertificate()
}

func loadCAPool(caFile string) (*x509.CertPool, error) {
	raw, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("tlsconfig: read CA %q: %w", caFile, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(raw) {
		return nil, fmt.Errorf("tlsconfig: no certificates in CA %q", caFile)
	}
	return pool, nil
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func fileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}

func splitList(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

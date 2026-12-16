package tlsconfig

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type testPKI struct {
	caFile     string
	serverCert string
	serverKey  string
	clientCert string
	clientKey  string
}

func newTestPKI(t *testing.T) testPKI {
	t.Helper()
	dir := t.TempDir()
	now := time.Now().Add(-time.Minute)

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "atlas-test-ca"},
		NotBefore:             now,
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	caFile := filepath.Join(dir, "ca.crt")
	writePEM(t, caFile, "CERTIFICATE", caDER)

	issue := func(name, spiffe string) (string, string) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		uri, err := url.Parse(spiffe)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(time.Now().UnixNano()),
			Subject:      pkix.Name{CommonName: name},
			NotBefore:    now,
			NotAfter:     now.Add(24 * time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
			ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
			DNSNames:     []string{"localhost", name},
			IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
			URIs:         []*url.URL{uri},
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		keyDER, err := x509.MarshalPKCS8PrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		certPath := filepath.Join(dir, name+".crt")
		keyPath := filepath.Join(dir, name+".key")
		writePEM(t, certPath, "CERTIFICATE", der)
		writePEM(t, keyPath, "PRIVATE KEY", keyDER)
		return certPath, keyPath
	}

	sCert, sKey := issue("atlasd", "spiffe://strata.local/ns/strata/sa/atlasd")
	cCert, cKey := issue("atlas-agent", "spiffe://strata.local/ns/strata/sa/atlas-agent")
	return testPKI{
		caFile:     caFile,
		serverCert: sCert,
		serverKey:  sKey,
		clientCert: cCert,
		clientKey:  cKey,
	}
}

func writePEM(t *testing.T, path, blockType string, der []byte) {
	t.Helper()
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestServerAndClientPQHandshake(t *testing.T) {
	pki := newTestPKI(t)
	t.Setenv("STRATA_TLS_MODE", "required")
	t.Setenv("STRATA_TLS_PQC", "required")
	t.Setenv("STRATA_TLS_CA_FILE", pki.caFile)

	t.Setenv("STRATA_TLS_CERT_FILE", pki.serverCert)
	t.Setenv("STRATA_TLS_KEY_FILE", pki.serverKey)
	t.Setenv("STRATA_TLS_ALLOWED_SPIFFE_IDS", "spiffe://strata.local/ns/strata/sa/atlas-agent")
	srvCfg, enabled, err := ServerTLS("", "", "", false)
	if err != nil || !enabled {
		t.Fatalf("ServerTLS: enabled=%v err=%v", enabled, err)
	}

	t.Setenv("STRATA_TLS_CERT_FILE", pki.clientCert)
	t.Setenv("STRATA_TLS_KEY_FILE", pki.clientKey)
	t.Setenv("STRATA_TLS_ALLOWED_SPIFFE_IDS", "")
	t.Setenv("STRATA_TLS_EXPECTED_SPIFFE_IDS", "spiffe://strata.local/ns/strata/sa/atlasd")
	cliCfg, enabled, err := ClientTLS("", "", "", "atlasd", nil)
	if err != nil || !enabled {
		t.Fatalf("ClientTLS: enabled=%v err=%v", enabled, err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	errCh := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			errCh <- err
			return
		}
		defer conn.Close()
		srv := tls.Server(conn, srvCfg)
		if err := srv.Handshake(); err != nil {
			errCh <- err
			return
		}
		_, _ = srv.Write([]byte("ok"))
		errCh <- nil
	}()
	cli, err := tls.Dial("tcp", ln.Addr().String(), cliCfg)
	if err != nil {
		t.Fatalf("client handshake: %v", err)
	}
	defer cli.Close()
	if err := <-errCh; err != nil {
		t.Fatalf("server handshake: %v", err)
	}

	state := cli.ConnectionState()
	if state.Version != tls.VersionTLS13 || state.CurveID != tls.X25519MLKEM768 {
		t.Fatalf("unexpected handshake state: version=%x curve=%v", state.Version, state.CurveID)
	}
}

func TestPQCRequiredRejectsClassicalClient(t *testing.T) {
	pki := newTestPKI(t)
	t.Setenv("STRATA_TLS_MODE", "required")
	t.Setenv("STRATA_TLS_PQC", "required")
	t.Setenv("STRATA_TLS_CA_FILE", pki.caFile)
	t.Setenv("STRATA_TLS_CERT_FILE", pki.serverCert)
	t.Setenv("STRATA_TLS_KEY_FILE", pki.serverKey)
	t.Setenv("STRATA_TLS_REQUIRE_CLIENT_CERT", "false")

	srvCfg, enabled, err := ServerTLS("", "", "", false)
	if err != nil || !enabled {
		t.Fatalf("ServerTLS: enabled=%v err=%v", enabled, err)
	}

	pool, err := loadCAPool(pki.caFile)
	if err != nil {
		t.Fatal(err)
	}
	classicalCli := &tls.Config{
		RootCAs:          pool,
		ServerName:       "atlasd",
		MinVersion:       tls.VersionTLS13,
		CurvePreferences: []tls.CurveID{tls.X25519, tls.CurveP256},
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	errCh := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			errCh <- err
			return
		}
		defer conn.Close()
		srv := tls.Server(conn, srvCfg)
		errCh <- srv.Handshake()
	}()
	cli, cliErr := tls.Dial("tcp", ln.Addr().String(), classicalCli)
	if cli != nil {
		_ = cli.Close()
	}
	srvErr := <-errCh
	if cliErr == nil && srvErr == nil {
		t.Fatal("expected classical-only client to be rejected when STRATA_TLS_PQC=required")
	}
}

func TestServerTLSHTTPDisabledInOptionalMode(t *testing.T) {
	t.Setenv("STRATA_TLS_MODE", "optional")
	cfg, enabled, err := ServerTLSHTTP("", "", "", false)
	if err != nil || enabled || cfg != nil {
		t.Fatalf("expected HTTP TLS disabled in optional mode, got cfg=%v enabled=%v err=%v", cfg, enabled, err)
	}
}

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"flag"
	"io"
	"math"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/tern/v2/migrate"
	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/config"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/token"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

func TestDocsRuntimeBuilderUsesSelectedTenant(t *testing.T) {
	staticRuntime := scriptrt.NewRuntime(slogt.New(t))
	tenantRuntime := scriptrt.NewRuntime(slogt.New(t))

	var fetchedTenantID string
	var constructedConfig string
	builder := newDocsRuntimeBuilder(
		true,
		staticRuntime,
		func(_ context.Context, tenantID string, _ tenant.ConfigRef) (tenant.ConfigSnapshot, error) {
			fetchedTenantID = tenantID
			return tenant.ConfigSnapshot{ConfigTOML: "tenant module config"}, nil
		},
		func(configTOML string) (*scriptrt.Runtime, error) {
			constructedConfig = configTOML
			return tenantRuntime, nil
		},
	)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/docs/starlark?tenant=tenant-a", nil)
	req = req.WithContext(tenant.NewContext(req.Context(), &tenant.TenantContext{TenantID: "tenant-a"}))

	got, err := builder(req)
	if err != nil {
		t.Fatalf("docs runtime builder returned error: %v", err)
	}
	if got != tenantRuntime {
		t.Fatal("docs runtime builder did not return the tenant runtime")
	}
	if fetchedTenantID != "tenant-a" {
		t.Errorf("fetched tenant ID = %q, want tenant-a", fetchedTenantID)
	}
	if constructedConfig != "tenant module config" {
		t.Errorf("constructed config = %q, want tenant module config", constructedConfig)
	}
}

func TestDocsRuntimeBuilderReturnsStaticRuntime(t *testing.T) {
	staticRuntime := scriptrt.NewRuntime(slogt.New(t))
	builder := newDocsRuntimeBuilder(
		false,
		staticRuntime,
		func(context.Context, string, tenant.ConfigRef) (tenant.ConfigSnapshot, error) {
			t.Fatal("static docs runtime must not fetch tenant config")
			return tenant.ConfigSnapshot{}, nil
		},
		func(string) (*scriptrt.Runtime, error) {
			t.Fatal("static docs runtime must not construct a tenant runtime")
			return nil, nil
		},
	)

	got, err := builder(httptest.NewRequest(http.MethodGet, "/api/v1/docs/starlark", nil))
	if err != nil {
		t.Fatalf("docs runtime builder returned error: %v", err)
	}
	if got != staticRuntime {
		t.Fatal("docs runtime builder did not return the static runtime")
	}
}

func TestTemporalCloudOptions(t *testing.T) {
	credentials, tlsConfig := temporalCloudOptions("")
	if credentials != nil {
		t.Fatal("expected credentials to stay nil when API key is empty")
	}
	if tlsConfig != nil {
		t.Fatal("expected TLS to stay nil when API key is empty")
	}

	credentials, tlsConfig = temporalCloudOptions("test-api-key")
	if credentials == nil {
		t.Fatal("expected credentials to be set when API key is present")
	}
	if tlsConfig == nil {
		t.Fatal("expected TLS to be set when API key is present")
	}
}

func TestTemporalGrpcCompression(t *testing.T) {
	if _, ok := temporalGrpcCompression(true).(*client.GrpcCompressionNone); !ok {
		t.Fatal("expected no gRPC compression when the payload codec compresses")
	}
	if _, ok := temporalGrpcCompression(false).(*client.GrpcCompressionGzip); !ok {
		t.Fatal("expected gRPC gzip when payloads are not compressed")
	}
}

func TestMaestroHTTPListenAddress(t *testing.T) {
	tests := []struct {
		name    string
		address string
		want    string
	}{
		{
			name:    "IPv4",
			address: "127.0.0.1",
			want:    "127.0.0.1:6787",
		},
		{
			name:    "IPv6",
			address: "::1",
			want:    "[::1]:6787",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := maestroHTTPListenAddress(&config.Config{
				MaestroListenAddress: tt.address,
				MaestroListenPort:    6787,
			})
			if got != tt.want {
				t.Fatalf("maestroHTTPListenAddress() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestMaestroHTTPListenerBindsLoopback(t *testing.T) {
	listenAddress := maestroHTTPListenAddress(&config.Config{
		MaestroListenAddress: "127.0.0.1",
		MaestroListenPort:    0,
	})
	listener, err := net.Listen("tcp", listenAddress)
	if err != nil {
		t.Fatalf("listen on %s: %v", listenAddress, err)
	}
	t.Cleanup(func() { listener.Close() })

	tcpAddress, ok := listener.Addr().(*net.TCPAddr)
	if !ok {
		t.Fatalf("listener address type = %T, want *net.TCPAddr", listener.Addr())
	}
	if !tcpAddress.IP.IsLoopback() {
		t.Fatalf("listener address = %s, want loopback", tcpAddress)
	}
}

func TestValidateAgentCallHomeConfig(t *testing.T) {
	valid := config.Config{
		AgentCallHomeListenPort:       9443,
		AgentCallHomeReplicaID:        "maestro-0",
		AgentCallHomeReplicaDNSDomain: "maestro-headless.example.com",
		AgentCallHomeTrustDomain:      "example.com",
		AgentCallHomeTLSCertFile:      "/certs/tls.crt",
		AgentCallHomeTLSKeyFile:       "/certs/tls.key",
		AgentCallHomeTLSCAFile:        "/certs/ca.crt",
	}
	if err := validateAgentCallHomeConfig(&valid); err != nil {
		t.Fatalf("validateAgentCallHomeConfig() error = %v", err)
	}

	missingReplicaID := valid
	missingReplicaID.AgentCallHomeReplicaID = ""
	if err := validateAgentCallHomeConfig(&missingReplicaID); err == nil || !strings.Contains(err.Error(), "replica ID") {
		t.Fatalf("validateAgentCallHomeConfig() error = %v, want missing replica ID", err)
	}
}

func TestLoadAgentCallHomeTLSRequiresClientCertificates(t *testing.T) {
	certFile, keyFile, caFile := writeTempCerts(t, t.TempDir())
	cfg := &config.Config{
		AgentCallHomeTLSCertFile: certFile,
		AgentCallHomeTLSKeyFile:  keyFile,
		AgentCallHomeTLSCAFile:   caFile,
	}

	serverTLS, clientTLS, err := loadAgentCallHomeTLS(cfg)
	if err != nil {
		t.Fatalf("loadAgentCallHomeTLS() error = %v", err)
	}
	if serverTLS.MinVersion != tls.VersionTLS13 || clientTLS.MinVersion != tls.VersionTLS13 {
		t.Fatal("Agent call-home TLS must require TLS 1.3")
	}
	if serverTLS.ClientAuth != tls.RequireAndVerifyClientCert || serverTLS.ClientCAs == nil {
		t.Fatal("Agent call-home server TLS must require a verified client certificate")
	}
	if clientTLS.RootCAs == nil || len(clientTLS.Certificates) != 1 {
		t.Fatal("Agent call-home replica client TLS must verify servers and present a certificate")
	}
	if clientTLS.ServerName != "" {
		t.Fatalf("Agent call-home replica TLS server name = %q, want target-derived default", clientTLS.ServerName)
	}

	cfg.AgentCallHomeReplicaTLSName = "maestro.example.com"
	_, clientTLS, err = loadAgentCallHomeTLS(cfg)
	if err != nil {
		t.Fatalf("loadAgentCallHomeTLS() with replica TLS server name error = %v", err)
	}
	if clientTLS.ServerName != "maestro.example.com" {
		t.Fatalf("Agent call-home replica TLS server name = %q, want maestro.example.com", clientTLS.ServerName)
	}
}

func TestNewMaestroCallHomeServerRegistersServices(t *testing.T) {
	portListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve Agent call-home port: %v", err)
	}
	port := portListener.Addr().(*net.TCPAddr).Port

	certFile, keyFile, caFile := writeTempCerts(t, t.TempDir())
	cfg := &config.Config{
		AgentCallHomeListenAddress:     "127.0.0.1",
		AgentCallHomeListenPort:        port,
		AgentCallHomeReplicaID:         "maestro-0",
		AgentCallHomeReplicaDNSDomain:  "maestro-headless.example.com",
		AgentCallHomeTrustDomain:       "example.com",
		AgentCallHomeTLSCertFile:       certFile,
		AgentCallHomeTLSKeyFile:        keyFile,
		AgentCallHomeTLSCAFile:         caFile,
		AgentCallHomeHeartbeatInterval: 10 * time.Second,
		AgentCallHomeLeaseDuration:     30 * time.Second,
		AgentCallHomeOperationTimeout:  30 * time.Second,
	}

	server, err := newMaestroCallHomeServer(cfg, dbtest.NewMaestroTestDB(t), portListener, slogt.New(t))
	if err != nil {
		t.Fatalf("newMaestroCallHomeServer() error = %v", err)
	}
	t.Cleanup(func() {
		if closeErr := server.Close(); closeErr != nil {
			t.Errorf("close Agent call-home server: %v", closeErr)
		}
	})

	services := server.server.GetServiceInfo()
	for _, service := range []string{
		"maestro.agentrelay.callhome.v1.AgentCallHome",
		"maestro.agentrelay.callhome.v1.MaestroReplicaRelay",
	} {
		if _, ok := services[service]; !ok {
			t.Errorf("registered services = %v, missing %s", services, service)
		}
	}
}

func TestTeleportAuthenticationWiring(t *testing.T) {
	maestroConfig := &config.Config{
		DisableNVProxyAuth: true,
		EnableTeleportAuth: true,
		TeleportIssuer:     "teleport.example.com",
		TeleportAudience:   "http://maestro.example.com:80",
		TeleportJWKSURL:    "https://teleport.example.com/.well-known/jwks.json",
	}
	authConfig := authConfigFromMaestro(maestroConfig)
	if authConfig.TeleportIssuer != maestroConfig.TeleportIssuer ||
		authConfig.TeleportAudience != maestroConfig.TeleportAudience ||
		authConfig.TeleportJWKSURL != maestroConfig.TeleportJWKSURL {
		t.Fatalf("Teleport config was not preserved: %+v", authConfig)
	}

	system, err := auth.Setup(t.Context(), authConfig, nil, http.NewServeMux(), slogt.New(t))
	if err != nil {
		t.Fatalf("auth.Setup() error = %v", err)
	}
	system.StopCleanup(nil)
	if err := system.RunCleanup(); err != nil {
		t.Fatalf("RunCleanup() error = %v", err)
	}
}

func TestOIDCAuthenticationWiring(t *testing.T) {
	maestroConfig := &config.Config{
		EnableOIDCAuth:    true,
		TrustedJWTIssuers: `[{"issuer":"https://issuer.example.org","audience":"maestro","jwksUrl":"https://issuer.example.org/keys"}]`,
	}
	authConfig := authConfigFromMaestro(maestroConfig)
	if !authConfig.EnableOIDC {
		t.Fatal("EnableOIDC = false, want true")
	}
	if authConfig.TrustedJWTIssuers != maestroConfig.TrustedJWTIssuers {
		t.Fatalf("TrustedJWTIssuers = %q, want %q", authConfig.TrustedJWTIssuers, maestroConfig.TrustedJWTIssuers)
	}

	system, err := auth.Setup(t.Context(), authConfig, nil, http.NewServeMux(), slogt.New(t))
	if err != nil {
		t.Fatalf("auth.Setup() error = %v", err)
	}
	system.StopCleanup(nil)
	if err := system.RunCleanup(); err != nil {
		t.Fatalf("RunCleanup() error = %v", err)
	}
}

func TestKubernetesAuthenticationWiring(t *testing.T) {
	maestroConfig := &config.Config{
		EnableKubernetesAuth:        true,
		KubernetesAuthIssuer:        "https://kubernetes.example.com",
		KubernetesAuthAudience:      "maestro",
		KubernetesAuthReviewTimeout: 3 * time.Second,
	}
	got := authConfigFromMaestro(maestroConfig)
	if !got.EnableKubernetes || got.KubernetesIssuer != maestroConfig.KubernetesAuthIssuer ||
		got.KubernetesAudience != maestroConfig.KubernetesAuthAudience ||
		got.KubernetesReviewTimeout != maestroConfig.KubernetesAuthReviewTimeout {
		t.Fatal("Kubernetes authentication settings were not passed to the auth system")
	}
}

func TestNewAuthorizer(t *testing.T) {
	const siteAdminGroup = "site-admins"

	tests := []struct {
		name         string
		provider     string
		wantRejected bool
		wantEnforced bool
	}{
		{name: "miscased rbac", provider: "RBAC", wantRejected: true},
		{name: "unknown provider", provider: "opa", wantRejected: true},
		{name: "none", provider: "none"},
		{name: "empty", provider: ""},
		{name: "rbac", provider: "rbac", wantEnforced: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer, err := newAuthorizer(&config.Config{AuthorizationProvider: tt.provider, SiteAdminGroups: siteAdminGroup}, slogt.New(t))
			if tt.wantRejected {
				providerErr, ok := errors.AsType[*unsupportedAuthorizationProviderError](err)
				if !ok {
					t.Fatalf("newAuthorizer() error = %v, want *unsupportedAuthorizationProviderError", err)
				}
				if providerErr.Provider != tt.provider {
					t.Fatalf("rejected provider = %q, want %q", providerErr.Provider, tt.provider)
				}
				if authorizer != nil {
					t.Fatalf("newAuthorizer() authorizer = %T, want nil", authorizer)
				}
				return
			}
			if err != nil {
				t.Fatalf("newAuthorizer() error = %v", err)
			}
			if authorizer == nil {
				t.Fatal("newAuthorizer() authorizer = nil, want non-nil")
			}
			if got := authz.Enforced(authorizer); got != tt.wantEnforced {
				t.Fatalf("authz.Enforced() = %v, want %v", got, tt.wantEnforced)
			}
			if !tt.wantEnforced {
				return
			}

			originalMux := http.NewServeMux()
			called := false
			authz.NewAuthorizedMux(originalMux, authorizer).HandleFunc("GET /admin", rbac.ScopeSiteAdmin, func(w http.ResponseWriter, _ *http.Request) {
				called = true
				w.WriteHeader(http.StatusOK)
			})

			rec := httptest.NewRecorder()
			originalMux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin", nil))
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("request without claims status = %d, want %d", rec.Code, http.StatusUnauthorized)
			}
			if called {
				t.Fatal("handler called for request without claims")
			}

			req := httptest.NewRequest(http.MethodGet, "/admin", nil)
			req = req.WithContext(token.ContextWithClaims(req.Context(), &token.Claims{Groups: []string{siteAdminGroup}}))
			rec = httptest.NewRecorder()
			originalMux.ServeHTTP(rec, req)
			if !called || rec.Code != http.StatusOK {
				t.Fatalf("site admin request: called = %v, status = %d, want handler called with %d", called, rec.Code, http.StatusOK)
			}
		})
	}
}

// writeTempCerts generates a self-signed CA and a client cert signed by it,
// writes all PEM files to dir, and returns their paths.
func writeTempCerts(t *testing.T, dir string) (certFile, keyFile, caFile string) {
	t.Helper()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	caTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "test-ca"},
		IsCA:         true,
		KeyUsage:     x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}

	clientKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate client key: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}
	clientTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "test-client"},
	}
	clientDER, err := x509.CreateCertificate(rand.Reader, clientTemplate, caCert, &clientKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create client cert: %v", err)
	}

	clientKeyDER, err := x509.MarshalECPrivateKey(clientKey)
	if err != nil {
		t.Fatalf("marshal client key: %v", err)
	}

	certFile = filepath.Join(dir, "client.crt")
	keyFile = filepath.Join(dir, "client.key")
	caFile = filepath.Join(dir, "ca.crt")

	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: clientDER}), 0o600); err != nil {
		t.Fatalf("write cert file: %v", err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: clientKeyDER}), 0o600); err != nil {
		t.Fatalf("write key file: %v", err)
	}
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600); err != nil {
		t.Fatalf("write CA file: %v", err)
	}

	return certFile, keyFile, caFile
}

func TestBuildTemporalConnectionOptions(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile, caFile := writeTempCerts(t, dir)

	tests := []struct {
		name            string
		cfg             config.Config
		wantCredentials bool
		wantTLS         bool
		wantErrContains string
	}{
		{
			name:    "no TLS no API key returns nil credentials and nil TLS",
			cfg:     config.Config{},
			wantTLS: false,
		},
		{
			name:            "API key sets credentials and TLS",
			cfg:             config.Config{TemporalAPIKey: "test-key"},
			wantCredentials: true,
			wantTLS:         true,
		},
		{
			name: "mTLS enabled sets TLS and no credentials",
			cfg: config.Config{
				TemporalTLSEnabled:  true,
				TemporalTLSCertFile: certFile,
				TemporalTLSKeyFile:  keyFile,
				TemporalTLSCAFile:   caFile,
			},
			wantCredentials: false,
			wantTLS:         true,
		},
		{
			name: "mTLS enabled without cert file returns error",
			cfg: config.Config{
				TemporalTLSEnabled: true,
				TemporalTLSKeyFile: keyFile,
			},
			wantErrContains: "MAESTRO_TEMPORAL_TLS_CERT_FILE and MAESTRO_TEMPORAL_TLS_KEY_FILE are required",
		},
		{
			name: "mTLS enabled without key file returns error",
			cfg: config.Config{
				TemporalTLSEnabled:  true,
				TemporalTLSCertFile: certFile,
			},
			wantErrContains: "MAESTRO_TEMPORAL_TLS_CERT_FILE and MAESTRO_TEMPORAL_TLS_KEY_FILE are required",
		},
		{
			name: "mTLS takes precedence over API key",
			cfg: config.Config{
				TemporalTLSEnabled:  true,
				TemporalTLSCertFile: certFile,
				TemporalTLSKeyFile:  keyFile,
				TemporalAPIKey:      "should-be-ignored",
			},
			wantCredentials: false,
			wantTLS:         true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			creds, tlsCfg, err := buildTemporalConnectionOptions(&tt.cfg)
			if tt.wantErrContains != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErrContains) {
					t.Fatalf("got err %v, want containing %q", err, tt.wantErrContains)
				}
				return
			}
			if err != nil {
				t.Fatalf("buildTemporalConnectionOptions() unexpected error: %v", err)
			}
			if (creds != nil) != tt.wantCredentials {
				t.Errorf("credentials set = %v, want %v", creds != nil, tt.wantCredentials)
			}
			if (tlsCfg != nil) != tt.wantTLS {
				t.Errorf("tlsConfig set = %v, want %v", tlsCfg != nil, tt.wantTLS)
			}
		})
	}
}

func TestTemporalMTLSConfig(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile, caFile := writeTempCerts(t, dir)

	tests := []struct {
		name                     string
		certFile                 string
		keyFile                  string
		caFile                   string
		serverName               string
		wantBuildErrContains     string
		wantHandshakeErrContains string
		wantServerName           string
		wantRootCAs              bool
	}{
		{
			name:           "valid cert key and ca",
			certFile:       certFile,
			keyFile:        keyFile,
			caFile:         caFile,
			serverName:     "temporal.example.com",
			wantServerName: "temporal.example.com",
			wantRootCAs:    true,
		},
		{
			name:           "valid cert key without ca uses system pool",
			certFile:       certFile,
			keyFile:        keyFile,
			serverName:     "temporal.example.com",
			wantServerName: "temporal.example.com",
			wantRootCAs:    false,
		},
		{
			// Cert loading is deferred to handshake time via GetClientCertificate,
			// so construction succeeds but the callback returns the error.
			name:                     "missing cert file surfaces at handshake",
			certFile:                 filepath.Join(dir, "missing.crt"),
			keyFile:                  keyFile,
			wantHandshakeErrContains: "load temporal client cert/key",
		},
		{
			name:                     "missing key file surfaces at handshake",
			certFile:                 certFile,
			keyFile:                  filepath.Join(dir, "missing.key"),
			wantHandshakeErrContains: "load temporal client cert/key",
		},
		{
			name:                 "invalid ca file",
			certFile:             certFile,
			keyFile:              keyFile,
			caFile:               filepath.Join(dir, "missing.crt"),
			wantBuildErrContains: "read temporal CA file",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := temporalMTLSConfig(tt.certFile, tt.keyFile, tt.caFile, tt.serverName)
			if tt.wantBuildErrContains != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantBuildErrContains) {
					t.Fatalf("got err %v, want containing %q", err, tt.wantBuildErrContains)
				}
				return
			}
			if err != nil {
				t.Fatalf("temporalMTLSConfig() unexpected error: %v", err)
			}
			if cfg.GetClientCertificate == nil {
				t.Fatal("GetClientCertificate is nil, want a reload function")
			}
			_, handshakeErr := cfg.GetClientCertificate(nil)
			if tt.wantHandshakeErrContains != "" {
				if handshakeErr == nil || !strings.Contains(handshakeErr.Error(), tt.wantHandshakeErrContains) {
					t.Fatalf("GetClientCertificate() err = %v, want containing %q", handshakeErr, tt.wantHandshakeErrContains)
				}
				return
			}
			if handshakeErr != nil {
				t.Errorf("GetClientCertificate() unexpected error: %v", handshakeErr)
			}
			if cfg.ServerName != tt.wantServerName {
				t.Errorf("ServerName = %q, want %q", cfg.ServerName, tt.wantServerName)
			}
			if (cfg.RootCAs != nil) != tt.wantRootCAs {
				t.Errorf("RootCAs set = %v, want %v", cfg.RootCAs != nil, tt.wantRootCAs)
			}
		})
	}
}

func TestSetGoMemoryLimit(t *testing.T) {
	t.Setenv("GOMEMLIMIT", "1TiB")

	tests := []struct {
		name              string
		ratio             float64
		refreshInterval   time.Duration
		wantErrorContains string
	}{
		{
			name:            "valid",
			ratio:           0.8,
			refreshInterval: time.Minute,
		},
		{
			name:  "zero refresh interval",
			ratio: 0.8,
		},
		{
			name:              "negative ratio",
			ratio:             -0.1,
			refreshInterval:   time.Minute,
			wantErrorContains: "go memory limit ratio must be in the range [0, 1]",
		},
		{
			name:              "ratio above one",
			ratio:             1.1,
			refreshInterval:   time.Minute,
			wantErrorContains: "go memory limit ratio must be in the range [0, 1]",
		},
		{
			name:              "NaN ratio",
			ratio:             math.NaN(),
			refreshInterval:   time.Minute,
			wantErrorContains: "go memory limit ratio must be in the range [0, 1]",
		},
		{
			name:              "negative refresh interval",
			ratio:             0.8,
			refreshInterval:   -time.Second,
			wantErrorContains: "go memory limit refresh interval must not be negative",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := setGoMemoryLimit(slogt.New(t), &config.Config{
				GoMemoryLimitRatio:           tt.ratio,
				GoMemoryLimitRefreshInterval: tt.refreshInterval,
			})
			if tt.wantErrorContains == "" {
				if err != nil {
					t.Fatalf("setGoMemoryLimit() error = %v, want nil", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErrorContains) {
				t.Fatalf("setGoMemoryLimit() error = %v, want containing %q", err, tt.wantErrorContains)
			}
		})
	}
}

func TestSetGoMemoryLimitDisabled(t *testing.T) {
	const testLimit = int64(1 << 40)
	previousLimit := debug.SetMemoryLimit(testLimit)
	t.Cleanup(func() {
		debug.SetMemoryLimit(previousLimit)
	})

	err := setGoMemoryLimit(slogt.New(t), &config.Config{
		GoMemoryLimitRefreshInterval: time.Minute,
	})
	if err != nil {
		t.Fatalf("setGoMemoryLimit() error = %v, want nil", err)
	}
	if got := debug.SetMemoryLimit(-1); got != testLimit {
		t.Fatalf("Go memory limit = %d, want %d", got, testLimit)
	}
}

func TestSetGoMemoryLimitPreservesExplicitLimit(t *testing.T) {
	t.Setenv("GOMEMLIMIT", "1TiB")
	const testLimit = int64(1 << 40)
	previousLimit := debug.SetMemoryLimit(testLimit)
	t.Cleanup(func() {
		debug.SetMemoryLimit(previousLimit)
	})

	err := setGoMemoryLimit(slogt.New(t), &config.Config{
		GoMemoryLimitRatio:           0.8,
		GoMemoryLimitRefreshInterval: time.Minute,
	})
	if err != nil {
		t.Fatalf("setGoMemoryLimit() error = %v, want nil", err)
	}
	if got := debug.SetMemoryLimit(-1); got != testLimit {
		t.Fatalf("Go memory limit = %d, want %d", got, testLimit)
	}
}

func TestBundleRuntimeBuilderReturnsStaticRuntimeForDefaultTenant(t *testing.T) {
	staticRuntime := scriptrt.NewRuntime(slogt.New(t))
	builder := newBundleRuntimeBuilder(slogt.New(t), staticRuntime, "")

	runtime, err := builder(t.Context(), tenant.DefaultTenantUUID, "")
	if err != nil {
		t.Fatalf("bundle runtime builder returned error: %v", err)
	}
	if runtime != staticRuntime {
		t.Fatal("bundle runtime builder did not return the static runtime")
	}
}

func TestBundleRuntimeBuilderRejectsChangedDefaultTenantConfig(t *testing.T) {
	builder := newBundleRuntimeBuilder(
		slogt.New(t),
		scriptrt.NewRuntime(slogt.New(t)),
		"datacenter = \"original\"\n",
	)

	_, err := builder(t.Context(), tenant.DefaultTenantUUID, "datacenter = \"updated\"\n")
	if err == nil || !strings.Contains(err.Error(), "changed since startup") {
		t.Fatalf("bundle runtime builder error = %v, want changed configuration error", err)
	}
}

func TestBundleRuntimeBuilderDoesNotMaterializeNonDefaultTenantSecrets(t *testing.T) {
	tempDir := t.TempDir()
	t.Setenv("TMPDIR", tempDir)
	configTOML := `[modules.llm]
base_url = "https://api.example.com/v1/"
api_key = "{jsonfile_as_file:` + filepath.Join(tempDir, "missing.json") + `:api_key}"
default_model = "test-model"
`

	staticRuntime := scriptrt.NewRuntime(slogt.New(t))
	builder := newBundleRuntimeBuilder(slogt.New(t), staticRuntime, "")
	runtime, err := builder(t.Context(), uuid.New(), configTOML)
	if err != nil {
		t.Fatalf("bundle runtime builder returned error: %v", err)
	}
	if !runtime.ModuleLoaded("llm") {
		t.Fatal("bundle runtime builder did not load configured module")
	}
	if runtime == staticRuntime {
		t.Fatal("bundle runtime builder returned the static runtime for a non-default tenant")
	}
	_, err = os.Stat(filepath.Join(tempDir, "maestro-config-secrets"))
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("materialized secret directory stat error = %v, want not found", err)
	}
}

// TestTenantRuntimeCacheSharedAcrossPaths walks the calls the process makes
// for one tenant: two script workflow runs whose activity resolved the active
// config, a script load outside a workflow, a newly activated config and a run
// pinned to a draft config.
func TestTenantRuntimeCacheSharedAcrossPaths(t *testing.T) {
	active := tenant.ConfigSnapshot{ConfigRef: tenant.ConfigRef{ConfigID: 1, ConfigSHA: "sha-1"}, ConfigTOML: "active config"}
	draft := tenant.ConfigSnapshot{ConfigRef: tenant.ConfigRef{ConfigID: 2, ConfigSHA: "sha-2"}, ConfigTOML: "draft config"}
	var constructed []string
	runtimes := newTenantRuntimes(
		func(_ context.Context, tenantID string, ref tenant.ConfigRef) (tenant.ConfigSnapshot, error) {
			if tenantID != "tenant-a" {
				return tenant.ConfigSnapshot{}, errors.New("unexpected tenant")
			}
			if ref == draft.ConfigRef {
				return draft, nil
			}
			if !ref.IsZero() {
				return tenant.ConfigSnapshot{}, errors.New("unexpected config ref")
			}
			return active, nil
		},
		func(configTOML string) (*scriptrt.Runtime, error) {
			constructed = append(constructed, configTOML)
			return scriptrt.NewRuntime(slogt.New(t)), nil
		},
	)

	firstRun, err := runtimes.build("tenant-a", active.ConfigRef, active.ConfigTOML)
	if err != nil {
		t.Fatal(err)
	}
	secondRun, err := runtimes.build("tenant-a", active.ConfigRef, active.ConfigTOML)
	if err != nil {
		t.Fatal(err)
	}
	outsideWorkflow, err := runtimes.forConfig(t.Context(), "tenant-a", tenant.ConfigRef{})
	if err != nil {
		t.Fatal(err)
	}
	if secondRun != firstRun || outsideWorkflow != firstRun {
		t.Error("runs and a script load for one tenant and active config got different runtimes")
	}

	active = tenant.ConfigSnapshot{ConfigRef: tenant.ConfigRef{ConfigID: 3, ConfigSHA: "sha-3"}, ConfigTOML: "new active config"}
	activated, err := runtimes.forConfig(t.Context(), "tenant-a", tenant.ConfigRef{})
	if err != nil {
		t.Fatal(err)
	}
	if activated == firstRun {
		t.Error("a newly activated config got the old config's runtime")
	}

	pinned, err := runtimes.forConfig(t.Context(), "tenant-a", draft.ConfigRef)
	if err != nil {
		t.Fatal(err)
	}
	if pinned == activated {
		t.Error("a pinned run got the active config's runtime")
	}
	if want := []string{"active config", "new active config", "draft config"}; !slices.Equal(constructed, want) {
		t.Errorf("constructed = %q, want %q", constructed, want)
	}
}

// TestTenantRuntimeReplayDoesNotEvict replays a run that resolved an older
// config ref while the tenant's active runtime is cached.
func TestTenantRuntimeReplayDoesNotEvict(t *testing.T) {
	active := tenant.ConfigSnapshot{ConfigRef: tenant.ConfigRef{ConfigID: 2, ConfigSHA: "sha-2"}, ConfigTOML: "active config"}
	older := tenant.ConfigSnapshot{ConfigRef: tenant.ConfigRef{ConfigID: 1, ConfigSHA: "sha-1"}, ConfigTOML: "older config"}
	var constructed []string
	runtimes := newTenantRuntimes(
		func(context.Context, string, tenant.ConfigRef) (tenant.ConfigSnapshot, error) {
			return active, nil
		},
		func(configTOML string) (*scriptrt.Runtime, error) {
			constructed = append(constructed, configTOML)
			return scriptrt.NewRuntime(slogt.New(t)), nil
		},
	)

	run, err := runtimes.build("tenant-a", active.ConfigRef, active.ConfigTOML)
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := runtimes.replay("tenant-a", active.ConfigRef, active.ConfigTOML)
	if err != nil {
		t.Fatal(err)
	}
	if replayed != run {
		t.Error("a replay of the active config did not reuse the run's runtime")
	}
	replayedOlder, err := runtimes.replay("tenant-a", older.ConfigRef, older.ConfigTOML)
	if err != nil {
		t.Fatal(err)
	}
	if replayedOlder == run {
		t.Error("a replay of an older config got the active config's runtime")
	}
	nextRun, err := runtimes.forConfig(t.Context(), "tenant-a", tenant.ConfigRef{})
	if err != nil {
		t.Fatal(err)
	}
	if nextRun != run {
		t.Error("a replay of an older config evicted the active config's runtime")
	}
	if want := []string{"active config", "older config"}; !slices.Equal(constructed, want) {
		t.Errorf("constructed = %q, want %q", constructed, want)
	}
}

func TestMaestroCommand(t *testing.T) {
	tests := []struct {
		name              string
		args              []string
		env               map[string]string
		wantErrMatch      string
		wantErrNotMatches []string
	}{
		{
			args:         invalidStartupArgs(t),
			name:         "serve by default",
			wantErrMatch: "failed to run migrations",
		},
		{
			name:              "serve checks schema when migrations disabled",
			args:              append(invalidStartupArgs(t), "-disable-startup-schema-migrations=true"),
			wantErrMatch:      "failed to verify database schema",
			wantErrNotMatches: []string{"failed to run migrations"},
		},
		{
			name: "serve checks schema when migrations disabled by env",
			args: invalidStartupArgs(t),
			env: map[string]string{
				"MAESTRO_DISABLE_STARTUP_SCHEMA_MIGRATIONS": "true",
			},
			wantErrMatch:      "failed to verify database schema",
			wantErrNotMatches: []string{"failed to run migrations"},
		},
		{
			name: "malformed memory limit environment",
			args: invalidStartupArgs(t),
			env: map[string]string{
				"MAESTRO_GO_MEMORY_LIMIT_RATIO": "invalid",
			},
			wantErrMatch:      "parse MAESTRO_GO_MEMORY_LIMIT_RATIO",
			wantErrNotMatches: []string{"failed to run migrations", "failed to create store"},
		},
		{
			name:              "unknown command",
			args:              append(invalidStartupArgs(t), "migarte"),
			wantErrMatch:      "unknown maestro command",
			wantErrNotMatches: []string{"failed to run migrations", "failed to create store"},
		},
		{
			name:              "too many commands",
			args:              append(invalidStartupArgs(t), "migrate", "extra"),
			wantErrMatch:      "unknown maestro command",
			wantErrNotMatches: []string{"failed to run migrations", "failed to create store"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for key, value := range tt.env {
				t.Setenv(key, value)
			}
			err := runMaestroCommandForTest(t, tt.args...)
			if err == nil || !strings.Contains(err.Error(), tt.wantErrMatch) {
				t.Fatalf("got err %v, want containing %q", err, tt.wantErrMatch)
			}
			for _, wantErrNotMatch := range tt.wantErrNotMatches {
				if strings.Contains(err.Error(), wantErrNotMatch) {
					t.Fatalf("got err %v, want not containing %q", err, wantErrNotMatch)
				}
			}
		})
	}
}

// Startup with these arguments fails at migrations, long before the authorizer is built, so the
// typed error can only come from configuration validation.
func TestMaestroCommandRejectsUnknownAuthorizationProvider(t *testing.T) {
	tests := []struct {
		name     string
		args     []string
		env      string
		rejected string
	}{
		{name: "miscased environment", env: "RBAC", rejected: "RBAC"},
		{name: "unknown flag", args: []string{"-authorization-provider=opa"}, rejected: "opa"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.env != "" {
				t.Setenv("MAESTRO_AUTHORIZATION_PROVIDER", tt.env)
			}
			err := runMaestroCommandForTest(t, append(invalidStartupArgs(t), tt.args...)...)
			optionErr, ok := errors.AsType[*config.InvalidOptionError](err)
			if !ok {
				t.Fatalf("got err %v, want *config.InvalidOptionError", err)
			}
			if optionErr.Flag != "authorization-provider" || optionErr.Value != tt.rejected {
				t.Fatalf("rejected -%s %q, want -authorization-provider %q", optionErr.Flag, optionErr.Value, tt.rejected)
			}
		})
	}
}

func TestMaestroCommandStartupRejectsPendingMigrations(t *testing.T) {
	pool := dbtest.NewMaestroTestDBNoMigrate(t)
	if _, err := pool.Exec(t.Context(), "CREATE TABLE db_version (version integer); INSERT INTO db_version VALUES (0)"); err != nil {
		t.Fatal(err)
	}

	err := runMaestroCommandForTest(t,
		"-config="+filepath.Join(t.TempDir(), "missing.toml"),
		"-db-connection-string="+pool.Config().ConnString(),
		"-disable-startup-schema-migrations=true",
	)
	if err == nil || !strings.Contains(err.Error(), "database schema version 0 is behind required version") {
		t.Fatalf("got err %v, want startup to reject pending migrations", err)
	}
	var version int32
	if err := pool.QueryRow(t.Context(), "SELECT version FROM db_version").Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != 0 {
		t.Fatalf("startup applied migrations: version = %d, want 0", version)
	}
}

func TestMaestroCommandMigrateIgnoresStartupMigrationSkip(t *testing.T) {
	err := runMaestroCommandForTest(t, append(invalidStartupArgs(t), "-disable-startup-schema-migrations=true", "migrate")...)
	if err == nil || !strings.Contains(err.Error(), "failed to run migrations") {
		t.Fatalf("got err %v, want containing failed to run migrations", err)
	}
	if strings.Contains(err.Error(), "failed to create store") {
		t.Fatalf("got err %v, want migrate command path instead of serving startup", err)
	}
}

func TestMaestroCommandMigrateAppliesMigrations(t *testing.T) {
	pool := dbtest.NewMaestroTestDBNoMigrate(t)

	err := runMaestroCommandForTest(
		t,
		"-config="+filepath.Join(t.TempDir(), "missing.toml"),
		"-db-connection-string="+pool.Config().ConnString(),
		"-disable-startup-schema-migrations=true",
		"migrate",
	)
	if err != nil {
		t.Fatalf("maestro migrate failed: %v", err)
	}

	dbtest.AssertDBVersionMatchesFullyMigrated(t, pool)
}

func TestMaestroCommandMigrateUsesStrictMigrations(t *testing.T) {
	connString := dbtest.NewMaestroTestDBWithBadMigrationVersion(t, 1, 9999).Config().ConnString()

	err := runMaestroCommandForTest(
		t,
		"-config="+filepath.Join(t.TempDir(), "missing.toml"),
		"-db-connection-string="+connString,
		"-disable-startup-schema-migrations=true",
		"migrate",
	)
	var badVersionErr migrate.BadVersionError
	if !errors.As(err, &badVersionErr) {
		t.Fatalf("got err %v, want wrapping migrate.BadVersionError", err)
	}
	if !strings.Contains(err.Error(), "failed to run migrations") {
		t.Fatalf("got err %v, want containing failed to run migrations", err)
	}
	if strings.Contains(err.Error(), "failed to create store") {
		t.Fatalf("got err %v, want migrate command path instead of serving startup", err)
	}
}

func TestMaestroCommandMigrateUsesDBConnectionStringFromEnv(t *testing.T) {
	connString := dbtest.NewMaestroTestDBWithBadMigrationVersion(t, 1, 9999).Config().ConnString()
	t.Setenv("MAESTRO_DB_CONNECTION_STRING", connString)

	err := runMaestroCommandForTest(
		t,
		"-config="+filepath.Join(t.TempDir(), "missing.toml"),
		"-disable-startup-schema-migrations=true",
		"migrate",
	)
	var badVersionErr migrate.BadVersionError
	if !errors.As(err, &badVersionErr) {
		t.Fatalf("got err %v, want wrapping migrate.BadVersionError", err)
	}
	if !strings.Contains(err.Error(), "failed to run migrations") {
		t.Fatalf("got err %v, want containing failed to run migrations", err)
	}
	if strings.Contains(err.Error(), "failed to create store") {
		t.Fatalf("got err %v, want migrate command path instead of serving startup", err)
	}
}

func runMaestroCommandForTest(t *testing.T, args ...string) error {
	t.Helper()
	t.Setenv("GOMEMLIMIT", "1TiB")
	rootFlags := flag.NewFlagSet(t.Name(), flag.ContinueOnError)
	rootFlags.SetOutput(io.Discard)
	maestroConfig := config.NewConfigFromFlagSet(rootFlags)
	return runMaestroCommand(t.Context(), args, rootFlags, maestroConfig)
}

func invalidStartupArgs(t *testing.T) []string {
	t.Helper()
	return []string{
		"-config=" + filepath.Join(t.TempDir(), "missing.toml"),
		"-db-connection-string=://invalid",
	}
}

func TestNewAuthorizerUsesSiteRoleMapping(t *testing.T) {
	cfg := &config.Config{
		AuthorizationProvider: "rbac",
		SiteRoleMapping:       rbac.NewRoleMapping().Add("ops", rbac.RoleOperator),
	}
	az, err := newAuthorizer(cfg, slogt.New(t))
	if err != nil {
		t.Fatalf("newAuthorizer() error = %v", err)
	}
	tenantUUID := uuid.New()
	ctx := tenant.NewContext(t.Context(), &tenant.TenantContext{
		SelectedTenants: []uuid.UUID{tenantUUID},
		TenantInfos:     map[uuid.UUID]*tenant.TenantInfo{tenantUUID: {}},
	})
	ctx = token.ContextWithClaims(ctx, &token.Claims{Groups: []string{"ops"}})
	if err := az.Authorize(ctx, rbac.ScopeWorkflowOperate); err != nil {
		t.Fatalf("site operator denied: %v", err)
	}
}

func TestMaestroCommandRejectsInvalidSiteConfigBeforeMigrations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "site.toml")
	if err := os.WriteFile(path, []byte("invalid TOML ["), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, command := range []string{"", "migrate"} {
		t.Run("command="+command, func(t *testing.T) {
			args := append(invalidStartupArgs(t), "-authorization-provider=rbac", "-site-config="+path)
			if command != "" {
				args = append(args, command)
			}
			err := runMaestroCommandForTest(t, args...)
			if err == nil || !strings.Contains(err.Error(), "configure site RBAC: read site config") {
				t.Fatalf("got error %v, want site config error before database access", err)
			}
		})
	}
}

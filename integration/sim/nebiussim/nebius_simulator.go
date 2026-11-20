// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nebiussim

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"embed"
	"encoding/pem"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"testing"
	"time"

	compute "github.com/nebius/gosdk/proto/nebius/compute/v1"
	iam "github.com/nebius/gosdk/proto/nebius/iam/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

//go:embed static/*
var staticFS embed.FS

// NebiusSimulator implements the ManagedSimulator interface for testing Nebius modules
type NebiusSimulator struct {
	log             *slog.Logger
	state           *computeState
	instanceService *InstanceServiceServer
	iamService      *IamServiceServer
	nodeService     *NodeServiceServer
	server          *grpc.Server
	listener        net.Listener
	clientTLS       *tls.Config
}

func NewNebiusSimulator(l *slog.Logger) *NebiusSimulator {
	state := NewComputeState()

	return &NebiusSimulator{
		log:             l,
		state:           state,
		instanceService: NewInstanceServiceServer(state),
		iamService:      NewIamServiceServer(),
		nodeService:     NewNodeServiceServer(state),
	}
}

// SetClusterLabel updates the generic fixture cluster label for tests that run
// an unchanged deployment-specific workflow.
func (s *NebiusSimulator) SetClusterLabel(clusterLabel string) {
	for _, instance := range s.state.Instances {
		labels := instance.GetMetadata().GetLabels()
		if labels["bcm_cluster"] == "example-cluster" {
			labels["bcm_cluster"] = clusterLabel
		}
	}
}

// Start launches the simulator and returns the address for connections
func (s *NebiusSimulator) Start(t *testing.T) (string, error) {
	if s.server != nil {
		return s.listener.Addr().String(), nil // Already started
	}

	serverTLS, clientTLS, err := loopbackTLS()
	if err != nil {
		return "", fmt.Errorf("failed to create TLS certificate: %w", err)
	}
	s.clientTLS = clientTLS
	s.server = grpc.NewServer(grpc.Creds(credentials.NewTLS(serverTLS)))
	compute.RegisterInstanceServiceServer(s.server, s.instanceService)
	iam.RegisterTokenExchangeServiceServer(s.server, s.iamService)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", fmt.Errorf("failed to listen: %w", err)
	}
	s.listener = listener

	go func() {
		if err := s.server.Serve(listener); err != nil && err != grpc.ErrServerStopped {
			t.Logf("gRPC server error: %v", err)
		}
	}()

	t.Cleanup(func() {
		if s.server != nil {
			s.server.Stop()
		}
		if s.listener != nil {
			s.listener.Close()
		}
	})

	return listener.Addr().String(), nil
}

// ClientTLS returns the TLS settings that reach the simulator Start launched.
func (s *NebiusSimulator) ClientTLS() *tls.Config {
	return s.clientTLS
}

// loopbackTLS makes a self-signed certificate for 127.0.0.1 and returns the
// server settings that present it and the client settings that trust it. The
// SDK dials service hostnames under the configured domain, so the client names
// the server it verifies.
func loopbackTLS() (*tls.Config, *tls.Config, error) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, nil, err
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return nil, nil, err
	}
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, nil, err
	}
	roots := x509.NewCertPool()
	roots.AddCert(certificate)
	server := &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}
	client := &tls.Config{RootCAs: roots, ServerName: "127.0.0.1"}
	return server, client, nil
}

// GetModuleConfigSnippet provides production-safe TOML values. Simulator
// transport is supplied separately through WithSimulatorTransportForTest.
func (s *NebiusSimulator) GetModuleConfigSnippet(_ string) (string, string, error) {
	privateKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return "", "", fmt.Errorf("failed to generate simulator private key: %w", err)
	}
	privateKeyPEM := pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(privateKey),
	})

	config := fmt.Sprintf(`
PrivateKey = %q
PublicKeyId = "publickey-test"
ServiceAccountId = "serviceaccount-test"
Domain = "api.example.test:443"
TenantID = "project-test"
`, privateKeyPEM)
	return "nebius", config, nil
}

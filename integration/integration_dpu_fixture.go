// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	_ "embed"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	nicopb "github.com/NVIDIA/infra-controller/rest-api/proto/core/gen/v1"
	"github.com/jackc/pgx/v5"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/mqttsim"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico"
)

//go:embed test_data/integration_dpu.star
var dpuContractScript string

const (
	dpuTestSite  = "11111111-1111-4111-8111-111111111111"
	dpuTestTopic = "NICO/v1/machine/host-1/state"
)

// dpuContractNICo exposes actual HTTP and mutually authenticated gRPC transports.
// Only the existing NICo action RPC and REST reprovision Set are implemented;
// unsupported actions fail rather than silently succeeding in the fixture.
type dpuContractNICo struct {
	nicopb.UnimplementedForgeServer
	t                   *testing.T
	mu                  sync.Mutex
	fault               string
	powers, sets, reads int
	requestedAt         time.Time
}

func (s *dpuContractNICo) FindMachinesByIds(_ context.Context, req *nicopb.MachinesByIdsRequest) (*nicopb.MachineList, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := req.GetMachineIds()
	if len(ids) != 2 || ids[0].GetId() != "host-1" || ids[1].GetId() != "dpu-1" {
		s.t.Errorf("unexpected authoritative identity query: %v", req)
		return nil, status.Error(codes.InvalidArgument, "unexpected machine scope")
	}
	state := "Failed"
	if s.powers+s.sets > 0 {
		s.reads++
		if s.fault == "outage" {
			return nil, status.Error(codes.Unavailable, "injected read outage")
		}
		state = "Ready"
		if s.powers > 0 && s.reads == 1 && s.fault != "never_down" {
			state = "Down"
		}
	}
	return &nicopb.MachineList{Machines: []*nicopb.Machine{
		{Id: &nicopb.MachineId{Id: "host-1"}, MachineType: nicopb.MachineType_HOST, State: "Ready", Status: &nicopb.MachineStatus{AssociatedDpuMachineIds: []*nicopb.MachineId{{Id: "dpu-1"}}}},
		{Id: &nicopb.MachineId{Id: "dpu-1"}, MachineType: nicopb.MachineType_DPU, State: state, AssociatedHostMachineId: &nicopb.MachineId{Id: "host-1"}, Status: &nicopb.MachineStatus{LastObservationTime: timestamppb.Now()}},
	}}, nil
}

func (s *dpuContractNICo) FindInstanceByMachineID(_ context.Context, req *nicopb.MachineId) (*nicopb.InstanceList, error) {
	if req.GetId() != "host-1" {
		s.t.Errorf("instance query used DPU instead of host: %v", req)
		return nil, status.Error(codes.InvalidArgument, "unexpected host")
	}
	return &nicopb.InstanceList{}, nil
}

func (s *dpuContractNICo) ListDpuWaitingForReprovisioning(_ context.Context, _ *nicopb.DpuReprovisioningListRequest) (*nicopb.DpuReprovisioningListResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := &nicopb.DpuReprovisioningListResponse{}
	if s.sets > 0 && (s.reads == 1 || s.fault == "stuck_pending") {
		requestedAt := s.requestedAt
		if s.fault == "old_request" {
			requestedAt = requestedAt.Add(-time.Hour)
		}
		result.Dpus = []*nicopb.DpuReprovisioningListResponse_DpuReprovisioningListItem{{Id: &nicopb.MachineId{Id: "dpu-1"}, RequestedAt: timestamppb.New(requestedAt), UpdateFirmware: true}}
	}
	return result, nil
}

func (s *dpuContractNICo) AdminPowerControl(_ context.Context, req *nicopb.AdminPowerControlRequest) (*nicopb.AdminPowerControlResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if req.GetMachineId() != "dpu-1" || req.GetAction() != nicopb.AdminPowerControlRequest_GracefulRestart {
		s.t.Errorf("unexpected power payload: %v", req)
		return nil, status.Error(codes.InvalidArgument, "unexpected target or action")
	}
	s.powers++
	if s.fault == "ambiguous" {
		return nil, status.Error(codes.Unavailable, "response lost after acceptance")
	}
	return &nicopb.AdminPowerControlResponse{}, nil
}

func (s *dpuContractNICo) serveHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	var result any
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/token":
		result = map[string]any{"access_token": "fixture-only", "token_type": "Bearer", "expires_in": 3600}
	case r.Method == http.MethodGet && r.URL.Path == "/v2/org/test/nico/machine/host-1":
		host := &nico.Machine{ID: "host-1", SiteID: dpuTestSite, Status: "Ready", Health: &nico.Health{Alerts: []*nico.Alert{{ID: "HostUpdateInProgress", Classifications: []string{"PreventAllocations"}}}}}
		if s.fault == "assigned" {
			host.InstanceID = "test-instance"
			host.TenantID = "test-tenant"
		}
		if s.fault == "lost_protection" && s.powers+s.sets > 0 {
			host.Health = nil
		}
		result = host
	case r.Method == http.MethodGet && r.URL.Path == "/v2/org/test/nico/dpu/dpu-1":
		if r.URL.Query().Get("siteId") != dpuTestSite {
			s.t.Errorf("inventory query has wrong site: %s", r.URL)
		}
		dpu := &nico.DpuMachine{ID: "dpu-1", SiteID: dpuTestSite, HostMachineID: "host-1", State: "Failed", SoftwareComponents: []nico.DpuMachineSoftwareComponent{{Name: "nic", Version: "test-version"}}}
		if s.fault == "stale" {
			dpu.State = "Ready"
		}
		if s.fault == "wrong_version" {
			dpu.SoftwareComponents[0].Version = "unexpected-version"
		}
		if s.fault == "missing_inventory" {
			dpu.SoftwareComponents = nil
		}
		result = dpu
	case r.Method == http.MethodGet && r.URL.Path == "/v2/org/test/nico/machine/dpu-1/health-report":
		result = []*nico.MachineHealthReport{{Source: "test-health", ObservedAt: time.Now().UTC().Format(time.RFC3339Nano), Successes: []*nico.HealthProbe{{ID: "network-ready"}}}}
	case r.Method == http.MethodPatch && r.URL.Path == "/v2/org/test/nico/machine/host-1/dpu/reprovision":
		var request nico.DpuReprovisionRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			s.t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if request.Mode != "Set" || request.AcknowledgeAttachedInstance {
			s.t.Errorf("unexpected reprovision payload: %+v", request)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		s.sets++
		s.requestedAt = time.Now().UTC()
		if s.fault == "ambiguous" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		return
	default:
		s.t.Errorf("unexpected HTTP operation: %s %s", r.Method, r.URL)
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if err := json.NewEncoder(w).Encode(result); err != nil {
		s.t.Error(err)
	}
}

func (s *dpuContractNICo) counts() (int, int, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.powers, s.sets, s.reads
}

func newDpuContractEnvironment(t *testing.T, action, fault string, options ...TestOption) (*TestEnvironment, *mqttsim.MQTTSimulator, *dpuContractNICo) {
	t.Helper()
	sim := &dpuContractNICo{t: t, fault: fault}
	rest := httptest.NewServer(http.HandlerFunc(sim.serveHTTP))
	t.Cleanup(rest.Close)
	serverTLS, certPath, keyPath := dpuContractTLS(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(serverTLS)))
	nicopb.RegisterForgeServer(server, sim)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	config := fmt.Sprintf(`enable_dpu_remediation = %t
org = "test"
ssa_token_url = %q
client_id = "fixture-client"
client_secret = "fixture-only"
admin_grpc_authority = "localhost"
admin_client_cert_path = %q
admin_client_key_path = %q
admin_root_ca_path = %q
[[data_halls]]
cluster = "test-hall"
site_id = %q
rest_base_url = %q
admin_grpc_addr = %q
`, fault != "disabled", rest.URL+"/token", certPath, keyPath, certPath, dpuTestSite, rest.URL, listener.Addr().String())
	broker := mqttsim.NewMQTTSimulator()
	brokerOption := WithSimulator("mqttsim", broker)
	if fault == "retained" {
		brokerOption = WithSimulator("mqttsim", &dpuRetainedBroker{MQTTSimulator: broker, payload: dpuFailurePayload(t, time.Now().UTC(), time.Now().UTC())})
	}
	testOptions := []TestOption{
		WithModuleConfig("nico", config),
		WithModuleConfig("claim", "enable_durable_claims = true"),
		WithModuleConfig("signalstore", ""),
		brokerOption,
		WithScript("integration_dpu.star", strings.ReplaceAll(dpuContractScript, "__ACTION__", action)),
		WithTimeout(90 * time.Second),
	}
	env := NewTestEnvironment(t, append(testOptions, options...)...)
	return env, broker, sim
}

// The generated certificate and key exist only in this test's temporary directory.
func dpuContractTLS(t *testing.T) (*tls.Config, string, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), DNSNames: []string{"localhost"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	directory := t.TempDir()
	certPath, keyPath := filepath.Join(directory, "cert.pem"), filepath.Join(directory, "key.pem")
	if writeErr := os.WriteFile(certPath, certPEM, 0o600); writeErr != nil {
		t.Fatal(writeErr)
	}
	if writeErr := os.WriteFile(keyPath, keyPEM, 0o600); writeErr != nil {
		t.Fatal(writeErr)
	}
	ca, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	return &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots}, certPath, keyPath
}

func assertDpuClaim(t *testing.T, ctx context.Context, env *TestEnvironment, workflowID string, completed, absent bool) {
	t.Helper()
	var count int
	if err := env.Pool.QueryRow(ctx, "SELECT count(*) FROM durable_claims WHERE pool_name = @pool", pgx.NamedArgs{"pool": "nico-host/host-1"}).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if absent {
		if count != 0 {
			t.Fatalf("ineligible/stale target acquired a claim: %d", count)
		}
		return
	}
	if count != 1 {
		t.Fatalf("claim rows=%d; want 1", count)
	}
	var owner, lastCompleted string
	if err := env.Pool.QueryRow(ctx, "SELECT workflow_id, last_completed_workflow_id FROM durable_claims WHERE pool_name = @pool", pgx.NamedArgs{"pool": "nico-host/host-1"}).Scan(&owner, &lastCompleted); err != nil {
		t.Fatal(err)
	}
	if completed {
		if owner != "" || lastCompleted != workflowID {
			t.Fatalf("verified claim not completed: owner=%q completed=%q", owner, lastCompleted)
		}
	} else if owner != workflowID || lastCompleted != "" {
		t.Fatalf("failed workflow released claim: owner=%q completed=%q", owner, lastCompleted)
	}
}

func waitForDpuExecutions(t *testing.T, ctx context.Context, env *TestEnvironment, minimum int) [][2]string {
	t.Helper()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		response, err := env.TemporalService.GetClient().ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{PageSize: 100})
		if err != nil {
			t.Fatal(err)
		}
		var found [][2]string
		for _, info := range response.Executions {
			if strings.HasPrefix(info.Execution.WorkflowId, "on_machine_state_integration_dpu_dpu_contract-") {
				found = append(found, [2]string{info.Execution.WorkflowId, info.Execution.RunId})
			}
		}
		if len(found) >= minimum {
			return found
		}
		select {
		case <-ctx.Done():
			t.Fatalf("MQTT workflow was not dispatched: %v", ctx.Err())
		case <-ticker.C:
		}
	}
}

func waitForDpuSubscription(t *testing.T, ctx context.Context, broker *mqttsim.MQTTSimulator) {
	t.Helper()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for !broker.HasSubscribers("NICO/v1/machine/+/state") {
		select {
		case <-ctx.Done():
			t.Fatalf("machine-state subscriber did not register: %v", ctx.Err())
		case <-ticker.C:
		}
	}
}

// Publish before Maestro starts so only retained delivery can dispatch the event.
type dpuRetainedBroker struct {
	*mqttsim.MQTTSimulator
	payload []byte
}

func (s *dpuRetainedBroker) Start(t *testing.T) (string, error) {
	address, err := s.MQTTSimulator.Start(t)
	if err != nil {
		return "", err
	}
	if err := s.PublishRetained(dpuTestTopic, s.payload); err != nil {
		return "", err
	}
	return address, nil
}

func dpuFailurePayload(t *testing.T, failedAt, timestamp time.Time) []byte {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"machine_id": "host-1", "timestamp": timestamp.Format(time.RFC3339Nano),
		"managed_host_state": map[string]any{"state": "failed", "machine_id": "dpu-1", "details": map[string]any{"cause": "test failure", "failed_at": failedAt.Format(time.RFC3339Nano)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

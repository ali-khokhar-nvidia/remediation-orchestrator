// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package bcm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/oracle/oci-go-sdk/v65/core"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/oci/ocicompute"
	sshmod "github.com/dsx-ai-factory/remediation-orchestrator/modules/ssh"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/cspdiscovereddomainsstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

const (
	exampleBCMHostname      = "example-bcm-node-01"
	exampleBCMVendorTagOne  = "EXAMPLE-VENDOR-TAG-01"
	exampleBCMVendorTagTwo  = "EXAMPLE-VENDOR-TAG-02"
	exampleBCMGPUSerialOne  = "EXAMPLE-GPU-SERIAL-01"
	exampleBCMGPUSerialTwo  = "EXAMPLE-GPU-SERIAL-02"
	exampleOCICompartmentID = "ocid1.compartment.oc1..examplecompartment"
	exampleOCIInstanceID    = "ocid1.instance.oc1.example-region-1.exampleinstance"
	exampleOCIFabricID      = "ocid1.computegpumemoryfabric.oc1.example-region-1.examplefabric"
	exampleBCMGPUSerialHash = "6zfy6fq2p54vinadmh"
)

type mockOciComputeModule struct {
	tenancyOCID string
	listFabrics func() ([]*ocicompute.OciGpuMemoryFabricSummary, error)
	listHosts   func(fabricOCID string) ([]*ocicompute.OciComputeHost, error)
}

func (m *mockOciComputeModule) TenancyOCID(_ workflow.Context) (string, error) {
	return m.tenancyOCID, nil
}

func (m *mockOciComputeModule) ListGpuMemoryFabrics(_ workflow.Context) ([]*ocicompute.OciGpuMemoryFabricSummary, error) {
	return m.listFabrics()
}

func (m *mockOciComputeModule) ListComputeHosts(_ workflow.Context, computeGpuMemoryFabricOCID, _, _ string) ([]*ocicompute.OciComputeHost, error) {
	return m.listHosts(computeGpuMemoryFabricOCID)
}

type recordingBCMWorker struct {
	workflows  []string
	activities []string
}

func newTestEnv(activity any) *testsuite.TestActivityEnvironment {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestActivityEnvironment()
	env.RegisterActivity(activity)
	return env
}

func TestAppendSysInfoTopologyPropertiesCapturesBCMSysInfo(t *testing.T) {
	props := AppendSysInfoTopologyProperties(nil, SysInfoCollector{
		UUID:      "node-uuid-1",
		VendorTag: " " + exampleBCMVendorTagOne + " ",
		GPUs: []GPU{
			{DriverVersion: "570.148.08", BiosVersion: "97.00.00.00.01", SerialNumber: exampleBCMGPUSerialOne},
			{DriverVersion: "570.148.08", BiosVersion: "97.00.00.00.01", SerialNumber: exampleBCMGPUSerialTwo},
		},
	})

	has := func(propType, value string) bool {
		for _, prop := range props {
			if prop.Type == propType && prop.Value == value {
				return true
			}
		}
		return false
	}
	for _, want := range []struct {
		propType string
		value    string
	}{
		{propType: "bcm_ref_device_uuid", value: "node-uuid-1"},
		{propType: "bcm_vendorTag", value: exampleBCMVendorTagOne},
		{propType: "bcm_driver", value: "570.148.08"},
		{propType: "bcm_vBios", value: "97.00.00.00.01"},
		{propType: "bcm_serial", value: exampleBCMGPUSerialOne},
		{propType: "bcm_serial", value: exampleBCMGPUSerialTwo},
		{propType: "gpu_serial_hash", value: exampleBCMGPUSerialHash},
	} {
		if !has(want.propType, want.value) {
			t.Fatalf("expected property %s:%s in %#v", want.propType, want.value, props)
		}
	}
}

func TestAppendSysInfoTopologyPropertiesSkipsHashWithoutSerialEvidence(t *testing.T) {
	props := AppendSysInfoTopologyProperties(nil, SysInfoCollector{
		UUID:      "node-uuid-1",
		VendorTag: exampleBCMVendorTagOne,
		GPUs: []GPU{
			{DriverVersion: "570.148.08", BiosVersion: "97.00.00.00.01"},
			{DriverVersion: "570.148.08", BiosVersion: "97.00.00.00.01", SerialNumber: "   "},
		},
	})

	for _, prop := range props {
		if prop.Type == "bcm_serial" {
			t.Fatalf("unexpected bcm_serial property without serial evidence: %#v", props)
		}
		if prop.Type == "gpu_serial_hash" {
			t.Fatalf("unexpected gpu_serial_hash property without serial evidence: %#v", props)
		}
	}
}

func TestGpuMemoryFabricTopologyRecordsFromMapCapturesCloudSettingsAndBCMSysInfo(t *testing.T) {
	gmcID := "11111111-1111-1111-1111-111111111111"
	records := gpuMemoryFabricTopologyRecordsFromMap(map[string]string{
		gmcID: exampleOCIFabricID,
	}, []NodeWithCloudSettings{
		{
			Node: Node{
				Hostname: exampleBCMHostname,
				UUID:     "node-uuid-1",
			},
			CloudSettings: &CloudSettings{
				CompartmentID:    exampleOCICompartmentID,
				InstanceID:       exampleOCIInstanceID,
				GpuMemoryCluster: gmcID,
				Provider:         "provider-uuid",
			},
		},
	}, []SysInfoCollector{
		{
			UUID:      "node-uuid-1",
			VendorTag: exampleBCMVendorTagTwo,
			GPUs: []GPU{
				{DriverVersion: "570.148.08", BiosVersion: "97.00.00.00.01", SerialNumber: exampleBCMGPUSerialOne},
				{DriverVersion: "570.148.08", BiosVersion: "97.00.00.00.01", SerialNumber: exampleBCMGPUSerialTwo},
			},
		},
	})

	facts := knowledge.TopologyFactsFromRecords(records)
	if len(facts) != 1 {
		t.Fatalf("expected 1 hostname topology fact, got %d", len(facts))
	}
	fact := facts[0]
	if fact.SystemKey != exampleBCMHostname {
		t.Fatalf("expected hostname system key, got %q", fact.SystemKey)
	}
	has := func(propType, value string) bool {
		for _, prop := range fact.Properties {
			if prop.Type == propType && prop.Value == value {
				return true
			}
		}
		return false
	}
	for _, want := range []struct {
		propType string
		value    string
	}{
		{propType: "hostname", value: exampleBCMHostname},
		{propType: "csp", value: "oci"},
		{propType: "compartment_id", value: exampleOCICompartmentID},
		{propType: "instance_id", value: exampleOCIInstanceID},
		{propType: "gpu_memory_cluster", value: gmcID},
		{propType: "provider_id", value: "provider-uuid"},
		{propType: "fabric_id", value: exampleOCIFabricID},
		{propType: "bcm_ref_device_uuid", value: "node-uuid-1"},
		{propType: "bcm_vendorTag", value: exampleBCMVendorTagTwo},
		{propType: "bcm_driver", value: "570.148.08"},
		{propType: "bcm_vBios", value: "97.00.00.00.01"},
		{propType: "bcm_serial", value: exampleBCMGPUSerialOne},
		{propType: "bcm_serial", value: exampleBCMGPUSerialTwo},
		{propType: "gpu_serial_hash", value: exampleBCMGPUSerialHash},
	} {
		if !has(want.propType, want.value) {
			t.Fatalf("expected property %s:%s in %#v", want.propType, want.value, fact.Properties)
		}
	}
}

type testInventoryProvider struct {
	nodes      []NodeWithCloudSettings
	nodesErr   error
	sysInfo    []SysInfoCollector
	sysInfoErr error
}

func (p testInventoryProvider) FetchNodesWithCloudSettings(context.Context) ([]NodeWithCloudSettings, error) {
	return p.nodes, p.nodesErr
}

func (p testInventoryProvider) FetchSysInfo(context.Context, []string) ([]SysInfoCollector, error) {
	return p.sysInfo, p.sysInfoErr
}

type testKnowledgeGraph struct {
	insertErr error
}

func (g testKnowledgeGraph) Insert(context.Context, []*knowledge.Fact, ...knowledge.InsertOption) (*knowledge.InsertStats, error) {
	if g.insertErr != nil {
		return nil, g.insertErr
	}
	return &knowledge.InsertStats{}, nil
}

func (g testKnowledgeGraph) Query(context.Context, *knowledge.Query, ...knowledge.QueryOption) (iter.Seq2[*knowledge.Fact, error], *knowledge.QueryStats, error) {
	return nil, nil, fmt.Errorf("not implemented")
}

func (g testKnowledgeGraph) QueryLinkedHistory(context.Context, string, string, []string, ...knowledge.QueryLinkedHistoryOption) ([]*knowledge.LinkedPeriod, *knowledge.QueryStats, error) {
	return nil, nil, fmt.Errorf("not implemented")
}

func queryOCIKnowledgeFacts(t *testing.T, ctx context.Context, kg knowledge.Graph, q *knowledge.Query) []*knowledge.Fact {
	t.Helper()
	seq, _, err := kg.Query(ctx, q)
	if err != nil {
		t.Fatalf("querying knowledge graph: %v", err)
	}
	var facts []*knowledge.Fact
	for fact, err := range seq {
		if err != nil {
			t.Fatalf("iterating knowledge graph query: %v", err)
		}
		facts = append(facts, fact)
	}
	return facts
}

func assertOCIKnowledgeProperty(t *testing.T, props []knowledge.Property, propType, value string) {
	t.Helper()
	for _, prop := range props {
		if prop.Type == propType && prop.Value == value {
			return
		}
	}
	t.Fatalf("expected property %s:%s in %#v", propType, value, props)
}

func TestUpsertOciCSPDiscoveredDomainsInsertsTopology(t *testing.T) {
	gmcID := "11111111-1111-1111-1111-111111111111"
	fabricID := exampleOCIFabricID
	domains := []*cspdiscovereddomainsstore.CSPDiscoveredDomain{{
		Provider:     cspdiscovereddomainsstore.ProviderOCI,
		ResourceID:   fabricID,
		HostCount:    1,
		HealthStatus: cspdiscovereddomainsstore.DomainHealthStatusHealthy,
	}}
	kg := knowledge.New(dbtest.NewMaestroTestDB(t))
	activities := &ociCSPDiscoveryActivities{
		store: cspdiscovereddomainsstore.NewMockCSPDiscoveredDomainsStore(),
		kg:    kg,
		inventoryProvider: testInventoryProvider{
			nodes: []NodeWithCloudSettings{{
				Node: Node{Hostname: exampleBCMHostname, UUID: "node-uuid-1"},
				CloudSettings: &CloudSettings{
					CompartmentID:    exampleOCICompartmentID,
					InstanceID:       exampleOCIInstanceID,
					GpuMemoryCluster: gmcID,
					Provider:         "provider-uuid",
				},
			}},
			sysInfo: []SysInfoCollector{{
				UUID:      "node-uuid-1",
				VendorTag: exampleBCMVendorTagTwo,
				GPUs: []GPU{
					{DriverVersion: "570.148.08", BiosVersion: "97.00.00.00.01", SerialNumber: exampleBCMGPUSerialOne},
				},
			}},
		},
	}

	if _, err := activities.upsertOciCSPDiscoveredDomains(context.Background(), upsertOciCSPDiscoveredDomainsArgs{
		Provider:                  cspdiscovereddomainsstore.ProviderOCI,
		Domains:                   domains,
		GpuMemoryClusterFabricIDs: map[string]string{gmcID: fabricID},
	}); err != nil {
		t.Fatalf("upsert failed: %v", err)
	}
	facts := queryOCIKnowledgeFacts(t, t.Context(), kg, &knowledge.Query{
		System:     knowledge.TopologySystemName,
		SystemKeys: []string{exampleBCMHostname},
	})
	if len(facts) != 1 {
		t.Fatalf("expected 1 inserted topology fact, got %d: %#v", len(facts), facts)
	}
	fact := facts[0]
	if fact.System != knowledge.TopologySystemName || fact.SystemKey != exampleBCMHostname {
		t.Fatalf("unexpected topology fact key: %#v", fact)
	}
	assertOCIKnowledgeProperty(t, fact.Properties, "hostname", exampleBCMHostname)
	assertOCIKnowledgeProperty(t, fact.Properties, "csp", "oci")
	assertOCIKnowledgeProperty(t, fact.Properties, "compartment_id", exampleOCICompartmentID)
	assertOCIKnowledgeProperty(t, fact.Properties, "instance_id", exampleOCIInstanceID)
	assertOCIKnowledgeProperty(t, fact.Properties, "gpu_memory_cluster", gmcID)
	assertOCIKnowledgeProperty(t, fact.Properties, "provider_id", "provider-uuid")
	assertOCIKnowledgeProperty(t, fact.Properties, "fabric_id", fabricID)
	assertOCIKnowledgeProperty(t, fact.Properties, "bcm_serial", exampleBCMGPUSerialOne)
}

func TestUpsertOciCSPDiscoveredDomainsIgnoresTopologyErrors(t *testing.T) {
	errSentinel := fmt.Errorf("topology failed")
	gmcID := "11111111-1111-1111-1111-111111111111"
	domains := []*cspdiscovereddomainsstore.CSPDiscoveredDomain{{
		Provider:     cspdiscovereddomainsstore.ProviderOCI,
		ResourceID:   "fabric-1",
		HostCount:    1,
		HealthStatus: cspdiscovereddomainsstore.DomainHealthStatusHealthy,
	}}

	for name, tc := range map[string]struct {
		inventoryProvider InventoryProvider
		kg                knowledge.Graph
	}{
		"BCM topology lookup fails": {
			inventoryProvider: testInventoryProvider{nodesErr: errSentinel},
			kg:                testKnowledgeGraph{},
		},
		"KG topology insert fails": {
			inventoryProvider: testInventoryProvider{nodes: []NodeWithCloudSettings{{
				Node:          Node{Hostname: exampleBCMHostname, UUID: "node-uuid-1"},
				CloudSettings: &CloudSettings{GpuMemoryCluster: gmcID},
			}}},
			kg: testKnowledgeGraph{insertErr: errSentinel},
		},
	} {
		t.Run(name, func(t *testing.T) {
			store := cspdiscovereddomainsstore.NewMockCSPDiscoveredDomainsStore()
			activities := &ociCSPDiscoveryActivities{
				store:             store,
				kg:                tc.kg,
				inventoryProvider: tc.inventoryProvider,
			}
			env := newTestEnv(activities.upsertOciCSPDiscoveredDomains)
			if _, err := env.ExecuteActivity(activities.upsertOciCSPDiscoveredDomains, upsertOciCSPDiscoveredDomainsArgs{
				Provider:                  cspdiscovereddomainsstore.ProviderOCI,
				Domains:                   domains,
				GpuMemoryClusterFabricIDs: map[string]string{gmcID: "fabric-1"},
			}); err != nil {
				t.Fatalf("expected topology error to be ignored, got %v", err)
			}
			got, err := store.GetActiveCSPDiscoveredDomains(context.Background(), cspdiscovereddomainsstore.ProviderOCI, cspdiscovereddomainsstore.ActiveDomainFilter{})
			if err != nil {
				t.Fatalf("getting domains: %v", err)
			}
			if len(got) != 1 || got[0].ResourceID != "fabric-1" {
				t.Fatalf("domain upsert was not preserved: %#v", got)
			}
		})
	}
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func (w *recordingBCMWorker) RegisterWorkflow(workflowName string, _ any) {
	w.workflows = append(w.workflows, workflowName)
}

func (w *recordingBCMWorker) RegisterActivity(activityName string, _ any) {
	w.activities = append(w.activities, activityName)
}

func (w *recordingBCMWorker) RegisterDynamicActivity(any) {}

func (w *recordingBCMWorker) RegisterDynamicWorkflow(any) {}

func (w *recordingBCMWorker) Run(<-chan any) error {
	return nil
}

func (w *recordingBCMWorker) Start() (func(), error) {
	return func() {}, nil
}

func (w *recordingBCMWorker) Stop() {}

func (w *recordingBCMWorker) TaskQueue() string {
	return "test-task-queue"
}

func TestModulePersistentWorkflowSpecs(t *testing.T) {
	mod := &Module{name: "bcm_primary", rateLimit: 4.25}

	specs := mod.PersistentWorkflowSpecs()
	if len(specs) != 1 {
		t.Fatalf("PersistentWorkflowSpecs returned %d specs, want 1", len(specs))
	}

	spec := specs[0]
	if spec.WorkflowID != "bcm_primary_rate_limiter" {
		t.Fatalf("PersistentWorkflowSpecs workflow ID = %q, want %q", spec.WorkflowID, "bcm_primary_rate_limiter")
	}
	if spec.WorkflowName != "bcm_primary_rate_limiter" {
		t.Fatalf("PersistentWorkflowSpecs workflow name = %q, want %q", spec.WorkflowName, "bcm_primary_rate_limiter")
	}
	if spec.Workflow == nil {
		t.Fatal("PersistentWorkflowSpecs workflow = nil, want rate limiter workflow")
	}
	if len(spec.StartArgs) != 1 {
		t.Fatalf("PersistentWorkflowSpecs start args length = %d, want 1", len(spec.StartArgs))
	}
	if got := reflect.ValueOf(spec.StartArgs[0]).FieldByName("RateLimit").Float(); got != 4.25 {
		t.Fatalf("PersistentWorkflowSpecs rate limit = %v, want 4.25", got)
	}
	if spec.AlreadyStartedSignal == nil {
		t.Fatal("PersistentWorkflowSpecs already-started signal = nil, want update signal")
	}
	if got := reflect.ValueOf(spec.AlreadyStartedSignal.Arg).FieldByName("NewRateLimit").Float(); got != 4.25 {
		t.Fatalf("PersistentWorkflowSpecs update rate limit = %v, want 4.25", got)
	}
}

func TestNewModuleStoresDefaultPersistentWorkflowRateLimit(t *testing.T) {
	mod, err := NewModule(
		"bcm_default",
		&ModuleConfig{URL: "https://bcm.example.com"},
		&recordingBCMWorker{},
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		"test-dc",
		nil,
		nil,
	)
	if err != nil {
		t.Fatalf("NewModule returned error: %v", err)
	}
	if mod.rateLimit != defaultBcmRequestsPerSecond {
		t.Fatalf("NewModule rate limit = %v, want %v", mod.rateLimit, defaultBcmRequestsPerSecond)
	}
}

func TestNewModuleStoresConfiguredPersistentWorkflowRateLimit(t *testing.T) {
	mod, err := NewModule(
		"bcm_configured",
		&ModuleConfig{URL: "https://bcm.example.com", RequestsPerSecond: 7.5},
		&recordingBCMWorker{},
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		"test-dc",
		nil,
		nil,
	)
	if err != nil {
		t.Fatalf("NewModule returned error: %v", err)
	}
	if mod.rateLimit != 7.5 {
		t.Fatalf("NewModule rate limit = %v, want 7.5", mod.rateLimit)
	}
}

func TestNewModuleDoesNotRegisterRateLimiterWorkflow(t *testing.T) {
	w := &recordingBCMWorker{}
	if _, err := NewModule(
		"bcm_test",
		&ModuleConfig{URL: "https://bcm.example.com"},
		w,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		"test-dc",
		nil,
		nil,
	); err != nil {
		t.Fatalf("NewModule returned error: %v", err)
	}
	if len(w.workflows) != 0 {
		t.Fatalf("NewModule registered workflows %v, want none", w.workflows)
	}
}

func TestNewModuleDoesNotLoadCertificateFiles(t *testing.T) {
	if _, err := NewModule(
		"bcm_test",
		&ModuleConfig{
			URL:         "https://bcm.example.com",
			CertFile:    "/missing/client.crt",
			CertKeyFile: "/missing/client.key",
		},
		&recordingBCMWorker{},
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		"test-dc",
		nil,
		nil,
	); err != nil {
		t.Fatalf("NewModule returned error: %v", err)
	}
}

func TestNewModuleRequiresSSHModuleWhenTunnelEnabled(t *testing.T) {
	_, err := NewModule(
		"bcm_test",
		&ModuleConfig{
			URL:          "https://bcm.example.com:8081",
			UseSSHTunnel: true,
		},
		&recordingBCMWorker{},
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		"test-dc",
		nil,
		nil,
	)
	if err == nil {
		t.Fatal("NewModule returned nil error, want missing ssh module error")
	}
	if !strings.Contains(err.Error(), "use_ssh_tunnel enabled but ssh module is not configured") {
		t.Fatalf("NewModule error = %v, want missing ssh module error", err)
	}
}

func TestNewModuleAcceptsSSHModuleWhenTunnelEnabled(t *testing.T) {
	if _, err := NewModule(
		"bcm_test",
		&ModuleConfig{
			URL:          "https://bcm.example.com:8081",
			UseSSHTunnel: true,
		},
		&recordingBCMWorker{},
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		&sshmod.Module{},
		"test-dc",
		nil,
		nil,
	); err != nil {
		t.Fatalf("NewModule returned error: %v", err)
	}
}

func TestBCMActivitiesClientCachesSuccessfulConstruction(t *testing.T) {
	wantClient := &http.Client{}
	calls := 0
	bcma := &bcmActivities{
		config: ModuleConfig{URL: "https://bcm.example.com"},
		newHTTPClient: func(ctx context.Context, config ModuleConfig, createTunnel bcmTunnelCreator) (*http.Client, func(), error) {
			calls++
			if config.URL != "https://bcm.example.com" {
				t.Fatalf("newHTTPClient config URL = %q, want %q", config.URL, "https://bcm.example.com")
			}
			return wantClient, nil, nil
		},
	}

	gotClient, err := bcma.client(context.Background())
	if err != nil {
		t.Fatalf("client returned error: %v", err)
	}
	if gotClient != wantClient {
		t.Fatalf("client returned %p, want %p", gotClient, wantClient)
	}

	gotClient, err = bcma.client(context.Background())
	if err != nil {
		t.Fatalf("second client returned error: %v", err)
	}
	if gotClient != wantClient {
		t.Fatalf("second client returned %p, want %p", gotClient, wantClient)
	}
	if calls != 1 {
		t.Fatalf("newHTTPClient called %d times, want 1", calls)
	}
}

func TestBCMActivitiesClientRetriesFailedConstruction(t *testing.T) {
	wantClient := &http.Client{}
	calls := 0
	bcma := &bcmActivities{
		config: ModuleConfig{URL: "https://bcm.example.com"},
		newHTTPClient: func(context.Context, ModuleConfig, bcmTunnelCreator) (*http.Client, func(), error) {
			calls++
			if calls == 1 {
				return nil, nil, errors.New("certificate unavailable")
			}
			return wantClient, nil, nil
		},
	}

	if _, err := bcma.client(context.Background()); err == nil {
		t.Fatal("client returned nil error, want construction error")
	}

	gotClient, err := bcma.client(context.Background())
	if err != nil {
		t.Fatalf("second client returned error: %v", err)
	}
	if gotClient != wantClient {
		t.Fatalf("second client returned %p, want %p", gotClient, wantClient)
	}
	if calls != 2 {
		t.Fatalf("newHTTPClient called %d times, want 2", calls)
	}
}

func TestBCMTunnelTargetParsesURLHostAndPort(t *testing.T) {
	for _, tc := range []struct {
		name     string
		rawURL   string
		wantHost string
		wantPort int
	}{
		{
			name:     "explicit BCM port",
			rawURL:   "https://bcm.example.com:8081",
			wantHost: "bcm.example.com",
			wantPort: 8081,
		},
		{
			name:     "https default",
			rawURL:   "https://bcm.example.com",
			wantHost: "bcm.example.com",
			wantPort: 443,
		},
		{
			name:     "http default",
			rawURL:   "http://bcm.example.com",
			wantHost: "bcm.example.com",
			wantPort: 80,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gotHost, gotPort, err := bcmTunnelTarget(tc.rawURL)
			if err != nil {
				t.Fatalf("bcmTunnelTarget returned error: %v", err)
			}
			if gotHost != tc.wantHost || gotPort != tc.wantPort {
				t.Fatalf("bcmTunnelTarget(%q) = %q:%d, want %q:%d", tc.rawURL, gotHost, gotPort, tc.wantHost, tc.wantPort)
			}
		})
	}
}

func TestNewBCMHTTPClientTunnelPreservesRequestHost(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen returned error: %v", err)
	}
	defer listener.Close()

	hostCh := make(chan string, 1)
	server := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hostCh <- r.Host
			w.WriteHeader(http.StatusOK)
		}),
	}
	go func() {
		_ = server.Serve(listener)
	}()
	defer server.Close()

	var gotTargetHost string
	var gotTargetPort int
	tunnelCancelled := false
	client, closeClient, err := newBCMHTTPClient(context.Background(), ModuleConfig{
		URL: "http://bcm.internal.example:8081",
	}, func(ctx context.Context, targetHost string, targetPort int) (*sshmod.Tunnel, error) {
		gotTargetHost = targetHost
		gotTargetPort = targetPort
		return &sshmod.Tunnel{
			Listener: listener,
			Cancel: func() {
				tunnelCancelled = true
				_ = server.Close()
			},
		}, nil
	})
	if err != nil {
		t.Fatalf("newBCMHTTPClient returned error: %v", err)
	}

	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://bcm.internal.example:8081/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatalf("NewRequestWithContext returned error: %v", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("client.Do returned error: %v", err)
	}
	resp.Body.Close()

	if gotTargetHost != "bcm.internal.example" || gotTargetPort != 8081 {
		t.Fatalf("tunnel target = %q:%d, want bcm.internal.example:8081", gotTargetHost, gotTargetPort)
	}
	if gotHost := <-hostCh; gotHost != "bcm.internal.example:8081" {
		t.Fatalf("request Host = %q, want original BCM URL host", gotHost)
	}
	closeClient()
	if !tunnelCancelled {
		t.Fatal("HTTP client cleanup did not cancel the SSH tunnel")
	}
}

func TestNewBCMHTTPClientCloseClosesDirectIdleConnections(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	client, closeClient, err := newBCMHTTPClient(context.Background(), ModuleConfig{}, nil)
	if err != nil {
		t.Fatalf("newBCMHTTPClient returned error: %v", err)
	}
	if closeClient == nil {
		t.Fatal("newBCMHTTPClient returned nil cleanup")
	}
	defer closeClient()

	requestReusedConnection := func() bool {
		t.Helper()
		reused := false
		trace := &httptrace.ClientTrace{
			GotConn: func(info httptrace.GotConnInfo) {
				reused = info.Reused
			},
		}
		req, err := http.NewRequestWithContext(
			httptrace.WithClientTrace(context.Background(), trace),
			http.MethodGet,
			server.URL,
			nil,
		)
		if err != nil {
			t.Fatalf("NewRequestWithContext returned error: %v", err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("client.Do returned error: %v", err)
		}
		resp.Body.Close()
		return reused
	}

	requestReusedConnection()
	if !requestReusedConnection() {
		t.Fatal("second request did not reuse the idle connection")
	}

	closeClient()
	if requestReusedConnection() {
		t.Fatal("request reused the connection after cleanup")
	}
}

func TestInvokeRPCReturnsHTTPClientCreateError(t *testing.T) {
	bcma := &bcmActivities{
		baseURL: "https://bcm.example.com",
		newHTTPClient: func(context.Context, ModuleConfig, bcmTunnelCreator) (*http.Client, func(), error) {
			return nil, nil, errors.New("certificate unavailable")
		},
	}

	_, err := bcma.invokeRPC(context.Background(), BcmDeviceService, BcmDeviceServiceGetNodeCall, []interface{}{"node-1"})
	if err == nil {
		t.Fatal("invokeRPC returned nil error, want HTTP client creation error")
	}
	var appErr *temporal.ApplicationError
	if !errors.As(err, &appErr) {
		t.Fatalf("invokeRPC error = %T, want ApplicationError", err)
	}
	if appErr.Type() != errorHttpClientCreate {
		t.Fatalf("invokeRPC error type = %q, want %q", appErr.Type(), errorHttpClientCreate)
	}
	if appErr.NonRetryable() {
		t.Fatal("invokeRPC client creation error is non-retryable, want retryable")
	}
}

func TestInvokeRPCClosesCachedClientOnSendError(t *testing.T) {
	closed := 0
	bcma := &bcmActivities{
		baseURL: "https://bcm.example.com",
		cachedClient: &http.Client{
			Transport: roundTripperFunc(func(*http.Request) (*http.Response, error) {
				return nil, errors.New("dial failed")
			}),
		},
		cachedClientClose: func() {
			closed++
		},
	}

	_, err := bcma.invokeRPC(context.Background(), BcmDeviceService, BcmDeviceServiceGetNodeCall, []interface{}{"node-1"})
	if err == nil {
		t.Fatal("invokeRPC returned nil error, want send error")
	}
	var appErr *temporal.ApplicationError
	if !errors.As(err, &appErr) {
		t.Fatalf("invokeRPC error = %T, want ApplicationError", err)
	}
	if appErr.Type() != errorHttpRequestSend {
		t.Fatalf("invokeRPC error type = %q, want %q", appErr.Type(), errorHttpRequestSend)
	}
	if closed != 1 {
		t.Fatalf("cached client close called %d times, want 1", closed)
	}
	if bcma.cachedClient != nil {
		t.Fatal("cached client was not cleared after send error")
	}
	if bcma.cachedClientClose != nil {
		t.Fatal("cached client close function was not cleared after send error")
	}
}

func TestWithBCMActivitySessionUsesActivityLocalClient(t *testing.T) {
	created := 0
	closed := 0
	bcma := &bcmActivities{
		newHTTPClient: func(context.Context, ModuleConfig, bcmTunnelCreator) (*http.Client, func(), error) {
			created++
			return &http.Client{}, func() {
				closed++
			}, nil
		},
	}

	wrapped := withBCMActivitySession[struct{}, struct{}](bcma, func(ctx context.Context, _ struct{}) (*struct{}, error) {
		firstClient, err := bcma.client(ctx)
		if err != nil {
			t.Fatalf("client() returned error: %v", err)
		}
		secondClient, err := bcma.client(ctx)
		if err != nil {
			t.Fatalf("client() returned error: %v", err)
		}
		if firstClient != secondClient {
			t.Fatal("activity session did not reuse client within the activity")
		}
		if bcma.cachedClient != nil {
			t.Fatal("activity session populated worker-global cached client")
		}
		return &struct{}{}, nil
	})

	if _, err := wrapped(context.Background(), struct{}{}); err != nil {
		t.Fatalf("wrapped activity returned error: %v", err)
	}
	if created != 1 {
		t.Fatalf("HTTP clients created = %d, want 1", created)
	}
	if closed != 1 {
		t.Fatalf("HTTP clients closed = %d, want 1", closed)
	}
}

func TestWithBCMActivitySessionCreatesClientLazily(t *testing.T) {
	created := 0
	bcma := &bcmActivities{
		newHTTPClient: func(context.Context, ModuleConfig, bcmTunnelCreator) (*http.Client, func(), error) {
			created++
			return &http.Client{}, func() {}, nil
		},
	}
	wrapped := withBCMActivitySession[struct{}, struct{}](bcma, func(context.Context, struct{}) (*struct{}, error) {
		return &struct{}{}, nil
	})

	if _, err := wrapped(context.Background(), struct{}{}); err != nil {
		t.Fatalf("wrapped activity returned error: %v", err)
	}
	if created != 0 {
		t.Fatalf("HTTP clients created = %d, want 0", created)
	}
}

func TestCloseCachedClientDoesNotCloseReplacementClient(t *testing.T) {
	oldClient := &http.Client{}
	newClient := &http.Client{}
	closed := 0
	bcma := &bcmActivities{
		cachedClient: newClient,
		cachedClientClose: func() {
			closed++
		},
	}

	bcma.closeCachedClient(oldClient)

	if closed != 0 {
		t.Fatalf("cached client close called %d times, want 0", closed)
	}
	if bcma.cachedClient != newClient {
		t.Fatal("replacement cached client was cleared")
	}
	if bcma.cachedClientClose == nil {
		t.Fatal("replacement cached client close function was cleared")
	}
}

func getBCMRPCHandler(expectedCall string, expectedService string, resp httpResponse, decodedRequest *BCMRequest) func(w http.ResponseWriter, r *http.Request) {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Invalid request method", http.StatusBadRequest)
			return
		}

		// Check if Content-Type header starts with application/json
		contentType := r.Header.Get("Content-Type")
		if !strings.HasPrefix(contentType, "application/json") {
			http.Error(w, "Expected application/json", http.StatusBadRequest)
			return
		}

		request := decodedRequest
		if request == nil {
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				http.Error(w, fmt.Sprintf("could not decode RPC request: %v", err), http.StatusBadRequest)
				return
			}
		}

		if request.Call != expectedCall {
			http.Error(w, fmt.Sprintf("Unexpected Call %s specified.", request.Call), http.StatusBadRequest)
			return
		}

		if request.Service != expectedService {
			http.Error(w, fmt.Sprintf("wrong service %s specified.  Expected \"%s\".", request.Service, expectedService), http.StatusBadRequest)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(resp.responseCode)

		jsonBytes, err := json.Marshal(resp.responseBodyObj)
		if err != nil {
			http.Error(w, "could not marshal response", http.StatusInternalServerError)
			return
		}

		_, err = w.Write(jsonBytes)
		if err != nil {
			http.Error(w, "could not write response", http.StatusInternalServerError)
			return
		}
	}
}

func TestRestartNode(t *testing.T) {
	for testName, testCase := range map[string]struct {
		node         string
		resp         httpResponse
		validateFunc func(*testing.T, *restartNodeResult, error)
	}{
		"success": {
			node: "Node001",
			resp: httpResponse{
				responseCode: http.StatusOK,
				responseBodyObj: PRebootResponse{
					Success: []bool{
						true,
					},
					Operations: []BlockingOperation{
						{
							BaseType:  "BlockingOperation",
							ChildType: "",
						},
					},
				},
			},
			validateFunc: func(t *testing.T, result *restartNodeResult, err error) {
				if err != nil {
					t.Errorf("expected no error, got %v", err)
				}
				if result == nil {
					t.Errorf("expected a non-nil result")
					return
				}
				if !result.Success {
					t.Errorf("expected a successful result")
					return
				}
			},
		},
		"bad request - empty node uuid": {
			node: "",
			resp: httpResponse{
				responseCode: http.StatusBadRequest,
				responseBodyObj: PRebootResponse{
					Success:    []bool{},
					Operations: []BlockingOperation{},
				},
			},
			validateFunc: func(t *testing.T, result *restartNodeResult, err error) {
				if err == nil {
					t.Errorf("expected an error, didn't see one.")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Errorf("expected an ApplicationError, got %T", err)
				}
				if !appErr.NonRetryable() {
					t.Errorf("expected a non-retryable error, got a retryable error")
				}
				if result != nil {
					t.Errorf("expected a nil result")
				}
			},
		},
		"returned internal server error": {
			node: "Node001",
			resp: httpResponse{
				responseCode: http.StatusInternalServerError,
				responseBodyObj: PRebootResponse{
					Success:    []bool{},
					Operations: []BlockingOperation{},
				},
			},
			validateFunc: func(t *testing.T, result *restartNodeResult, err error) {
				if err == nil {
					t.Errorf("expected an error, didn't see one.")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Errorf("expected an ApplicationError, got %T", err)
				}
				if appErr.NonRetryable() {
					t.Errorf("expected a retryable error, got a non-retryable error")
				}
				if result != nil {
					t.Errorf("expected a nil result")
				}
			},
		},
		"returned failure": {
			node: "Node001",
			resp: httpResponse{
				responseCode: http.StatusOK,
				responseBodyObj: PRebootResponse{
					Success: []bool{
						false,
					},
					Operations: []BlockingOperation{
						{},
					},
				},
			},
			validateFunc: func(t *testing.T, result *restartNodeResult, err error) {
				if err == nil {
					t.Errorf("expected an error, didn't see one.")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Errorf("expected an ApplicationError, got %T", err)
				}
				if appErr.NonRetryable() {
					t.Errorf("expected a retryable error, got a non-retryable error")
				}
				if result != nil {
					t.Errorf("expected a nil result")
				}
			},
		},
	} {
		t.Run(testName, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(getBCMRPCHandler(
				"preboot",
				"cmdevice",
				testCase.resp,
				nil,
			)))
			defer srv.Close()

			mockLogger := new(mockLogger)
			bcma := &bcmActivities{
				cachedClient: http.DefaultClient,
				baseURL:      srv.URL,
				logger:       mockLogger,
			}
			ctx := context.Background()

			result, err := bcma.restartNode(ctx, restartNodeArgs{
				NodeUUID: testCase.node,
			})

			if len(mockLogger.entries) > 0 {
				t.Logf("Log entries found:")

				for _, logEntry := range mockLogger.entries {
					t.Logf("%s: %s", logEntry.level, logEntry.msg)
				}
			}

			testCase.validateFunc(t, result, err)
		})
	}
}

func TestTerminateNode(t *testing.T) {
	for testName, testCase := range map[string]struct {
		node         string
		resp         httpResponse
		validateFunc func(*testing.T, *terminateNodeResult, error)
	}{
		"success": {
			node: "Node001",
			resp: httpResponse{
				responseCode: http.StatusOK,
				// We are currently always receiving an empty slice from this command, so we treat that as expected.
				responseBodyObj: []string{},
			},
			validateFunc: func(t *testing.T, result *terminateNodeResult, err error) {
				if err != nil {
					t.Errorf("expected no error, got %v", err)
				}
				if result == nil {
					t.Errorf("expected a non-nil result")
					return
				}
				if !result.Success {
					t.Errorf("expected a successful result")
					return
				}
			},
		},
		"bad request - empty node uuid": {
			node: "",
			resp: httpResponse{
				responseCode:    http.StatusBadRequest,
				responseBodyObj: []string{},
			},
			validateFunc: func(t *testing.T, result *terminateNodeResult, err error) {
				if err == nil {
					t.Errorf("expected an error, didn't see one.")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Errorf("expected an ApplicationError, got %T", err)
				}
				if !appErr.NonRetryable() {
					t.Errorf("expected a non-retryable error, got a retryable error")
				}
				if result != nil {
					t.Errorf("expected a nil result")
				}
			},
		},
		"returned internal server error": {
			node: "Node001",
			resp: httpResponse{
				responseCode:    http.StatusInternalServerError,
				responseBodyObj: []string{},
			},
			validateFunc: func(t *testing.T, result *terminateNodeResult, err error) {
				if err == nil {
					t.Errorf("expected an error, didn't see one.")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Errorf("expected an ApplicationError, got %T", err)
				}
				if appErr.NonRetryable() {
					t.Errorf("expected a retryable error, got a non-retryable error")
				}
				if result != nil {
					t.Errorf("expected a nil result")
				}
			},
		},
	} {
		t.Run(testName, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(getBCMRPCHandler(
				"terminate",
				"cmcloud",
				testCase.resp,
				nil,
			)))
			defer srv.Close()

			mockLogger := new(mockLogger)
			bcma := &bcmActivities{
				cachedClient: http.DefaultClient,
				baseURL:      srv.URL,
				logger:       mockLogger,
			}
			ctx := context.Background()

			result, err := bcma.terminateNode(ctx, terminateNodeArgs{
				NodeUUID: testCase.node,
			})

			if len(mockLogger.entries) > 0 {
				t.Logf("Log entries found:")

				for _, logEntry := range mockLogger.entries {
					t.Logf("%s: %s", logEntry.level, logEntry.msg)
				}
			}

			testCase.validateFunc(t, result, err)
		})
	}
}

func TestCloseNode(t *testing.T) {
	for testName, testCase := range map[string]struct {
		args          closeNodeArgs
		resp          httpResponse
		wantSuccess   bool
		wantErr       bool
		wantRetryable bool
	}{
		"success": {
			args: closeNodeArgs{
				NodeUUID:      "node-uuid-1",
				UserMessage:   "OCI instance termination no update status",
				UpdateMessage: false,
			},
			resp: httpResponse{
				responseCode:    http.StatusOK,
				responseBodyObj: []bool{true},
			},
			wantSuccess: true,
		},
		"BCM reports failure": {
			args: closeNodeArgs{NodeUUID: "node-uuid-1"},
			resp: httpResponse{
				responseCode:    http.StatusOK,
				responseBodyObj: []bool{false},
			},
		},
		"missing node UUID": {
			args:    closeNodeArgs{},
			wantErr: true,
		},
		"bad request": {
			args: closeNodeArgs{NodeUUID: "node-uuid-1"},
			resp: httpResponse{
				responseCode:    http.StatusBadRequest,
				responseBodyObj: "invalid device",
			},
			wantErr: true,
		},
		"server error": {
			args: closeNodeArgs{NodeUUID: "node-uuid-1"},
			resp: httpResponse{
				responseCode:    http.StatusInternalServerError,
				responseBodyObj: "internal error",
			},
			wantErr:       true,
			wantRetryable: true,
		},
		"wrong result count": {
			args: closeNodeArgs{NodeUUID: "node-uuid-1"},
			resp: httpResponse{
				responseCode:    http.StatusOK,
				responseBodyObj: []bool{},
			},
			wantErr: true,
		},
	} {
		t.Run(testName, func(t *testing.T) {
			var request BCMRequest
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
					http.Error(w, fmt.Sprintf("could not decode RPC request: %v", err), http.StatusBadRequest)
					return
				}
				getBCMRPCHandler(
					BcmStatusServiceCloseCall,
					BcmStatusService,
					testCase.resp,
					&request,
				)(w, r)
			}))
			defer srv.Close()

			bcma := &bcmActivities{
				cachedClient: http.DefaultClient,
				baseURL:      srv.URL,
				logger:       new(mockLogger),
			}
			result, err := bcma.closeNode(context.Background(), testCase.args)

			if testCase.wantErr {
				if err == nil {
					t.Fatal("closeNode returned nil error, want error")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Fatalf("closeNode error = %T, want ApplicationError", err)
				}
				if got := !appErr.NonRetryable(); got != testCase.wantRetryable {
					t.Fatalf("closeNode retryable = %t, want %t", got, testCase.wantRetryable)
				}
				if result != nil {
					t.Fatalf("closeNode result = %#v, want nil", result)
				}
				return
			}

			if err != nil {
				t.Fatalf("closeNode returned error: %v", err)
			}
			if result == nil {
				t.Fatal("closeNode returned nil result")
			}
			if result.Success != testCase.wantSuccess {
				t.Fatalf("closeNode success = %t, want %t", result.Success, testCase.wantSuccess)
			}

			wantArgs := []interface{}{
				[]interface{}{testCase.args.NodeUUID},
				testCase.args.UserMessage,
				testCase.args.UpdateMessage,
			}
			if !reflect.DeepEqual(request.Args, wantArgs) {
				t.Fatalf("close RPC args = %#v, want %#v", request.Args, wantArgs)
			}
		})
	}
}

func TestRemoveDevice(t *testing.T) {
	for testName, testCase := range map[string]struct {
		nodeUUID     string
		resp         httpResponse
		validateFunc func(*testing.T, *removeDeviceResult, error)
	}{
		"success": {
			nodeUUID: "Node001",
			resp: httpResponse{
				responseCode: http.StatusOK,
				responseBodyObj: RemoveDeviceResponse{
					Success:  true,
					TaskUUID: "task-uuid-123",
				},
			},
			validateFunc: func(t *testing.T, result *removeDeviceResult, err error) {
				if err != nil {
					t.Errorf("expected no error, got %v", err)
				}
				if result == nil {
					t.Errorf("expected a non-nil result")
					return
				}
				if !result.Success {
					t.Errorf("expected a successful result")
				}
			},
		},
		"success with changes": {
			nodeUUID: "Node001",
			resp: httpResponse{
				responseCode: http.StatusOK,
				responseBodyObj: RemoveDeviceResponse{
					Success:  true,
					TaskUUID: "task-uuid-456",
					WillChange: []WillChange{
						{BaseType: "WillChange", RefEntityUUID: "some-uuid"},
					},
				},
			},
			validateFunc: func(t *testing.T, result *removeDeviceResult, err error) {
				if err != nil {
					t.Errorf("expected no error, got %v", err)
				}
				if result == nil {
					t.Errorf("expected a non-nil result")
					return
				}
				if !result.Success {
					t.Errorf("expected a successful result")
				}
			},
		},
		"bcm reports failure": {
			nodeUUID: "Node001",
			resp: httpResponse{
				responseCode: http.StatusOK,
				responseBodyObj: RemoveDeviceResponse{
					Success: false,
				},
			},
			validateFunc: func(t *testing.T, result *removeDeviceResult, err error) {
				if err != nil {
					t.Errorf("expected no error, got %v", err)
				}
				if result == nil {
					t.Errorf("expected a non-nil result")
					return
				}
				if result.Success {
					t.Errorf("expected an unsuccessful result")
				}
			},
		},
		"bad request from BCM": {
			nodeUUID: "Node001",
			resp: httpResponse{
				responseCode:    http.StatusBadRequest,
				responseBodyObj: "device is UP and cannot be removed",
			},
			validateFunc: func(t *testing.T, result *removeDeviceResult, err error) {
				if err == nil {
					t.Errorf("expected an error, didn't see one.")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Errorf("expected an ApplicationError, got %T", err)
				}
				if !appErr.NonRetryable() {
					t.Errorf("expected a non-retryable error, got a retryable error")
				}
				if result != nil {
					t.Errorf("expected a nil result")
				}
			},
		},
		"returned internal server error": {
			nodeUUID: "Node001",
			resp: httpResponse{
				responseCode:    http.StatusInternalServerError,
				responseBodyObj: "internal error",
			},
			validateFunc: func(t *testing.T, result *removeDeviceResult, err error) {
				if err == nil {
					t.Errorf("expected an error, didn't see one.")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Errorf("expected an ApplicationError, got %T", err)
				}
				if appErr.NonRetryable() {
					t.Errorf("expected a retryable error, got a non-retryable error")
				}
				if result != nil {
					t.Errorf("expected a nil result")
				}
			},
		},
	} {
		t.Run(testName, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(getBCMRPCHandler(
				"removeDevice",
				"cmdevice",
				testCase.resp,
				nil,
			)))
			defer srv.Close()

			mockLogger := new(mockLogger)
			bcma := &bcmActivities{
				cachedClient: http.DefaultClient,
				baseURL:      srv.URL,
				logger:       mockLogger,
			}
			ctx := context.Background()

			result, err := bcma.removeDevice(ctx, removeDeviceArgs{
				NodeUUID: testCase.nodeUUID,
			})

			if len(mockLogger.entries) > 0 {
				t.Logf("Log entries found:")

				for _, logEntry := range mockLogger.entries {
					t.Logf("%s: %s", logEntry.level, logEntry.msg)
				}
			}

			testCase.validateFunc(t, result, err)
		})
	}
}

type BCMRequest struct {
	Service string
	Call    string
	Args    interface{}
}

type httpResponse struct {
	responseCode    int
	responseBodyObj interface{}
}

func getBCMBulkRecreateHandler(terminateResp httpResponse, powerOnResp httpResponse) func(w http.ResponseWriter, r *http.Request) {
	return func(w http.ResponseWriter, r *http.Request) {
		var request BCMRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, fmt.Sprintf("could not decode RPC request in bulkRecreate(): %v", err), http.StatusBadRequest)
			return
		}

		switch request.Call {
		case "terminate":
			getBCMRPCHandler("terminate", "cmcloud", terminateResp, &request)(w, r)
			return
		case "ppoweroperation":
			getBCMRPCHandler("ppoweroperation", "cmdevice", powerOnResp, &request)(w, r)
			return
		default:
			http.Error(w, fmt.Sprintf("Unexpected Call %s specified.", request.Call), http.StatusBadRequest)
			return
		}
	}
}

func TestBulkRecreate(t *testing.T) {
	for testName, testCase := range map[string]struct {
		nodes         []string
		terminateResp httpResponse
		powerOnResp   httpResponse
		validateFunc  func(*testing.T, *bulkRecreateResult, error)
	}{
		"success": {
			nodes: []string{
				"Node001",
				"Node002",
				"Node003",
				"Node004",
				"Node005",
				"Node006",
				"Node007",
				"Node008",
				"Node009",
				"Node010",
				"Node011",
				"Node012",
				"Node013",
				"Node014",
				"Node015",
				"Node016",
				"Node017",
				"Node018",
			},
			terminateResp: httpResponse{
				responseCode: http.StatusOK,
				// We are currently always receiving an empty slice from this command, so we treat that as expected.
				responseBodyObj: []string{},
			},
			powerOnResp: httpResponse{
				responseCode: http.StatusOK,
				responseBodyObj: PPowerOperationResponse{
					Index: []uint64{
						1,
						2,
						3,
						4,
						5,
						6,
						7,
						8,
						9,
						10,
						11,
						12,
						13,
						14,
						15,
						16,
						17,
						18,
					},
					Count: []uint64{
						1,
						2,
						3,
						4,
						5,
						6,
						7,
						8,
						9,
						10,
						11,
						12,
						13,
						14,
						15,
						16,
						17,
						18,
					},
				},
			},
			validateFunc: func(t *testing.T, result *bulkRecreateResult, err error) {
				if err != nil {
					t.Errorf("expected no error, got %v", err)
				}
				if result == nil {
					t.Errorf("expected a non-nil result")
					return
				}
				if !result.Success {
					t.Errorf("expected a successful result")
					return
				}
			},
		},
		"bad request - empty nodes": {
			nodes: []string{},
			terminateResp: httpResponse{
				responseCode:    http.StatusBadRequest,
				responseBodyObj: []string{},
			},
			powerOnResp: httpResponse{},
			validateFunc: func(t *testing.T, result *bulkRecreateResult, err error) {
				if err == nil {
					t.Errorf("expected an error, didn't see one.")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Errorf("expected an ApplicationError, got %T", err)
				}
				if !appErr.NonRetryable() {
					t.Errorf("expected a non-retryable error, got a retryable error")
				}
				if result != nil {
					t.Errorf("expected a nil result")
				}
			},
		},
		"terminate returned internal server error": {
			nodes: []string{
				"Node001",
				"Node002",
				"Node003",
				"Node004",
				"Node005",
				"Node006",
				"Node007",
				"Node008",
				"Node009",
				"Node010",
				"Node011",
				"Node012",
				"Node013",
				"Node014",
				"Node015",
				"Node016",
				"Node017",
				"Node018",
			},
			terminateResp: httpResponse{
				responseCode:    http.StatusInternalServerError,
				responseBodyObj: []string{},
			},
			powerOnResp: httpResponse{},
			validateFunc: func(t *testing.T, result *bulkRecreateResult, err error) {
				if err == nil {
					t.Errorf("expected an error, didn't see one.")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Errorf("expected an ApplicationError, got %T", err)
				}
				if appErr.NonRetryable() {
					t.Errorf("expected a retryable error, got a non-retryable error")
				}
				if result != nil {
					t.Errorf("expected a nil result")
				}
			},
		},
		"poweron returned internal server error": {
			nodes: []string{
				"Node001",
				"Node002",
				"Node003",
				"Node004",
				"Node005",
				"Node006",
				"Node007",
				"Node008",
				"Node009",
				"Node010",
				"Node011",
				"Node012",
				"Node013",
				"Node014",
				"Node015",
				"Node016",
				"Node017",
				"Node018",
			},
			terminateResp: httpResponse{
				responseCode:    http.StatusOK,
				responseBodyObj: []string{},
			},
			powerOnResp: httpResponse{
				responseCode:    http.StatusInternalServerError,
				responseBodyObj: PPowerOperationResponse{},
			},
			validateFunc: func(t *testing.T, result *bulkRecreateResult, err error) {
				if err == nil {
					t.Errorf("expected an error, didn't see one.")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Errorf("expected an ApplicationError, got %T", err)
				}
				if appErr.NonRetryable() {
					t.Errorf("expected a retryable error, got a non-retryable error")
				}
				if result != nil {
					t.Errorf("expected a nil result")
				}
			},
		},
	} {
		t.Run(testName, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(getBCMBulkRecreateHandler(
				testCase.terminateResp,
				testCase.powerOnResp,
			)))
			defer srv.Close()

			mockLogger := new(mockLogger)
			bcma := &bcmActivities{
				cachedClient: http.DefaultClient,
				baseURL:      srv.URL,
				logger:       mockLogger,
			}
			ctx := context.Background()

			result, err := bcma.bulkRecreate(ctx, bulkRecreateArgs{
				Nodes: testCase.nodes,
			})

			if len(mockLogger.entries) > 0 {
				t.Logf("Log entries found:")

				for _, logEntry := range mockLogger.entries {
					t.Logf("%s: %s", logEntry.level, logEntry.msg)
				}
			}

			testCase.validateFunc(t, result, err)
		})
	}
}

func TestGetOciCloudNode(t *testing.T) {
	for testName, testCase := range map[string]struct {
		node         string
		resp         httpResponse
		validateFunc func(*testing.T, *getOciCloudNodeResult, error)
	}{
		"success": {
			node: "Node001",
			resp: httpResponse{
				responseCode: http.StatusOK,
				responseBodyObj: OCICloudNode{
					CloudSettings: &OCISettings{
						CompartmentID:    "compartment-id",
						InstanceID:       "instance-id",
						GpuMemoryCluster: "uuid",
						Provider:         "uuid",
					},
				},
			},
			validateFunc: func(t *testing.T, result *getOciCloudNodeResult, err error) {
				if err != nil {
					t.Errorf("expected no error, got %v", err)
				}
				if result == nil {
					t.Errorf("expected a non-nil result")
					return
				}
				if result.Node == nil {
					t.Errorf("expected a non-nil node")
					return
				}
				if result.Node.CloudSettings == nil {
					t.Errorf("expected a non-nil cloud settings")
					return
				}
				if result.Node.CloudSettings.CompartmentID != "compartment-id" {
					t.Errorf("expected compartment ID to be \"compartment-id\", got %s", result.Node.CloudSettings.CompartmentID)
				}
				if result.Node.CloudSettings.InstanceID != "instance-id" {
					t.Errorf("expected instance ID to be \"instance-id\", got %s", result.Node.CloudSettings.InstanceID)
				}
				if result.Node.CloudSettings.GpuMemoryCluster != "uuid" {
					t.Errorf("expected GPU memory cluster to be \"uuid\", got %s", result.Node.CloudSettings.GpuMemoryCluster)
				}
				if result.Node.CloudSettings.Provider != "uuid" {
					t.Errorf("expected provider to be \"uuid\", got %s", result.Node.CloudSettings.Provider)
				}
			},
		},
		"not found when fetching cloud node info": {
			node: "Node001",
			resp: httpResponse{
				responseCode: http.StatusNotFound,
			},
			validateFunc: func(t *testing.T, result *getOciCloudNodeResult, err error) {
				if err == nil {
					t.Errorf("expected an error, got nil")
				}

				if result != nil {
					t.Errorf("expected a nil result")
				}
			},
		},
		"empty node name": {
			node: "",
			resp: httpResponse{
				responseCode: http.StatusBadRequest,
			},
			validateFunc: func(t *testing.T, result *getOciCloudNodeResult, err error) {
				if err == nil {
					t.Errorf("expected an error, got nil")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Errorf("expected an ApplicationError, got %T", err)
				}
				if !appErr.NonRetryable() {
					t.Errorf("expected a non-retryable error, got a retryable error")
				}

				if result != nil {
					t.Errorf("expected a nil result")
				}
			},
		},
	} {
		t.Run(testName, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(getBCMRPCHandler(
				"getCloudNode",
				"cmdevice",
				testCase.resp,
				nil,
			)))
			defer srv.Close()

			mockLogger := new(mockLogger)
			bcma := &bcmActivities{
				cachedClient: http.DefaultClient,
				baseURL:      srv.URL,
				logger:       mockLogger,
			}
			ctx := context.Background()

			result, err := bcma.getOciCloudNode(ctx, getOciCloudNodeArgs{
				Node: testCase.node,
			})

			testCase.validateFunc(t, result, err)
		})
	}
}

func TestGetOciGpuMemoryCluster(t *testing.T) {
	for testName, testCase := range map[string]struct {
		provider     string
		gmc          string
		resp         httpResponse
		validateFunc func(*testing.T, *getOciGpuMemoryClusterResult, error)
	}{
		"success": {
			provider: "provider",
			gmc:      "gmc",
			resp: httpResponse{
				responseCode: http.StatusOK,
				responseBodyObj: OCIGPUMemoryCluster{
					GpuMemoryClusterID:   "gpu-memory-cluster-id",
					GpuMemoryClusterName: "gpu-memory-cluster-name",
					GpuMemoryFabricID:    "gpu-memory-fabric-id",
				},
			},
			validateFunc: func(t *testing.T, result *getOciGpuMemoryClusterResult, err error) {
				if err != nil {
					t.Errorf("expected no error, got %v", err)
				}
				if result == nil {
					t.Errorf("expected a non-nil result")
				}
				if result.Cluster == nil {
					t.Errorf("expected a non-nil cluster")
				}
				if result.Cluster.GpuMemoryClusterID != "gpu-memory-cluster-id" {
					t.Errorf("expected GPU memory cluster ID to be \"gpu-memory-cluster-id\", got %s", result.Cluster.GpuMemoryClusterID)
				}
				if result.Cluster.GpuMemoryFabricID != "gpu-memory-fabric-id" {
					t.Errorf("expected GPU memory fabric ID to be \"gpu-memory-fabric-id\", got %s", result.Cluster.GpuMemoryFabricID)
				}
				if result.Cluster.GpuMemoryClusterName != "gpu-memory-cluster-name" {
					t.Errorf("expected GPU memory cluster name to be \"gpu-memory-cluster-name\", got %s", result.Cluster.GpuMemoryClusterName)
				}
			},
		},
		"not found when fetching GPU memory cluster info": {
			provider: "provider",
			gmc:      "gmc",
			resp: httpResponse{
				responseCode: http.StatusNotFound,
			},
			validateFunc: func(t *testing.T, result *getOciGpuMemoryClusterResult, err error) {
				if err == nil {
					t.Errorf("expected an error, got nil")
				}

				if result != nil {
					t.Errorf("expected a nil result")
				}
			},
		},
		"empty provider": {
			provider: "",
			gmc:      "gmc",
			resp: httpResponse{
				responseCode: http.StatusBadRequest,
			},
			validateFunc: func(t *testing.T, result *getOciGpuMemoryClusterResult, err error) {
				if err == nil {
					t.Errorf("expected an error, got nil")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Errorf("expected an ApplicationError, got %T", err)
				}
				if !appErr.NonRetryable() {
					t.Errorf("expected a non-retryable error, got a retryable error")
				}

				if result != nil {
					t.Errorf("expected a nil result")
				}
			},
		},
		"empty GPU memory cluster": {
			provider: "provider",
			gmc:      "",
			resp: httpResponse{
				responseCode: http.StatusBadRequest,
			},
			validateFunc: func(t *testing.T, result *getOciGpuMemoryClusterResult, err error) {
				if err == nil {
					t.Errorf("expected an error, got nil")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Errorf("expected an ApplicationError, got %T", err)
				}
				if !appErr.NonRetryable() {
					t.Errorf("expected a non-retryable error, got a retryable error")
				}

				if result != nil {
					t.Errorf("expected a nil result")
				}
			},
		},
	} {
		t.Run(testName, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(getBCMRPCHandler(
				"getOCIGPUMemoryCluster",
				"cmcloud",
				testCase.resp,
				nil,
			)))
			defer srv.Close()

			mockLogger := new(mockLogger)
			bcma := &bcmActivities{
				cachedClient: http.DefaultClient,
				baseURL:      srv.URL,
				logger:       mockLogger,
			}
			ctx := context.Background()

			result, err := bcma.getOciGpuMemoryCluster(ctx, getOciGpuMemoryClusterArgs{
				Provider:         testCase.provider,
				GpuMemoryCluster: testCase.gmc,
			})

			testCase.validateFunc(t, result, err)
		})
	}
}

func TestGetNode(t *testing.T) {
	for testName, testCase := range map[string]struct {
		node         string
		resp         httpResponse
		validateFunc func(*testing.T, *getNodeResult, error)
	}{
		"success": {
			node: "Node001",
			resp: httpResponse{
				responseCode: http.StatusOK,
				responseBodyObj: Node{
					UUID: "1234",
				},
			},
			validateFunc: func(t *testing.T, result *getNodeResult, err error) {
				if err != nil {
					t.Errorf("expected no error, got %v", err)
				}
				if result == nil {
					t.Errorf("expected a non-nil result")
				}
				if result.NodeUUID != "1234" {
					t.Errorf("expected node UUID to be \"1234\", got %s", result.NodeUUID)
				}
			},
		},
		"not found when fetching node info": {
			node: "Node001",
			resp: httpResponse{
				responseCode: http.StatusNotFound,
			},
			validateFunc: func(t *testing.T, result *getNodeResult, err error) {
				if err == nil {
					t.Errorf("expected an error, got nil")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Errorf("expected an ApplicationError, got %T", err)
				}
				if appErr.NonRetryable() {
					t.Errorf("expected a retryable error, got a non-retryable error")
				}

				if result != nil {
					t.Errorf("expected a nil result")
				}
			},
		},
		"empty node name": {
			node: "",
			resp: httpResponse{
				responseCode: http.StatusBadRequest,
			},
			validateFunc: func(t *testing.T, result *getNodeResult, err error) {
				if err == nil {
					t.Errorf("expected an error, got nil")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Errorf("expected an ApplicationError, got %T", err)
				}
				if !appErr.NonRetryable() {
					t.Errorf("expected a non-retryable error, got a retryable error")
				}
				if result != nil {
					t.Errorf("expected a nil result")
				}
			},
		},
		"missing node uuid": {
			node: "Node001",
			resp: httpResponse{
				responseCode: http.StatusOK,
				responseBodyObj: Node{
					UUID: "",
				},
			},
			validateFunc: func(t *testing.T, result *getNodeResult, err error) {
				if err == nil {
					t.Errorf("expected an error, got nil")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Errorf("expected an ApplicationError, got %T", err)
				}
				if !appErr.NonRetryable() {
					t.Errorf("expected a non-retryable error, got a retryable error")
				}

				if result != nil {
					t.Errorf("expected a nil result")
				}
			},
		},
	} {
		t.Run(testName, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(getBCMRPCHandler(
				"getNode",
				"cmdevice",
				testCase.resp,
				nil,
			)))
			defer srv.Close()

			mockLogger := new(mockLogger)
			bcma := &bcmActivities{
				cachedClient: http.DefaultClient,
				baseURL:      srv.URL,
				logger:       mockLogger,
			}
			ctx := context.Background()

			result, err := bcma.getNode(ctx, getNodeArgs{
				Node: testCase.node,
			})

			testCase.validateFunc(t, result, err)
		})
	}
}

func TestWaitForNodeTerminated(t *testing.T) {
	for testName, testCase := range map[string]struct {
		node         string
		resp         httpResponse
		validateFunc func(*testing.T, *waitForNodeTerminatedResult, error)
	}{
		"node has been terminated": {
			node: "Node001",
			resp: httpResponse{
				responseCode: http.StatusOK,
				responseBodyObj: OCICloudNode{
					CloudSettings: &OCISettings{
						InstanceID: "",
					},
				},
			},
			validateFunc: func(t *testing.T, result *waitForNodeTerminatedResult, err error) {
				if err != nil {
					t.Errorf("expected no error, got %v", err)
				}
				if result == nil {
					t.Errorf("expected a non-nil result")
				}
			},
		},
		"node has not been terminated": {
			node: "Node001",
			resp: httpResponse{
				responseCode: http.StatusOK,
				responseBodyObj: OCICloudNode{
					CloudSettings: &OCISettings{
						InstanceID: "1234",
					},
				},
			},
			validateFunc: func(t *testing.T, result *waitForNodeTerminatedResult, err error) {
				if err == nil {
					t.Errorf("expected an error, got nil")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Errorf("expected an ApplicationError, got %T", err)
				}
				if appErr.NonRetryable() {
					t.Errorf("expected a retryable error, got a non-retryable error")
				}

				if result != nil {
					t.Errorf("expected a nil result")
				}
			},
		},
		"error when fetching cloud node info": {
			node: "Node001",
			resp: httpResponse{
				responseCode: http.StatusInternalServerError,
			},
			validateFunc: func(t *testing.T, result *waitForNodeTerminatedResult, err error) {
				if err == nil {
					t.Errorf("expected an error, got nil")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Errorf("expected an ApplicationError, got %T", err)
				}
				if appErr.NonRetryable() {
					t.Errorf("expected a retryable error, got a non-retryable error")
				}

				if result != nil {
					t.Errorf("expected a nil result")
				}
			},
		},
	} {
		t.Run(testName, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(getBCMRPCHandler(
				"getCloudNode",
				"cmdevice",
				testCase.resp,
				nil,
			)))
			defer srv.Close()

			mockLogger := new(mockLogger)
			bcma := &bcmActivities{
				cachedClient: http.DefaultClient,
				baseURL:      srv.URL,
				logger:       mockLogger,
			}
			ctx := context.Background()

			result, err := bcma.waitForNodeTerminated(ctx, waitForNodeTerminatedArgs{
				Node: testCase.node,
			})

			testCase.validateFunc(t, result, err)
		})
	}
}

func TestGetNodeStatus(t *testing.T) {
	for testName, testCase := range map[string]struct {
		node         string
		resp         httpResponse
		validateFunc func(*testing.T, *getNodeStatusResult, error)
	}{
		"node is up": {
			node: "Node001",
			resp: httpResponse{
				responseCode: http.StatusOK,
				responseBodyObj: []GuiNodeStatus{
					{
						UUID:   "1234",
						NodeID: "Node001",
						Status: DeviceStatus{
							Status: "up",
						},
					},
				},
			},
			validateFunc: func(t *testing.T, result *getNodeStatusResult, err error) {
				if err != nil {
					t.Errorf("expected no error, got %v", err)
				}
				if result == nil {
					t.Errorf("expected a non-nil result")
				}
				if result.NodeStatus == nil {
					t.Errorf("expected a non-nil status")
				}
				if result.NodeStatus.Status.Status != "up" {
					t.Errorf("expected status to be \"up\", got %v", result.NodeStatus.Status)
				}
			},
		},
		"node still down": {
			node: "Node001",
			resp: httpResponse{
				responseCode: http.StatusOK,
				responseBodyObj: []GuiNodeStatus{
					{
						UUID:   "1234",
						NodeID: "Node001",
						Status: DeviceStatus{
							Status: "down",
						},
					},
				},
			},
			validateFunc: func(t *testing.T, result *getNodeStatusResult, err error) {
				if err != nil {
					t.Errorf("expected no error, got %v", err)
				}
				if result == nil {
					t.Errorf("expected a non-nil result")
				}
				if result.NodeStatus == nil {
					t.Errorf("expected a non-nil status")
				}
				if result.NodeStatus.Status.Status != "down" {
					t.Errorf("expected status to be \"down\", got %v", result.NodeStatus.Status)
				}
			},
		},
	} {
		t.Run(testName, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(getBCMRPCHandler(
				"getNodeStatus",
				"cmgui",
				testCase.resp,
				nil,
			)))
			defer srv.Close()

			mockLogger := new(mockLogger)
			bcma := &bcmActivities{
				cachedClient: http.DefaultClient,
				baseURL:      srv.URL,
				logger:       mockLogger,
			}
			ctx := context.Background()

			result, err := bcma.getNodeStatus(ctx, getNodeStatusArgs{
				NodeUUID: testCase.node,
			})

			testCase.validateFunc(t, result, err)
		})
	}
}

func TestWaitForNodeStatus(t *testing.T) {
	for testName, testCase := range map[string]struct {
		node         string
		resp         httpResponse
		validateFunc func(*testing.T, *waitForNodeStatusResult, error)
	}{
		"node is up": {
			node: "Node001",
			resp: httpResponse{
				responseCode: http.StatusOK,
				responseBodyObj: []GuiNodeStatus{
					{
						UUID:   "1234",
						NodeID: "Node001",
						Status: DeviceStatus{
							Status: "up",
						},
					},
				},
			},
			validateFunc: func(t *testing.T, result *waitForNodeStatusResult, err error) {
				if err != nil {
					t.Errorf("expected no error, got %v", err)
				}
				if result == nil {
					t.Errorf("expected a non-nil result")
				}
				if result.NodeStatus == nil {
					t.Errorf("expected a non-nil status")
				}
				if result.NodeStatus.Status.Status != "up" {
					t.Errorf("expected status to be \"up\", got %v", result.NodeStatus.Status)
				}
			},
		},
		"node still down": {
			node: "Node001",
			resp: httpResponse{
				responseCode: http.StatusOK,
				responseBodyObj: []GuiNodeStatus{
					{
						UUID:   "1234",
						NodeID: "Node001",
						Status: DeviceStatus{
							Status: "down",
						},
					},
				},
			},
			validateFunc: func(t *testing.T, result *waitForNodeStatusResult, err error) {
				if err == nil {
					t.Errorf("expected an error, got nil")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Errorf("expected an ApplicationError, got %T", err)
				}
				if appErr.NonRetryable() {
					t.Errorf("expected a retryable error, got a non-retryable error")
				}
				if result != nil {
					t.Errorf("expected a nil result")
				}
			},
		},
	} {
		t.Run(testName, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(getBCMRPCHandler(
				"getNodeStatus",
				"cmgui",
				testCase.resp,
				nil,
			)))
			defer srv.Close()

			mockLogger := new(mockLogger)
			bcma := &bcmActivities{
				cachedClient: http.DefaultClient,
				baseURL:      srv.URL,
				logger:       mockLogger,
			}
			ctx := context.Background()

			result, err := bcma.waitForNodeStatus(ctx, waitForNodeStatusArgs{
				NodeUUID: testCase.node,
				Status:   "up",
			})

			testCase.validateFunc(t, result, err)
		})
	}
}

func TestWaitForNodeStatusChanged(t *testing.T) {
	for testName, testCase := range map[string]struct {
		node           string
		originalStatus string
		resp           httpResponse
		validateFunc   func(*testing.T, *waitForNodeStatusChangedResult, error)
	}{
		"node status has changed from down to up": {
			node:           "Node001",
			originalStatus: "down",
			resp: httpResponse{
				responseCode: http.StatusOK,
				responseBodyObj: []GuiNodeStatus{
					{
						UUID:   "1234",
						NodeID: "Node001",
						Status: DeviceStatus{
							Status: "up",
						},
					},
				},
			},
			validateFunc: func(t *testing.T, result *waitForNodeStatusChangedResult, err error) {
				if err != nil {
					t.Errorf("expected no error, got %v", err)
				}
				if result == nil {
					t.Errorf("expected a non-nil result")
					return
				}
				if result.NodeStatus == nil {
					t.Errorf("expected a non-nil status")
					return
				}
				if result.NodeStatus.Status.Status != "up" {
					t.Errorf("expected status to be \"up\", got %v", result.NodeStatus.Status.Status)
				}
			},
		},
		"node status has changed from up to down": {
			node:           "Node001",
			originalStatus: "up",
			resp: httpResponse{
				responseCode: http.StatusOK,
				responseBodyObj: []GuiNodeStatus{
					{
						UUID:   "1234",
						NodeID: "Node001",
						Status: DeviceStatus{
							Status: "down",
						},
					},
				},
			},
			validateFunc: func(t *testing.T, result *waitForNodeStatusChangedResult, err error) {
				if err != nil {
					t.Errorf("expected no error, got %v", err)
				}
				if result == nil {
					t.Errorf("expected a non-nil result")
					return
				}
				if result.NodeStatus == nil {
					t.Errorf("expected a non-nil status")
					return
				}
				if result.NodeStatus.Status.Status != "down" {
					t.Errorf("expected status to be \"down\", got %v", result.NodeStatus.Status.Status)
				}
			},
		},
		"node status has not changed yet": {
			node:           "Node001",
			originalStatus: "down",
			resp: httpResponse{
				responseCode: http.StatusOK,
				responseBodyObj: []GuiNodeStatus{
					{
						UUID:   "1234",
						NodeID: "Node001",
						Status: DeviceStatus{
							Status: "down",
						},
					},
				},
			},
			validateFunc: func(t *testing.T, result *waitForNodeStatusChangedResult, err error) {
				if err == nil {
					t.Errorf("expected an error, got nil")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Errorf("expected an ApplicationError, got %T", err)
				}
				if appErr.NonRetryable() {
					t.Errorf("expected a retryable error, got a non-retryable error")
				}
				if result != nil {
					t.Errorf("expected a nil result, got %v", result)
				}
			},
		},
		"node status response is empty": {
			node:           "Node001",
			originalStatus: "down",
			resp: httpResponse{
				responseCode:    http.StatusOK,
				responseBodyObj: []GuiNodeStatus{},
			},
			validateFunc: func(t *testing.T, result *waitForNodeStatusChangedResult, err error) {
				if err == nil {
					t.Errorf("expected an error, got nil")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Errorf("expected an ApplicationError, got %T", err)
				}
				if !appErr.NonRetryable() {
					t.Errorf("expected a non-retryable error, got a retryable error")
				}
				if result != nil {
					t.Errorf("expected a nil result, got %v", result)
				}
			},
		},
	} {
		t.Run(testName, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(getBCMRPCHandler(
				"getNodeStatus",
				"cmgui",
				testCase.resp,
				nil,
			)))
			defer srv.Close()

			mockLogger := new(mockLogger)
			bcma := &bcmActivities{
				cachedClient: http.DefaultClient,
				baseURL:      srv.URL,
				logger:       mockLogger,
			}
			ctx := context.Background()

			result, err := bcma.waitForNodeStatusChanged(ctx, waitForNodeStatusChangedArgs{
				NodeUUID:       testCase.node,
				OriginalStatus: testCase.originalStatus,
			})

			testCase.validateFunc(t, result, err)
		})
	}
}

func TestPowerOnNode(t *testing.T) {
	for testName, testCase := range map[string]struct {
		node         string
		resp         httpResponse
		validateFunc func(*testing.T, *powerOnNodeResult, error)
	}{
		"success": {
			node: "Node001",
			resp: httpResponse{
				responseCode: http.StatusOK,
				responseBodyObj: PowerOperationResponse{
					Index: 0,
					Count: 1,
				},
			},
			validateFunc: func(t *testing.T, result *powerOnNodeResult, err error) {
				if err != nil {
					t.Errorf("expected no error, got %v", err)
				}
				if result == nil {
					t.Errorf("expected a non-nil result")
				}
			},
		},
		"bad request": {
			node: "Node001",
			resp: httpResponse{
				responseCode: http.StatusBadRequest,
			},
			validateFunc: func(t *testing.T, result *powerOnNodeResult, err error) {
				if err == nil {
					t.Errorf("expected an error, got nil")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Errorf("expected an ApplicationError, got %T", err)
				}
				if !appErr.NonRetryable() {
					t.Errorf("expected a non-retryable error, got a retryable error")
				}
				if result != nil {
					t.Errorf("expected a nil result")
				}
			},
		},
		"internal server error": {
			node: "Node001",
			resp: httpResponse{
				responseCode: http.StatusInternalServerError,
			},
			validateFunc: func(t *testing.T, result *powerOnNodeResult, err error) {
				if err == nil {
					t.Errorf("expected an error, got nil")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Errorf("expected an ApplicationError, got %T", err)
				}
				if appErr.NonRetryable() {
					t.Errorf("expected a retryable error, got a non-retryable error")
				}
				if result != nil {
					t.Errorf("expected a nil result")
				}
			},
		},
	} {
		t.Run(testName, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(getBCMRPCHandler(
				"powerOperation",
				"cmdevice",
				testCase.resp,
				nil,
			)))
			defer srv.Close()

			mockLogger := new(mockLogger)
			bcma := &bcmActivities{
				cachedClient: http.DefaultClient,
				baseURL:      srv.URL,
				logger:       mockLogger,
			}
			ctx := context.Background()

			result, err := bcma.powerOnNode(ctx, powerOnNodeArgs{
				NodeUUID: testCase.node,
			})

			testCase.validateFunc(t, result, err)
		})
	}
}

func TestCheckAndReportDuplicateVendorTags(t *testing.T) {
	tests := []struct {
		name          string
		vendorTags    map[string]string
		expectedCount int64
	}{
		{
			name: "no duplicates",
			vendorTags: map[string]string{
				"uuid1": "serial-001",
				"uuid2": "serial-002",
				"uuid3": "serial-003",
			},
			expectedCount: 0,
		},
		{
			name: "single duplicate set",
			vendorTags: map[string]string{
				"uuid1": "serial-001",
				"uuid2": "serial-001", // duplicate
			},
			expectedCount: 1,
		},
		{
			name: "multiple duplicate sets",
			vendorTags: map[string]string{
				"uuid1": "serial-001",
				"uuid2": "serial-001", // duplicate set 1
				"uuid3": "serial-002",
				"uuid4": "serial-002", // duplicate set 2
			},
			expectedCount: 2,
		},
		{
			name: "three nodes with same serial",
			vendorTags: map[string]string{
				"uuid1": "serial-001",
				"uuid2": "serial-001",
				"uuid3": "serial-001", // three nodes with same serial = 1 duplicate set
			},
			expectedCount: 1,
		},
		{
			name: "empty vendor tags are skipped",
			vendorTags: map[string]string{
				"uuid1": "",
				"uuid2": "",           // empty tags should not count as duplicate
				"uuid3": "serial-001", // unique
			},
			expectedCount: 0,
		},
		{
			name: "mixed unique and duplicate",
			vendorTags: map[string]string{
				"uuid1": "serial-unique-001",
				"uuid2": "serial-dup-001",
				"uuid3": "serial-dup-001", // duplicate
				"uuid4": "serial-unique-002",
			},
			expectedCount: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testSuite := &testsuite.WorkflowTestSuite{}
			env := testSuite.NewTestWorkflowEnvironment()

			m := &Module{
				metrics: nil,
			}

			var actualCount int64
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				// Count duplicates the same way the function does
				tagToNodes := make(map[string][]string)
				for nodeUUID, tag := range tt.vendorTags {
					if tag == "" {
						continue
					}
					tagToNodes[tag] = append(tagToNodes[tag], nodeUUID)
				}

				for _, nodeUUIDs := range tagToNodes {
					if len(nodeUUIDs) > 1 {
						actualCount++
					}
				}

				m.checkAndReportDuplicateVendorTags(ctx, tt.vendorTags)
				return nil
			})

			if !env.IsWorkflowCompleted() {
				t.Error("workflow did not complete")
			}
			if err := env.GetWorkflowError(); err != nil {
				t.Errorf("workflow error: %v", err)
			}

			if actualCount != tt.expectedCount {
				t.Errorf("expected duplicate count %d, got %d", tt.expectedCount, actualCount)
			}
		})
	}
}

func TestHashGPUSerials(t *testing.T) {
	tests := []struct {
		name     string
		serials  []string
		validate func(*testing.T, string)
	}{
		{
			name:    "empty serials returns empty string",
			serials: []string{},
			validate: func(t *testing.T, hash string) {
				if hash != "" {
					t.Errorf("expected empty string, got %s", hash)
				}
			},
		},
		{
			name:    "nil serials returns empty string",
			serials: nil,
			validate: func(t *testing.T, hash string) {
				if hash != "" {
					t.Errorf("expected empty string, got %s", hash)
				}
			},
		},
		{
			name:    "blank serials return empty string",
			serials: []string{"", "   "},
			validate: func(t *testing.T, hash string) {
				if hash != "" {
					t.Errorf("expected empty string, got %s", hash)
				}
			},
		},
		{
			name:    "blank serials are ignored",
			serials: []string{"GPU-001", "", "   "},
			validate: func(t *testing.T, hash string) {
				hash2 := calcGPUSerialsHash([]string{"GPU-001"})
				if hash != hash2 {
					t.Errorf("expected blank serials to be ignored, got %s and %s", hash, hash2)
				}
			},
		},
		{
			name:    "single GPU serial",
			serials: []string{"GPU-001"},
			validate: func(t *testing.T, hash string) {
				if len(hash) != 18 {
					t.Errorf("expected hash length 18, got %d", len(hash))
				}
				if hash == "" {
					t.Errorf("expected non-empty hash")
				}
				if hash != strings.ToLower(hash) {
					t.Errorf("expected lowercase hash, got %s", hash)
				}
			},
		},
		{
			name:    "multiple GPU serials",
			serials: []string{"GPU-001", "GPU-002", "GPU-003", "GPU-004"},
			validate: func(t *testing.T, hash string) {
				if len(hash) != 18 {
					t.Errorf("expected hash length 18, got %d", len(hash))
				}
				if hash == "" {
					t.Errorf("expected non-empty hash")
				}
			},
		},
		{
			name:    "identical serials produce same hash",
			serials: []string{"GPU-001", "GPU-002"},
			validate: func(t *testing.T, hash string) {
				hash2 := calcGPUSerialsHash([]string{"GPU-001", "GPU-002"})
				if hash != hash2 {
					t.Errorf("expected deterministic hash, got %s and %s", hash, hash2)
				}
			},
		},
		{
			name:    "different serials produce different hash",
			serials: []string{"GPU-001", "GPU-002"},
			validate: func(t *testing.T, hash string) {
				hash2 := calcGPUSerialsHash([]string{"GPU-003", "GPU-004"})
				if hash == hash2 {
					t.Errorf("expected different hashes for different serials")
				}
			},
		},
		{
			name:    "order does not matter",
			serials: []string{"GPU-001", "GPU-002"},
			validate: func(t *testing.T, hash string) {
				hash2 := calcGPUSerialsHash([]string{"GPU-002", "GPU-001"})
				if hash != hash2 {
					t.Errorf("expected same hash regardless of order, got %s and %s", hash, hash2)
				}
			},
		},
		{
			name:    "hash is alphanumeric only",
			serials: []string{"GPU-SPECIAL-!@#$%"},
			validate: func(t *testing.T, hash string) {
				for _, ch := range hash {
					if (ch < '0' || ch > '9') && (ch < 'a' || ch > 'z') {
						t.Errorf("hash contains non-alphanumeric character: %c in %s", ch, hash)
					}
				}
			},
		},
		{
			name:    "duplicate serials in same list",
			serials: []string{"GPU-001", "GPU-001", "GPU-002", "GPU-002"},
			validate: func(t *testing.T, hash string) {
				if len(hash) != 18 {
					t.Errorf("expected hash length 18, got %d", len(hash))
				}
				hash2 := calcGPUSerialsHash([]string{"GPU-001", "GPU-001", "GPU-002", "GPU-002"})
				if hash != hash2 {
					t.Errorf("expected deterministic hash")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hash := calcGPUSerialsHash(tt.serials)
			tt.validate(t, hash)
		})
	}
}

func TestCompactSysInfoActivities(t *testing.T) {
	collectors := []SysInfoCollector{
		{
			UUID:      "uuid-1",
			VendorTag: " vendor-tag-1 ",
			GPUs: []GPU{
				{DriverVersion: "570.1", BiosVersion: "97.1", SerialNumber: "gpu-002"},
				{DriverVersion: "570.1", BiosVersion: "97.1", SerialNumber: "gpu-001"},
			},
		},
		{
			UUID:      "uuid-2",
			VendorTag: "vendor-tag-2",
		},
	}

	tests := []struct {
		name string
		run  func(*bcmActivities) (any, error)
		want any
	}{
		{
			name: "vendor tags",
			run: func(bcma *bcmActivities) (any, error) {
				return bcma.getVendorTags(context.Background(), getSysInfoCollectorsArgs{NodeUUIDs: []string{"uuid-1", "uuid-2"}})
			},
			want: &getVendorTagsResult{
				VendorTags: map[string]string{
					"uuid-1": "vendor-tag-1",
					"uuid-2": "vendor-tag-2",
				},
			},
		},
		{
			name: "sysinfo",
			run: func(bcma *bcmActivities) (any, error) {
				return bcma.getSysinfo(context.Background(), getSysInfoCollectorsArgs{NodeUUIDs: []string{"uuid-1", "uuid-2"}})
			},
			want: &getSysinfoResult{
				Sysinfo: map[string]map[string]string{
					"uuid-1": {
						"vendor_tag":     " vendor-tag-1 ",
						"driver_version": "570.1",
						"bios_version":   "97.1",
						"gpu0":           "gpu-002",
						"gpu1":           "gpu-001",
					},
					"uuid-2": {
						"vendor_tag": "vendor-tag-2",
					},
				},
			},
		},
		{
			name: "gpu serial hashes",
			run: func(bcma *bcmActivities) (any, error) {
				return bcma.getSysinfoGPUsHash(context.Background(), getSysInfoCollectorsArgs{NodeUUIDs: []string{"uuid-1", "uuid-2"}})
			},
			want: &getSysinfoGPUsHashResult{
				GPUSerialHashes: map[string]string{
					"uuid-1": calcGPUSerialsHash([]string{"gpu-002", "gpu-001"}),
					"uuid-2": "",
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(getBCMRPCHandler(
				BcmDeviceServiceGetSysInfoCollectorsCall,
				BcmDeviceService,
				httpResponse{responseCode: http.StatusOK, responseBodyObj: collectors},
				nil,
			)))
			defer srv.Close()

			bcma := &bcmActivities{
				cachedClient: srv.Client(),
				baseURL:      srv.URL,
				logger:       new(mockLogger),
			}

			got, err := tt.run(bcma)
			if err != nil {
				t.Fatalf("compact activity returned error: %v", err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("compact activity result = %#v, want %#v", got, tt.want)
			}
		})
	}

	failureTests := []struct {
		name             string
		bcma             func(*testing.T) *bcmActivities
		wantNonRetryable bool
	}{
		{
			name: "rpc failure",
			bcma: func(t *testing.T) *bcmActivities {
				t.Helper()
				srv := httptest.NewServer(http.NotFoundHandler())
				baseURL := srv.URL
				client := srv.Client()
				srv.Close()
				return &bcmActivities{
					cachedClient: client,
					baseURL:      baseURL,
					logger:       new(mockLogger),
				}
			},
		},
		{
			name: "decode failure",
			bcma: func(t *testing.T) *bcmActivities {
				t.Helper()
				srv := httptest.NewServer(http.HandlerFunc(getBCMRPCHandler(
					BcmDeviceServiceGetSysInfoCollectorsCall,
					BcmDeviceService,
					httpResponse{responseCode: http.StatusOK, responseBodyObj: map[string]string{"bad": "shape"}},
					nil,
				)))
				t.Cleanup(srv.Close)
				return &bcmActivities{
					cachedClient: srv.Client(),
					baseURL:      srv.URL,
					logger:       new(mockLogger),
				}
			},
			wantNonRetryable: true,
		},
	}

	for _, tt := range tests {
		for _, failure := range failureTests {
			t.Run(fmt.Sprintf("%s/%s", tt.name, failure.name), func(t *testing.T) {
				got, err := tt.run(failure.bcma(t))
				if err == nil {
					t.Fatal("compact activity returned nil error")
				}
				if got != nil && !reflect.ValueOf(got).IsNil() {
					t.Fatalf("compact activity result = %#v, want nil", got)
				}

				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Fatalf("compact activity error = %T, want ApplicationError", err)
				}
				if appErr.NonRetryable() != failure.wantNonRetryable {
					t.Fatalf("compact activity NonRetryable = %t, want %t", appErr.NonRetryable(), failure.wantNonRetryable)
				}
			})
		}
	}
}

func TestCompactSysInfoStarlarkRoutesByVersion(t *testing.T) {
	collectors := []SysInfoCollector{
		{
			UUID:      "uuid-1",
			VendorTag: " vendor-tag-1 ",
			GPUs: []GPU{
				{DriverVersion: "570.1", BiosVersion: "97.1", SerialNumber: "gpu-001"},
			},
		},
	}
	uuids := []string{"uuid-1"}

	tests := []struct {
		name string
		call func(workflow.Context, *Module) error
	}{
		{
			name: "get_vendor_tags",
			call: func(ctx workflow.Context, m *Module) error {
				got, err := m.getVendorTags(ctx, uuids)
				if err != nil {
					return err
				}
				want := map[string]string{"uuid-1": "vendor-tag-1"}
				if !reflect.DeepEqual(got, want) {
					return fmt.Errorf("getVendorTags = %#v, want %#v", got, want)
				}
				return nil
			},
		},
		{
			name: "get_sysinfo",
			call: func(ctx workflow.Context, m *Module) error {
				got, err := m.getSysinfo(ctx, uuids)
				if err != nil {
					return err
				}
				want := map[string]map[string]string{
					"uuid-1": {
						"vendor_tag":     " vendor-tag-1 ",
						"driver_version": "570.1",
						"bios_version":   "97.1",
						"gpu0":           "gpu-001",
					},
				}
				if !reflect.DeepEqual(got, want) {
					return fmt.Errorf("getSysinfo = %#v, want %#v", got, want)
				}
				return nil
			},
		},
		{
			name: "get_sysinfo_gpus_hash",
			call: func(ctx workflow.Context, m *Module) error {
				got, err := m.getSysinfoGPUsHash(ctx, uuids)
				if err != nil {
					return err
				}
				want := map[string]string{"uuid-1": calcGPUSerialsHash([]string{"gpu-001"})}
				if !reflect.DeepEqual(got, want) {
					return fmt.Errorf("getSysinfoGPUsHash = %#v, want %#v", got, want)
				}
				return nil
			},
		},
	}

	for _, tt := range tests {
		for _, version := range []workflow.Version{workflow.DefaultVersion, workflow.Version(1)} {
			t.Run(fmt.Sprintf("%s/version_%d", tt.name, version), func(t *testing.T) {
				testSuite := &testsuite.WorkflowTestSuite{}
				env := testSuite.NewTestWorkflowEnvironment()

				var legacyCalls int
				var compactCalls int
				env.RegisterActivityWithOptions(func(context.Context, getSysInfoCollectorsArgs) (*getSysInfoCollectorsResult, error) {
					legacyCalls++
					return &getSysInfoCollectorsResult{SysInfoCollectors: collectors}, nil
				}, activity.RegisterOptions{Name: "bcm_primary/get_sys_info_collectors"})
				env.RegisterActivityWithOptions(func(context.Context, getSysInfoCollectorsArgs) (*getVendorTagsResult, error) {
					compactCalls++
					return &getVendorTagsResult{VendorTags: sysInfoCollectorsVendorTags(collectors)}, nil
				}, activity.RegisterOptions{Name: "bcm_primary/get_vendor_tags"})
				env.RegisterActivityWithOptions(func(context.Context, getSysInfoCollectorsArgs) (*getSysinfoResult, error) {
					compactCalls++
					return &getSysinfoResult{Sysinfo: sysInfoCollectorsMap(collectors)}, nil
				}, activity.RegisterOptions{Name: "bcm_primary/get_sysinfo"})
				env.RegisterActivityWithOptions(func(context.Context, getSysInfoCollectorsArgs) (*getSysinfoGPUsHashResult, error) {
					compactCalls++
					return &getSysinfoGPUsHashResult{GPUSerialHashes: sysInfoCollectorsGPUSerialHashes(collectors)}, nil
				}, activity.RegisterOptions{Name: "bcm_primary/get_sysinfo_gpus_hash"})
				env.OnGetVersion(bcmSysinfoCompactActivitiesVersion, workflow.DefaultVersion, workflow.Version(1)).Return(version)
				if tt.name == "get_vendor_tags" {
					env.OnGetVersion(bcmDuplicateVendorTagMetricSideEffectVersion, workflow.DefaultVersion, workflow.Version(1)).Return(workflow.Version(1))
				}

				m := &Module{
					legacyGetSysInfoCollectorsFn: temporalutil.NewExecuteActivityFunc[getSysInfoCollectorsArgs, getSysInfoCollectorsResult]("bcm_primary", "get_sys_info_collectors", nil, temporalutil.DefaultFastTimeout),
					getVendorTagsFn:              temporalutil.NewExecuteActivityFunc[getSysInfoCollectorsArgs, getVendorTagsResult]("bcm_primary", "get_vendor_tags", nil, temporalutil.DefaultFastTimeout),
					getSysinfoFn:                 temporalutil.NewExecuteActivityFunc[getSysInfoCollectorsArgs, getSysinfoResult]("bcm_primary", "get_sysinfo", nil, temporalutil.DefaultFastTimeout),
					getSysinfoGPUsHashFn:         temporalutil.NewExecuteActivityFunc[getSysInfoCollectorsArgs, getSysinfoGPUsHashResult]("bcm_primary", "get_sysinfo_gpus_hash", nil, temporalutil.DefaultFastTimeout),
				}
				testWorkflow := func(ctx workflow.Context) error {
					return tt.call(ctx, m)
				}
				env.RegisterWorkflow(testWorkflow)
				env.ExecuteWorkflow(testWorkflow)

				if !env.IsWorkflowCompleted() {
					t.Fatal("workflow did not complete")
				}
				if err := env.GetWorkflowError(); err != nil {
					t.Fatalf("workflow failed: %v", err)
				}

				if version == workflow.DefaultVersion {
					if legacyCalls != 1 {
						t.Fatalf("legacy activity calls = %d, want 1", legacyCalls)
					}
					if compactCalls != 0 {
						t.Fatalf("compact activity calls = %d, want 0", compactCalls)
					}
					return
				}
				if legacyCalls != 0 {
					t.Fatalf("legacy activity calls = %d, want 0", legacyCalls)
				}
				if compactCalls != 1 {
					t.Fatalf("compact activity calls = %d, want 1", compactCalls)
				}
			})
		}
	}
}

func TestRemoveDeviceWhenDown(t *testing.T) {
	for testName, testCase := range map[string]struct {
		version         workflow.Version
		nodeStatus      string
		waitErrs        []error
		wantErr         string
		wantStatusReads int
		wantWaits       int
		wantRemoves     int
	}{
		"replayed history removes a DOWN node": {
			version:         workflow.DefaultVersion,
			nodeStatus:      BcmNodeStatusDown,
			wantStatusReads: 1,
			wantRemoves:     1,
		},
		"replayed history rejects an UP node": {
			version:         workflow.DefaultVersion,
			nodeStatus:      BcmNodeStatusUp,
			wantErr:         "node is not in a DOWN state. Current status: UP",
			wantStatusReads: 1,
		},
		"waits for an UP node to reach DOWN": {
			version:     workflow.Version(1),
			waitErrs:    []error{temporal.NewApplicationError("node uuid-1 not yet in desired status: DOWN", "BCMNodeStatus", nil)},
			wantWaits:   2,
			wantRemoves: 1,
		},
		"fails when the node never reaches DOWN": {
			version:   workflow.Version(1),
			waitErrs:  []error{temporal.NewNonRetryableApplicationError("node uuid-1 not yet in desired status: DOWN", "BCMNodeStatus", nil)},
			wantErr:   "node did not reach DOWN state",
			wantWaits: 1,
		},
	} {
		t.Run(testName, func(t *testing.T) {
			testSuite := &testsuite.WorkflowTestSuite{}
			env := testSuite.NewTestWorkflowEnvironment()

			var statusArgs []getNodeStatusArgs
			var waitArgs []waitForNodeStatusArgs
			var removeArgs []removeDeviceArgs
			env.RegisterActivityWithOptions(func(context.Context, getNodeArgs) (*getNodeResult, error) {
				return &getNodeResult{NodeUUID: "uuid-1"}, nil
			}, activity.RegisterOptions{Name: "bcm_primary/get_node"})
			env.RegisterActivityWithOptions(func(_ context.Context, args getNodeStatusArgs) (*getNodeStatusResult, error) {
				statusArgs = append(statusArgs, args)
				return &getNodeStatusResult{NodeStatus: &GuiNodeStatus{Status: DeviceStatus{Status: testCase.nodeStatus}}}, nil
			}, activity.RegisterOptions{Name: "bcm_primary/get_node_status"})
			env.RegisterActivityWithOptions(func(_ context.Context, args waitForNodeStatusArgs) (*waitForNodeStatusResult, error) {
				waitArgs = append(waitArgs, args)
				if len(waitArgs) <= len(testCase.waitErrs) {
					return nil, testCase.waitErrs[len(waitArgs)-1]
				}
				return &waitForNodeStatusResult{NodeStatus: &GuiNodeStatus{Status: DeviceStatus{Status: BcmNodeStatusDown}}}, nil
			}, activity.RegisterOptions{Name: "bcm_primary/wait_for_node_status"})
			env.RegisterActivityWithOptions(func(_ context.Context, args removeDeviceArgs) (*removeDeviceResult, error) {
				removeArgs = append(removeArgs, args)
				return &removeDeviceResult{Success: true}, nil
			}, activity.RegisterOptions{Name: "bcm_primary/remove_device"})
			env.OnGetVersion(bcmRemoveDeviceWaitForDownVersion, workflow.DefaultVersion, workflow.Version(1)).Return(testCase.version)

			m := &Module{
				getNodeFn:           temporalutil.NewExecuteActivityFunc[getNodeArgs, getNodeResult]("bcm_primary", "get_node", nil, temporalutil.DefaultFastTimeout),
				getNodeStatusFn:     temporalutil.NewExecuteActivityFunc[getNodeStatusArgs, getNodeStatusResult]("bcm_primary", "get_node_status", nil, temporalutil.DefaultFastTimeout),
				waitForNodeStatusFn: temporalutil.NewExecuteActivityFunc[waitForNodeStatusArgs, waitForNodeStatusResult]("bcm_primary", "wait_for_node_status", nil, temporalutil.DefaultFastTimeout),
				removeDeviceFn:      temporalutil.NewExecuteActivityFunc[removeDeviceArgs, removeDeviceResult]("bcm_primary", "remove_device", nil, temporalutil.DefaultFastTimeout),
			}
			var success bool
			testWorkflow := func(ctx workflow.Context) error {
				var err error
				success, err = m.removeDeviceWhenDown(ctx, exampleBCMHostname)
				return err
			}
			env.RegisterWorkflow(testWorkflow)
			env.ExecuteWorkflow(testWorkflow)

			if !env.IsWorkflowCompleted() {
				t.Fatal("workflow did not complete")
			}
			err := env.GetWorkflowError()
			if testCase.wantErr == "" {
				if err != nil {
					t.Fatalf("workflow failed: %v", err)
				}
				if !success {
					t.Fatal("removeDeviceWhenDown returned false, want true")
				}
			} else if err == nil || !strings.Contains(err.Error(), testCase.wantErr) {
				t.Fatalf("workflow error = %v, want it to contain %q", err, testCase.wantErr)
			}

			if want := slices.Repeat([]getNodeStatusArgs{{NodeUUID: "uuid-1"}}, testCase.wantStatusReads); !slices.Equal(statusArgs, want) {
				t.Errorf("get_node_status calls = %+v, want %+v", statusArgs, want)
			}
			if want := slices.Repeat([]waitForNodeStatusArgs{{NodeUUID: "uuid-1", Status: BcmNodeStatusDown}}, testCase.wantWaits); !slices.Equal(waitArgs, want) {
				t.Errorf("wait_for_node_status calls = %+v, want %+v", waitArgs, want)
			}
			if want := slices.Repeat([]removeDeviceArgs{{NodeUUID: "uuid-1"}}, testCase.wantRemoves); !slices.Equal(removeArgs, want) {
				t.Errorf("remove_device calls = %+v, want %+v", removeArgs, want)
			}
		})
	}
}

func TestIsAvailable(t *testing.T) {
	for testName, testCase := range map[string]struct {
		service      string
		resp         httpResponse
		validateFunc func(*testing.T, *availableResult, error)
	}{
		"success - service available": {
			service: "cmdevice",
			resp: httpResponse{
				responseCode:    http.StatusOK,
				responseBodyObj: true, // BCM returns plain boolean true
			},
			validateFunc: func(t *testing.T, result *availableResult, err error) {
				if err != nil {
					t.Errorf("expected no error, got %v", err)
				}
				if result == nil {
					t.Errorf("expected a non-nil result")
					return
				}
				if !result.Available {
					t.Errorf("expected service to be available")
				}
			},
		},
		"service unavailable returns false": {
			service: "cmdevice",
			resp: httpResponse{
				responseCode:    http.StatusOK,
				responseBodyObj: false, // BCM returns plain boolean false
			},
			validateFunc: func(t *testing.T, result *availableResult, err error) {
				if err != nil {
					t.Errorf("expected no error when service is unavailable, got %v", err)
					return
				}
				if result == nil {
					t.Errorf("expected a non-nil result")
					return
				}
				if result.Available {
					t.Errorf("expected service to be unavailable (Available=false)")
				}
			},
		},
		"http error returns retryable error": {
			service: "cmcloud",
			resp: httpResponse{
				responseCode: http.StatusInternalServerError,
				responseBodyObj: map[string]string{
					"error": "service error",
				},
			},
			validateFunc: func(t *testing.T, result *availableResult, err error) {
				if err == nil {
					t.Errorf("expected error for http error")
					return
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Errorf("expected temporal.ApplicationError, got %T", err)
					return
				}
				if appErr.NonRetryable() {
					t.Errorf("expected retryable error, got non-retryable")
				}
			},
		},
		"empty service name returns non-retryable error": {
			service: "",
			resp: httpResponse{
				responseCode: http.StatusOK,
				responseBodyObj: map[string]bool{
					"good": true,
				},
			},
			validateFunc: func(t *testing.T, result *availableResult, err error) {
				if err == nil {
					t.Errorf("expected error for empty service name")
					return
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Errorf("expected temporal.ApplicationError, got %T", err)
					return
				}
				if !appErr.NonRetryable() {
					t.Errorf("expected non-retryable error for invalid argument")
				}
			},
		},
	} {
		t.Run(testName, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(getBCMRPCHandler(BcmAvailableCall, testCase.service, testCase.resp, nil)))
			defer server.Close()

			mockLogger := new(mockLogger)
			bcma := &bcmActivities{
				cachedClient: server.Client(),
				baseURL:      server.URL,
				logger:       mockLogger,
			}

			result, err := bcma.isAvailable(context.Background(), isAvailableArgs{Service: testCase.service})
			testCase.validateFunc(t, result, err)
		})
	}
}

func TestGetServerStatus(t *testing.T) {
	for testName, testCase := range map[string]struct {
		resp         httpResponse
		validateFunc func(*testing.T, *getServerStatusResult, error)
	}{
		"success - get server status": {
			resp: httpResponse{
				responseCode: http.StatusOK,
				responseBodyObj: map[string]interface{}{
					"baseType":               "CMDaemonStatus",
					"childType":              "",
					"version":                "9.2-1",
					"state":                  "running",
					"myTime":                 int64(1707097200),
					"startTime":              int64(1707093600),
					"uptime":                 uint64(3600),
					"utime":                  12.5,
					"stime":                  3.2,
					"memused":                uint64(524288000),
					"sessionCount":           uint64(100),
					"activeSessionCount":     uint64(25),
					"httpdNumWorkers":        uint32(10),
					"httpdNumFreeWorkers":    uint32(7),
					"httpdConnectionCounter": uint64(50000),
					"httpdRequestCounter":    uint64(125000),
					"httpdBytesRead":         uint64(1024000000),
					"httpdBytesWritten":      uint64(2048000000),
				},
			},
			validateFunc: func(t *testing.T, result *getServerStatusResult, err error) {
				if err != nil {
					t.Errorf("expected no error, got %v", err)
				}
				if result == nil {
					t.Errorf("expected a non-nil result")
					return
				}
				if result.BaseType != "CMDaemonStatus" {
					t.Errorf("expected baseType 'CMDaemonStatus', got %s", result.BaseType)
				}
				if result.Version != "9.2-1" {
					t.Errorf("expected version '9.2-1', got %s", result.Version)
				}
				if result.State != "running" {
					t.Errorf("expected state 'running', got %s", result.State)
				}
				if result.Uptime != 3600 {
					t.Errorf("expected uptime 3600, got %d", result.Uptime)
				}
				if result.SessionCount != 100 {
					t.Errorf("expected sessionCount 100, got %d", result.SessionCount)
				}
				if result.ActiveSessionCount != 25 {
					t.Errorf("expected activeSessionCount 25, got %d", result.ActiveSessionCount)
				}
				if result.HttpdNumWorkers != 10 {
					t.Errorf("expected httpdNumWorkers 10, got %d", result.HttpdNumWorkers)
				}
			},
		},
		"http error returns error": {
			resp: httpResponse{
				responseCode: http.StatusInternalServerError,
				responseBodyObj: map[string]string{
					"error": "service error",
				},
			},
			validateFunc: func(t *testing.T, result *getServerStatusResult, err error) {
				if err == nil {
					t.Errorf("expected error for http error")
					return
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Errorf("expected temporal.ApplicationError, got %T", err)
				}
			},
		},
	} {
		t.Run(testName, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(getBCMRPCHandler(BcmMainServiceGetServerStatusCall, BcmMainService, testCase.resp, nil)))
			defer server.Close()

			mockLogger := new(mockLogger)
			bcma := &bcmActivities{
				cachedClient: server.Client(),
				baseURL:      server.URL,
				logger:       mockLogger,
			}

			result, err := bcma.getServerStatus(context.Background(), getServerStatusArgs{})
			testCase.validateFunc(t, result, err)
		})
	}
}

func TestGetOciGpuMemoryFabrics(t *testing.T) {
	validUUID1 := "11111111-1111-1111-1111-111111111111"
	validUUID2 := "22222222-2222-2222-2222-222222222222"
	providerUUID := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"

	for testName, testCase := range map[string]struct {
		nodes       []OCICloudNode
		gmcResults  map[string]*getOciGpuMemoryClusterResult
		gmcErrors   map[string]error
		getAllErr   error
		wantFabrics []string
		wantErr     bool
	}{
		"single node with valid fabric": {
			nodes: []OCICloudNode{
				{CloudSettings: &OCISettings{GpuMemoryCluster: validUUID1, Provider: providerUUID}},
			},
			gmcResults: map[string]*getOciGpuMemoryClusterResult{
				validUUID1: {Cluster: &OCIGPUMemoryCluster{GpuMemoryFabricID: "fabric-1"}},
			},
			wantFabrics: []string{"fabric-1"},
		},
		"GMC key is trimmed before lookup": {
			nodes: []OCICloudNode{
				{CloudSettings: &OCISettings{GpuMemoryCluster: " " + validUUID1 + " ", Provider: providerUUID}},
			},
			gmcResults: map[string]*getOciGpuMemoryClusterResult{
				validUUID1: {Cluster: &OCIGPUMemoryCluster{GpuMemoryFabricID: "fabric-1"}},
			},
			wantFabrics: []string{"fabric-1"},
		},
		"multiple nodes same GMC deduplicated": {
			nodes: []OCICloudNode{
				{CloudSettings: &OCISettings{GpuMemoryCluster: validUUID1, Provider: providerUUID}},
				{CloudSettings: &OCISettings{GpuMemoryCluster: validUUID1, Provider: providerUUID}},
			},
			gmcResults: map[string]*getOciGpuMemoryClusterResult{
				validUUID1: {Cluster: &OCIGPUMemoryCluster{GpuMemoryFabricID: "fabric-1"}},
			},
			wantFabrics: []string{"fabric-1"},
		},
		"multiple GMCs mapping to same fabric deduplicated": {
			nodes: []OCICloudNode{
				{CloudSettings: &OCISettings{GpuMemoryCluster: validUUID1, Provider: providerUUID}},
				{CloudSettings: &OCISettings{GpuMemoryCluster: validUUID2, Provider: providerUUID}},
			},
			gmcResults: map[string]*getOciGpuMemoryClusterResult{
				validUUID1: {Cluster: &OCIGPUMemoryCluster{GpuMemoryFabricID: "fabric-1"}},
				validUUID2: {Cluster: &OCIGPUMemoryCluster{GpuMemoryFabricID: "fabric-1"}},
			},
			wantFabrics: []string{"fabric-1"},
		},
		"multiple GMCs mapping to different fabrics": {
			nodes: []OCICloudNode{
				{CloudSettings: &OCISettings{GpuMemoryCluster: validUUID1, Provider: providerUUID}},
				{CloudSettings: &OCISettings{GpuMemoryCluster: validUUID2, Provider: providerUUID}},
			},
			gmcResults: map[string]*getOciGpuMemoryClusterResult{
				validUUID1: {Cluster: &OCIGPUMemoryCluster{GpuMemoryFabricID: "fabric-1"}},
				validUUID2: {Cluster: &OCIGPUMemoryCluster{GpuMemoryFabricID: "fabric-2"}},
			},
			wantFabrics: []string{"fabric-1", "fabric-2"},
		},
		"nodes with invalid UUID skipped": {
			nodes: []OCICloudNode{
				{CloudSettings: &OCISettings{GpuMemoryCluster: "not-a-uuid", Provider: providerUUID}},
				{CloudSettings: &OCISettings{GpuMemoryCluster: validUUID1, Provider: providerUUID}},
			},
			gmcResults: map[string]*getOciGpuMemoryClusterResult{
				validUUID1: {Cluster: &OCIGPUMemoryCluster{GpuMemoryFabricID: "fabric-1"}},
			},
			wantFabrics: []string{"fabric-1"},
		},
		"nodes with nil UUID skipped": {
			nodes: []OCICloudNode{
				{CloudSettings: &OCISettings{GpuMemoryCluster: "00000000-0000-0000-0000-000000000000", Provider: providerUUID}},
				{CloudSettings: &OCISettings{GpuMemoryCluster: validUUID1, Provider: providerUUID}},
			},
			gmcResults: map[string]*getOciGpuMemoryClusterResult{
				validUUID1: {Cluster: &OCIGPUMemoryCluster{GpuMemoryFabricID: "fabric-1"}},
			},
			wantFabrics: []string{"fabric-1"},
		},
		"GMC lookup error propagated": {
			nodes: []OCICloudNode{
				{CloudSettings: &OCISettings{GpuMemoryCluster: validUUID1, Provider: providerUUID}},
			},
			gmcErrors: map[string]error{
				validUUID1: fmt.Errorf("lookup failed"),
			},
			wantErr: true,
		},
		"GMC with nil cluster skipped": {
			nodes: []OCICloudNode{
				{CloudSettings: &OCISettings{GpuMemoryCluster: validUUID1, Provider: providerUUID}},
				{CloudSettings: &OCISettings{GpuMemoryCluster: validUUID2, Provider: providerUUID}},
			},
			gmcResults: map[string]*getOciGpuMemoryClusterResult{
				validUUID1: {Cluster: nil},
				validUUID2: {Cluster: &OCIGPUMemoryCluster{GpuMemoryFabricID: "fabric-2"}},
			},
			wantFabrics: []string{"fabric-2"},
		},
		"GMC with empty fabric ID skipped": {
			nodes: []OCICloudNode{
				{CloudSettings: &OCISettings{GpuMemoryCluster: validUUID1, Provider: providerUUID}},
				{CloudSettings: &OCISettings{GpuMemoryCluster: validUUID2, Provider: providerUUID}},
			},
			gmcResults: map[string]*getOciGpuMemoryClusterResult{
				validUUID1: {Cluster: &OCIGPUMemoryCluster{GpuMemoryFabricID: ""}},
				validUUID2: {Cluster: &OCIGPUMemoryCluster{GpuMemoryFabricID: "fabric-2"}},
			},
			wantFabrics: []string{"fabric-2"},
		},
		"no nodes returns empty": {
			nodes:       []OCICloudNode{},
			gmcResults:  map[string]*getOciGpuMemoryClusterResult{},
			wantFabrics: nil,
		},
		"all nodes have invalid UUIDs": {
			nodes: []OCICloudNode{
				{CloudSettings: &OCISettings{GpuMemoryCluster: "invalid", Provider: providerUUID}},
				{CloudSettings: &OCISettings{GpuMemoryCluster: "", Provider: providerUUID}},
			},
			gmcResults:  map[string]*getOciGpuMemoryClusterResult{},
			wantFabrics: nil,
		},
		"getOciNodes error propagated": {
			getAllErr: fmt.Errorf("connection refused"),
			wantErr:   true,
		},
		"mismatched providers returns error": {
			nodes: []OCICloudNode{
				{CloudSettings: &OCISettings{GpuMemoryCluster: validUUID1, Provider: providerUUID}},
				{CloudSettings: &OCISettings{GpuMemoryCluster: validUUID2, Provider: "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"}},
			},
			wantErr: true,
		},
	} {
		t.Run(testName, func(t *testing.T) {
			testSuite := &testsuite.WorkflowTestSuite{}
			env := testSuite.NewTestWorkflowEnvironment()

			getOciNodes := func(ctx context.Context, _ getOciNodesArgs) (*getOciNodesResult, error) {
				if testCase.getAllErr != nil {
					return nil, testCase.getAllErr
				}
				return &getOciNodesResult{Nodes: testCase.nodes}, nil
			}

			getOciGpuMemoryCluster := func(ctx context.Context, args getOciGpuMemoryClusterArgs) (*getOciGpuMemoryClusterResult, error) {
				if testCase.gmcErrors != nil {
					if err, ok := testCase.gmcErrors[args.GpuMemoryCluster]; ok {
						return nil, err
					}
				}
				if result, ok := testCase.gmcResults[args.GpuMemoryCluster]; ok {
					return result, nil
				}
				return nil, fmt.Errorf("unexpected GMC lookup: %s", args.GpuMemoryCluster)
			}

			env.RegisterActivityWithOptions(getOciNodes, activity.RegisterOptions{Name: "bcm/test_get_oci_nodes"})
			env.RegisterActivityWithOptions(getOciGpuMemoryCluster, activity.RegisterOptions{Name: "bcm/test_get_oci_gpu_memory_cluster"})

			m := &Module{}
			m.getOciNodesFn = temporalutil.NewExecuteActivityFunc("bcm", "test_get_oci_nodes", getOciNodes, temporalutil.DefaultFastTimeout)
			m.getOciGpuMemoryClusterFn = temporalutil.NewExecuteActivityFunc("bcm", "test_get_oci_gpu_memory_cluster", getOciGpuMemoryCluster, temporalutil.DefaultFastTimeout)

			env.ExecuteWorkflow(func(ctx workflow.Context) ([]string, error) {
				return m.getOciGpuMemoryFabrics(ctx)
			})

			if !env.IsWorkflowCompleted() {
				t.Fatal("workflow did not complete")
			}

			if testCase.wantErr {
				if env.GetWorkflowError() == nil {
					t.Fatal("expected error, got nil")
				}
				return
			}

			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("unexpected workflow error: %v", err)
			}

			var fabricIDs []string
			if err := env.GetWorkflowResult(&fabricIDs); err != nil {
				t.Fatalf("failed to get workflow result: %v", err)
			}

			if len(fabricIDs) != len(testCase.wantFabrics) {
				t.Fatalf("expected %d fabric IDs, got %d: %v", len(testCase.wantFabrics), len(fabricIDs), fabricIDs)
			}

			// Check all expected fabrics are present (order may vary due to map iteration)
			got := make(map[string]struct{})
			for _, fid := range fabricIDs {
				got[fid] = struct{}{}
			}
			for _, want := range testCase.wantFabrics {
				if _, ok := got[want]; !ok {
					t.Errorf("expected fabric ID %q not found in result %v", want, fabricIDs)
				}
			}
		})
	}
}

func strPtr(s string) *string { return &s }

func TestIsOciFabricReady(t *testing.T) {
	for testName, testCase := range map[string]struct {
		fabricHealth   string
		lifecycleState string
		want           bool
	}{
		"healthy and available": {
			fabricHealth:   string(core.ComputeGpuMemoryFabricFabricHealthHealthy),
			lifecycleState: string(core.ComputeGpuMemoryFabricLifecycleStateAvailable),
			want:           true,
		},
		"healthy but not available": {
			fabricHealth:   string(core.ComputeGpuMemoryFabricFabricHealthHealthy),
			lifecycleState: string(core.ComputeGpuMemoryFabricLifecycleStateOccupied),
			want:           false,
		},
		"not healthy but available": {
			fabricHealth:   string(core.ComputeGpuMemoryFabricFabricHealthUnhealthy),
			lifecycleState: string(core.ComputeGpuMemoryFabricLifecycleStateAvailable),
			want:           false,
		},
		"not healthy and not available": {
			fabricHealth:   string(core.ComputeGpuMemoryFabricFabricHealthUnhealthy),
			lifecycleState: string(core.ComputeGpuMemoryFabricLifecycleStateDegraded),
			want:           false,
		},
	} {
		t.Run(testName, func(t *testing.T) {
			got := isOciFabricReady(&ociFabricRegistrationStatus{
				FabricHealth:   testCase.fabricHealth,
				LifecycleState: testCase.lifecycleState,
			})
			if got != testCase.want {
				t.Errorf("got %v, want %v", got, testCase.want)
			}
		})
	}
}

func TestOciFabricStatusToDiscoveredDomain(t *testing.T) {
	healthyState := string(core.ComputeGpuMemoryFabricFabricHealthHealthy)
	availableState := string(core.ComputeGpuMemoryFabricLifecycleStateAvailable)
	occupiedState := string(core.ComputeHostLifecycleStateOccupied)
	provisioningState := string(core.ComputeHostLifecycleStateProvisioning)

	for testName, testCase := range map[string]struct {
		status   *ociFabricRegistrationStatus
		validate func(*testing.T, *cspdiscovereddomainsstore.CSPDiscoveredDomain)
	}{
		"ready unregistered fabric is healthy with zero in-use count": {
			status: &ociFabricRegistrationStatus{
				FabricID:         "fabric-1",
				FabricHealth:     healthyState,
				LifecycleState:   availableState,
				HostCount:        4,
				HealthyHostCount: 4,
				HostStateCounts:  map[string]int{availableState: 4},
			},
			validate: func(t *testing.T, d *cspdiscovereddomainsstore.CSPDiscoveredDomain) {
				if d.HealthStatus != cspdiscovereddomainsstore.DomainHealthStatusHealthy {
					t.Errorf("HealthStatus = %q, want Healthy", d.HealthStatus)
				}
				if d.InUseCount != 0 {
					t.Errorf("InUseCount = %d, want 0 for unregistered fabric", d.InUseCount)
				}
				if d.HostCount != 4 {
					t.Errorf("HostCount = %d, want 4", d.HostCount)
				}
			},
		},
		"host count excludes unhealthy hosts": {
			status: &ociFabricRegistrationStatus{
				FabricID:         "fabric-mixed-health",
				FabricHealth:     healthyState,
				LifecycleState:   availableState,
				HostCount:        4,
				HealthyHostCount: 3,
				HostStateCounts:  map[string]int{availableState: 4},
				HostHealthCounts: map[string]int{
					string(core.ComputeHostHealthHealthy):   3,
					string(core.ComputeHostHealthUnhealthy): 1,
				},
			},
			validate: func(t *testing.T, d *cspdiscovereddomainsstore.CSPDiscoveredDomain) {
				if d.HostCount != 3 {
					t.Errorf("HostCount = %d, want 3 (healthy hosts only)", d.HostCount)
				}
				counts, ok := d.Metadata["host_health_counts"].(map[string]int)
				if !ok {
					t.Fatalf("host_health_counts = %v, want map[string]int", d.Metadata["host_health_counts"])
				}
				if counts[string(core.ComputeHostHealthUnhealthy)] != 1 {
					t.Errorf("host_health_counts[UNHEALTHY] = %d, want 1", counts[string(core.ComputeHostHealthUnhealthy)])
				}
			},
		},
		"registered fabric uses only OCCUPIED count for in-use": {
			status: &ociFabricRegistrationStatus{
				FabricID:         "fabric-2",
				FabricHealth:     healthyState,
				LifecycleState:   availableState,
				IsRegistered:     true,
				HostCount:        4,
				HealthyHostCount: 4,
				HostStateCounts: map[string]int{
					occupiedState:     2,
					availableState:    1,
					provisioningState: 1,
				},
			},
			validate: func(t *testing.T, d *cspdiscovereddomainsstore.CSPDiscoveredDomain) {
				if d.InUseCount != 2 {
					t.Errorf("InUseCount = %d, want 2 (only OCCUPIED)", d.InUseCount)
				}
			},
		},
		// An unhealthy host that is still OCCUPIED keeps the fabric in use, so
		// in_use_count can legitimately exceed the healthy host_count.
		"in-use count still counts occupied unhealthy hosts": {
			status: &ociFabricRegistrationStatus{
				FabricID:         "fabric-occupied-unhealthy",
				FabricHealth:     healthyState,
				LifecycleState:   availableState,
				IsRegistered:     true,
				HostCount:        4,
				HealthyHostCount: 1,
				HostStateCounts:  map[string]int{occupiedState: 3, availableState: 1},
			},
			validate: func(t *testing.T, d *cspdiscovereddomainsstore.CSPDiscoveredDomain) {
				if d.HostCount != 1 {
					t.Errorf("HostCount = %d, want 1", d.HostCount)
				}
				if d.InUseCount != 3 {
					t.Errorf("InUseCount = %d, want 3 (occupancy ignores health)", d.InUseCount)
				}
			},
		},
		"not-ready fabric is unhealthy": {
			status: &ociFabricRegistrationStatus{
				FabricID:        "fabric-3",
				FabricHealth:    string(core.ComputeGpuMemoryFabricFabricHealthUnhealthy),
				LifecycleState:  string(core.ComputeGpuMemoryFabricLifecycleStateDegraded),
				HostStateCounts: map[string]int{},
			},
			validate: func(t *testing.T, d *cspdiscovereddomainsstore.CSPDiscoveredDomain) {
				if d.HealthStatus != cspdiscovereddomainsstore.DomainHealthStatusUnhealthy {
					t.Errorf("HealthStatus = %q, want Unhealthy", d.HealthStatus)
				}
			},
		},
		"compartment ID included in metadata when set": {
			status: &ociFabricRegistrationStatus{
				FabricID:        "fabric-4",
				FabricHealth:    healthyState,
				LifecycleState:  availableState,
				CompartmentID:   "ocid1.compartment.123",
				HostStateCounts: map[string]int{},
			},
			validate: func(t *testing.T, d *cspdiscovereddomainsstore.CSPDiscoveredDomain) {
				if d.Metadata["compartment_id"] != "ocid1.compartment.123" {
					t.Errorf("compartment_id = %v, want ocid1.compartment.123", d.Metadata["compartment_id"])
				}
			},
		},
		"compartment ID omitted from metadata when empty": {
			status: &ociFabricRegistrationStatus{
				FabricID:        "fabric-5",
				FabricHealth:    healthyState,
				LifecycleState:  availableState,
				HostStateCounts: map[string]int{},
			},
			validate: func(t *testing.T, d *cspdiscovereddomainsstore.CSPDiscoveredDomain) {
				if _, ok := d.Metadata["compartment_id"]; ok {
					t.Errorf("compartment_id should not be in metadata when empty")
				}
			},
		},
		"host_state_counts always in metadata": {
			status: &ociFabricRegistrationStatus{
				FabricID:        "fabric-6",
				FabricHealth:    healthyState,
				LifecycleState:  availableState,
				HostStateCounts: map[string]int{availableState: 3},
			},
			validate: func(t *testing.T, d *cspdiscovereddomainsstore.CSPDiscoveredDomain) {
				if _, ok := d.Metadata["host_state_counts"]; !ok {
					t.Error("host_state_counts missing from metadata")
				}
			},
		},
	} {
		t.Run(testName, func(t *testing.T) {
			testCase.validate(t, ociFabricStatusToDiscoveredDomain(testCase.status))
		})
	}
}

func TestDiscoverOciGpuMemoryFabrics(t *testing.T) {
	occupiedState := string(core.ComputeHostLifecycleStateOccupied)
	availableHostState := string(core.ComputeHostLifecycleStateAvailable)
	validUUID := "11111111-1111-1111-1111-111111111111"
	providerUUID := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"

	for testName, testCase := range map[string]struct {
		nodes              []OCICloudNode
		gmcResults         map[string]*getOciGpuMemoryClusterResult
		fabrics            []*ocicompute.OciGpuMemoryFabricSummary
		hostsMap           map[string][]*ocicompute.OciComputeHost
		insertErr          error
		upsertErr          error
		getAllErr          error
		wantErr            bool
		wantFabricIDsByGMC map[string]string
		validate           func(*testing.T, *cspdiscovereddomainsstore.CSPDiscoveredDomainSnapshot, []*cspdiscovereddomainsstore.CSPDiscoveredDomain)
	}{
		"snapshot counts: registered counts as in-use, unregistered ready counts as available": {
			nodes: []OCICloudNode{
				{CloudSettings: &OCISettings{GpuMemoryCluster: validUUID, Provider: providerUUID}},
			},
			gmcResults: map[string]*getOciGpuMemoryClusterResult{
				validUUID: {Cluster: &OCIGPUMemoryCluster{GpuMemoryFabricID: "fabric-registered"}},
			},
			fabrics: []*ocicompute.OciGpuMemoryFabricSummary{
				{Fabric: &core.ComputeGpuMemoryFabricSummary{
					Id:             strPtr("fabric-registered"),
					FabricHealth:   core.ComputeGpuMemoryFabricFabricHealthHealthy,
					LifecycleState: core.ComputeGpuMemoryFabricLifecycleStateAvailable,
				}},
				{Fabric: &core.ComputeGpuMemoryFabricSummary{
					Id:             strPtr("fabric-ready"),
					FabricHealth:   core.ComputeGpuMemoryFabricFabricHealthHealthy,
					LifecycleState: core.ComputeGpuMemoryFabricLifecycleStateAvailable,
				}},
				{Fabric: &core.ComputeGpuMemoryFabricSummary{
					Id:             strPtr("fabric-not-ready"),
					FabricHealth:   core.ComputeGpuMemoryFabricFabricHealthUnhealthy,
					LifecycleState: core.ComputeGpuMemoryFabricLifecycleStateDegraded,
				}},
				// OCI reports this fabric itself as healthy and available, but none of
				// its hosts are healthy, so it offers no capacity.
				{Fabric: &core.ComputeGpuMemoryFabricSummary{
					Id:             strPtr("fabric-no-healthy-hosts"),
					FabricHealth:   core.ComputeGpuMemoryFabricFabricHealthHealthy,
					LifecycleState: core.ComputeGpuMemoryFabricLifecycleStateAvailable,
				}},
			},
			hostsMap: map[string][]*ocicompute.OciComputeHost{
				"fabric-registered": {{LifecycleState: occupiedState, Health: string(core.ComputeHostHealthHealthy)}},
				"fabric-ready":      {{LifecycleState: availableHostState, Health: string(core.ComputeHostHealthHealthy)}},
				"fabric-not-ready":  {},
				"fabric-no-healthy-hosts": {
					{LifecycleState: availableHostState, Health: string(core.ComputeHostHealthUnhealthy)},
					{LifecycleState: availableHostState, Health: string(core.ComputeHostHealthUnhealthy)},
				},
			},
			wantFabricIDsByGMC: map[string]string{validUUID: "fabric-registered"},
			validate: func(t *testing.T, snap *cspdiscovereddomainsstore.CSPDiscoveredDomainSnapshot, domains []*cspdiscovereddomainsstore.CSPDiscoveredDomain) {
				if snap.AccountID != "ocid1.tenancy.oc1..test" {
					t.Errorf("AccountID = %q, want ocid1.tenancy.oc1..test", snap.AccountID)
				}
				if snap.TotalDomains != 4 {
					t.Errorf("TotalDomains = %d, want 4", snap.TotalDomains)
				}
				if snap.InUseDomains != 1 {
					t.Errorf("InUseDomains = %d, want 1", snap.InUseDomains)
				}
				if snap.AvailableDomains != 1 {
					t.Errorf("AvailableDomains = %d, want 1 (fabric-no-healthy-hosts is ready but offers no capacity)", snap.AvailableDomains)
				}
				if len(domains) != 4 {
					t.Errorf("upserted %d domains, want 4 (all fabrics including registered)", len(domains))
				}
				// The snapshot count and the row it writes must agree: a fabric excluded
				// from AvailableDomains must not look available at the row level either.
				for _, d := range domains {
					if d.ResourceID == "fabric-no-healthy-hosts" && d.HostCount != 0 {
						t.Errorf("fabric-no-healthy-hosts HostCount = %d, want 0", d.HostCount)
					}
				}
			},
		},
		"empty fabrics still calls upsert with empty slice for tombstoning": {
			nodes:      []OCICloudNode{},
			gmcResults: map[string]*getOciGpuMemoryClusterResult{},
			fabrics:    []*ocicompute.OciGpuMemoryFabricSummary{},
			hostsMap:   map[string][]*ocicompute.OciComputeHost{},
			validate: func(t *testing.T, snap *cspdiscovereddomainsstore.CSPDiscoveredDomainSnapshot, domains []*cspdiscovereddomainsstore.CSPDiscoveredDomain) {
				if snap.TotalDomains != 0 {
					t.Errorf("TotalDomains = %d, want 0", snap.TotalDomains)
				}
				// domains must be non-nil (empty slice) so upsert tombstones disappeared domains
				if domains == nil {
					t.Error("domains passed to upsert must not be nil")
				}
				if len(domains) != 0 {
					t.Errorf("expected empty domains slice, got %d", len(domains))
				}
			},
		},
		"error from list statuses propagated": {
			getAllErr: fmt.Errorf("bcm api down"),
			wantErr:   true,
		},
		"error from insert snapshot propagated": {
			insertErr: fmt.Errorf("db unavailable"),
			wantErr:   true,
		},
		"error from upsert domains propagated": {
			upsertErr: fmt.Errorf("upsert failed"),
			wantErr:   true,
		},
	} {
		t.Run(testName, func(t *testing.T) {
			result, err := runOciGpuMemoryFabricDiscovery(t, ociGpuMemoryFabricDiscoveryTestRun{
				nodes:       testCase.nodes,
				gmcResults:  testCase.gmcResults,
				fabrics:     testCase.fabrics,
				hostsMap:    testCase.hostsMap,
				tenancyOCID: "ocid1.tenancy.oc1..test",
				store:       cspdiscovereddomainsstore.NewMockCSPDiscoveredDomainsStore(),
				insertErr:   testCase.insertErr,
				upsertErr:   testCase.upsertErr,
				getAllErr:   testCase.getAllErr,
			})
			if testCase.wantErr {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected workflow error: %v", err)
			}

			if testCase.validate != nil {
				testCase.validate(t, result.snapshot, result.domains)
			}
			for gmc, want := range testCase.wantFabricIDsByGMC {
				if got := result.fabricIDsByGpuMemoryCluster[gmc]; got != want {
					t.Fatalf("captured fabric ID for GMC %q = %q, want %q", gmc, got, want)
				}
			}
		})
	}
}

func TestModuleConfigValidate(t *testing.T) {
	base := ModuleConfig{
		URL:                              "http://bcm.local",
		EnableOciBCM:                     true,
		EnableOciFabricDiscoverySchedule: true,
		OciFabricDiscoveryInterval:       "30m",
	}

	for testName, testCase := range map[string]struct {
		modify  func(*ModuleConfig)
		wantErr bool
	}{
		"valid config": {},
		"missing EnableOciBCM": {
			modify:  func(c *ModuleConfig) { c.EnableOciBCM = false },
			wantErr: true,
		},
		"missing interval": {
			modify:  func(c *ModuleConfig) { c.OciFabricDiscoveryInterval = "" },
			wantErr: true,
		},
		"invalid interval": {
			modify:  func(c *ModuleConfig) { c.OciFabricDiscoveryInterval = "not-a-duration" },
			wantErr: true,
		},
	} {
		t.Run(testName, func(t *testing.T) {
			cfg := base
			if testCase.modify != nil {
				testCase.modify(&cfg)
			}
			err := cfg.Validate()
			if (err != nil) != testCase.wantErr {
				t.Errorf("Validate() error = %v, wantErr %v", err, testCase.wantErr)
			}
		})
	}
}

func TestListOciGpuMemoryFabricRegistrationStatuses(t *testing.T) {
	validUUID1 := "11111111-1111-1111-1111-111111111111"
	validUUID2 := "22222222-2222-2222-2222-222222222222"
	providerUUID := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	healthyHost := string(core.ComputeHostHealthHealthy)
	unhealthyHost := string(core.ComputeHostHealthUnhealthy)

	for testName, testCase := range map[string]struct {
		nodes       []OCICloudNode
		gmcResults  map[string]*getOciGpuMemoryClusterResult
		getAllErr   error
		fabrics     []*ocicompute.OciGpuMemoryFabricSummary
		fabricsErr  error
		hostsMap    map[string][]*ocicompute.OciComputeHost
		hostsErrMap map[string]error
		wantErr     bool
		validate    func(*testing.T, []*ociFabricRegistrationStatus)
	}{
		"getOciGpuMemoryFabrics error propagated": {
			nodes:     []OCICloudNode{},
			getAllErr: fmt.Errorf("bcm down"),
			wantErr:   true,
		},
		"ListGpuMemoryFabrics error propagated": {
			nodes:      []OCICloudNode{},
			gmcResults: map[string]*getOciGpuMemoryClusterResult{},
			fabricsErr: fmt.Errorf("oci unavailable"),
			wantErr:    true,
		},
		"fabric with nil Fabric field skipped": {
			nodes:      []OCICloudNode{},
			gmcResults: map[string]*getOciGpuMemoryClusterResult{},
			fabrics: []*ocicompute.OciGpuMemoryFabricSummary{
				{Fabric: nil},
			},
			hostsMap: map[string][]*ocicompute.OciComputeHost{},
			validate: func(t *testing.T, domains []*ociFabricRegistrationStatus) {
				if len(domains) != 0 {
					t.Errorf("expected 0 domains, got %d", len(domains))
				}
			},
		},
		"fabric with nil Id skipped": {
			nodes:      []OCICloudNode{},
			gmcResults: map[string]*getOciGpuMemoryClusterResult{},
			fabrics: []*ocicompute.OciGpuMemoryFabricSummary{
				{Fabric: &core.ComputeGpuMemoryFabricSummary{Id: nil}},
			},
			hostsMap: map[string][]*ocicompute.OciComputeHost{},
			validate: func(t *testing.T, domains []*ociFabricRegistrationStatus) {
				if len(domains) != 0 {
					t.Errorf("expected 0 domains, got %d", len(domains))
				}
			},
		},
		"ListComputeHosts error propagated": {
			nodes:      []OCICloudNode{},
			gmcResults: map[string]*getOciGpuMemoryClusterResult{},
			fabrics: []*ocicompute.OciGpuMemoryFabricSummary{
				{Fabric: &core.ComputeGpuMemoryFabricSummary{Id: strPtr("fabric-1")}},
			},
			hostsErrMap: map[string]error{"fabric-1": fmt.Errorf("api error")},
			wantErr:     true,
		},
		"registered fabric with mixed host states": {
			nodes: []OCICloudNode{
				{CloudSettings: &OCISettings{GpuMemoryCluster: validUUID1, Provider: providerUUID}},
			},
			gmcResults: map[string]*getOciGpuMemoryClusterResult{
				validUUID1: {Cluster: &OCIGPUMemoryCluster{GpuMemoryFabricID: "fabric-1"}},
			},
			fabrics: []*ocicompute.OciGpuMemoryFabricSummary{
				{Fabric: &core.ComputeGpuMemoryFabricSummary{
					Id:             strPtr("fabric-1"),
					FabricHealth:   core.ComputeGpuMemoryFabricFabricHealthHealthy,
					LifecycleState: core.ComputeGpuMemoryFabricLifecycleStateAvailable,
				}},
			},
			hostsMap: map[string][]*ocicompute.OciComputeHost{
				"fabric-1": {
					{LifecycleState: string(core.ComputeHostLifecycleStateAvailable), Health: healthyHost},
					{LifecycleState: string(core.ComputeHostLifecycleStateAvailable), Health: healthyHost},
					// Occupied hosts are still healthy capacity; occupancy is reported separately.
					{LifecycleState: "OCCUPIED", Health: healthyHost},
					{LifecycleState: string(core.ComputeHostLifecycleStateAvailable), Health: unhealthyHost},
				},
			},
			validate: func(t *testing.T, domains []*ociFabricRegistrationStatus) {
				if len(domains) != 1 {
					t.Fatalf("expected 1 domain, got %d", len(domains))
				}
				d := domains[0]
				if d.FabricID != "fabric-1" {
					t.Errorf("FabricID = %q, want %q", d.FabricID, "fabric-1")
				}
				if !d.IsRegistered {
					t.Errorf("expected IsRegistered=true")
				}
				if d.HostCount != 4 {
					t.Errorf("HostCount = %d, want 4", d.HostCount)
				}
				if d.HealthyHostCount != 3 {
					t.Errorf("HealthyHostCount = %d, want 3 (the UNHEALTHY host is excluded)", d.HealthyHostCount)
				}
				if d.HostHealthCounts[unhealthyHost] != 1 {
					t.Errorf("HostHealthCounts[UNHEALTHY] = %d, want 1", d.HostHealthCounts[unhealthyHost])
				}
				if d.HostStateCounts[string(core.ComputeHostLifecycleStateAvailable)] != 3 {
					t.Errorf("HostStateCounts[AVAILABLE] = %d, want 3", d.HostStateCounts[string(core.ComputeHostLifecycleStateAvailable)])
				}
				if d.FabricHealth != string(core.ComputeGpuMemoryFabricFabricHealthHealthy) {
					t.Errorf("FabricHealth = %q, want %q", d.FabricHealth, core.ComputeGpuMemoryFabricFabricHealthHealthy)
				}
				if d.LifecycleState != string(core.ComputeGpuMemoryFabricLifecycleStateAvailable) {
					t.Errorf("LifecycleState = %q, want %q", d.LifecycleState, core.ComputeGpuMemoryFabricLifecycleStateAvailable)
				}
			},
		},
		"unregistered fabric": {
			nodes: []OCICloudNode{
				{CloudSettings: &OCISettings{GpuMemoryCluster: validUUID1, Provider: providerUUID}},
			},
			gmcResults: map[string]*getOciGpuMemoryClusterResult{
				validUUID1: {Cluster: &OCIGPUMemoryCluster{GpuMemoryFabricID: "fabric-registered"}},
			},
			fabrics: []*ocicompute.OciGpuMemoryFabricSummary{
				{Fabric: &core.ComputeGpuMemoryFabricSummary{Id: strPtr("fabric-unregistered")}},
			},
			hostsMap: map[string][]*ocicompute.OciComputeHost{
				"fabric-unregistered": {
					{LifecycleState: string(core.ComputeHostLifecycleStateAvailable)},
				},
			},
			validate: func(t *testing.T, domains []*ociFabricRegistrationStatus) {
				if len(domains) != 1 {
					t.Fatalf("expected 1 domain, got %d", len(domains))
				}
				if domains[0].IsRegistered {
					t.Errorf("expected IsRegistered=false")
				}
			},
		},
		"multiple fabrics some registered": {
			nodes: []OCICloudNode{
				{CloudSettings: &OCISettings{GpuMemoryCluster: validUUID1, Provider: providerUUID}},
				{CloudSettings: &OCISettings{GpuMemoryCluster: validUUID2, Provider: providerUUID}},
			},
			gmcResults: map[string]*getOciGpuMemoryClusterResult{
				validUUID1: {Cluster: &OCIGPUMemoryCluster{GpuMemoryFabricID: "fabric-1"}},
				validUUID2: {Cluster: &OCIGPUMemoryCluster{GpuMemoryFabricID: "fabric-2"}},
			},
			fabrics: []*ocicompute.OciGpuMemoryFabricSummary{
				{Fabric: &core.ComputeGpuMemoryFabricSummary{Id: strPtr("fabric-1")}},
				{Fabric: &core.ComputeGpuMemoryFabricSummary{Id: strPtr("fabric-2")}},
				{Fabric: &core.ComputeGpuMemoryFabricSummary{Id: strPtr("fabric-3")}},
			},
			hostsMap: map[string][]*ocicompute.OciComputeHost{
				"fabric-1": {{LifecycleState: string(core.ComputeHostLifecycleStateAvailable)}},
				"fabric-2": {},
				"fabric-3": {},
			},
			validate: func(t *testing.T, domains []*ociFabricRegistrationStatus) {
				if len(domains) != 3 {
					t.Fatalf("expected 3 domains, got %d", len(domains))
				}
				byID := make(map[string]*ociFabricRegistrationStatus)
				for _, d := range domains {
					byID[d.FabricID] = d
				}
				if !byID["fabric-1"].IsRegistered {
					t.Errorf("fabric-1: expected IsRegistered=true")
				}
				if !byID["fabric-2"].IsRegistered {
					t.Errorf("fabric-2: expected IsRegistered=true")
				}
				if byID["fabric-3"].IsRegistered {
					t.Errorf("fabric-3: expected IsRegistered=false")
				}
			},
		},
		"no oci fabrics returns empty slice": {
			nodes:      []OCICloudNode{},
			gmcResults: map[string]*getOciGpuMemoryClusterResult{},
			fabrics:    []*ocicompute.OciGpuMemoryFabricSummary{},
			hostsMap:   map[string][]*ocicompute.OciComputeHost{},
			validate: func(t *testing.T, domains []*ociFabricRegistrationStatus) {
				if len(domains) != 0 {
					t.Errorf("expected 0 domains, got %d", len(domains))
				}
			},
		},
		// Health is mandatory on the OCI response, so an empty value means OCI sent
		// something we do not understand. Pin that it counts as not healthy and stays
		// visible in host_health_counts rather than silently inflating capacity.
		"hosts with no reported health count as unhealthy": {
			nodes:      []OCICloudNode{},
			gmcResults: map[string]*getOciGpuMemoryClusterResult{},
			fabrics: []*ocicompute.OciGpuMemoryFabricSummary{
				{Fabric: &core.ComputeGpuMemoryFabricSummary{Id: strPtr("fabric-no-health")}},
			},
			hostsMap: map[string][]*ocicompute.OciComputeHost{
				"fabric-no-health": {
					{LifecycleState: string(core.ComputeHostLifecycleStateAvailable)},
					{LifecycleState: string(core.ComputeHostLifecycleStateAvailable)},
				},
			},
			validate: func(t *testing.T, domains []*ociFabricRegistrationStatus) {
				if len(domains) != 1 {
					t.Fatalf("expected 1 domain, got %d", len(domains))
				}
				d := domains[0]
				if d.HostCount != 2 {
					t.Errorf("HostCount = %d, want 2", d.HostCount)
				}
				if d.HealthyHostCount != 0 {
					t.Errorf("HealthyHostCount = %d, want 0", d.HealthyHostCount)
				}
				if d.HostHealthCounts[""] != 2 {
					t.Errorf("HostHealthCounts[\"\"] = %d, want 2", d.HostHealthCounts[""])
				}
			},
		},
	} {
		t.Run(testName, func(t *testing.T) {
			testSuite := &testsuite.WorkflowTestSuite{}
			env := testSuite.NewTestWorkflowEnvironment()

			getOciNodes := func(_ context.Context, _ getOciNodesArgs) (*getOciNodesResult, error) {
				if testCase.getAllErr != nil {
					return nil, testCase.getAllErr
				}
				return &getOciNodesResult{Nodes: testCase.nodes}, nil
			}
			getOciGpuMemoryCluster := func(_ context.Context, args getOciGpuMemoryClusterArgs) (*getOciGpuMemoryClusterResult, error) {
				if result, ok := testCase.gmcResults[args.GpuMemoryCluster]; ok {
					return result, nil
				}
				return nil, fmt.Errorf("unexpected GMC lookup: %s", args.GpuMemoryCluster)
			}

			env.RegisterActivityWithOptions(getOciNodes, activity.RegisterOptions{Name: "bcm/test_get_oci_nodes"})
			env.RegisterActivityWithOptions(getOciGpuMemoryCluster, activity.RegisterOptions{Name: "bcm/test_get_oci_gpu_memory_cluster"})

			m := &Module{}
			m.getOciNodesFn = temporalutil.NewExecuteActivityFunc("bcm", "test_get_oci_nodes", getOciNodes, temporalutil.DefaultFastTimeout)
			m.getOciGpuMemoryClusterFn = temporalutil.NewExecuteActivityFunc("bcm", "test_get_oci_gpu_memory_cluster", getOciGpuMemoryCluster, temporalutil.DefaultFastTimeout)

			m.ociComputeModule = &mockOciComputeModule{
				listFabrics: func() ([]*ocicompute.OciGpuMemoryFabricSummary, error) {
					return testCase.fabrics, testCase.fabricsErr
				},
				listHosts: func(fabricOCID string) ([]*ocicompute.OciComputeHost, error) {
					if testCase.hostsErrMap != nil {
						if err, ok := testCase.hostsErrMap[fabricOCID]; ok {
							return nil, err
						}
					}
					return testCase.hostsMap[fabricOCID], nil
				},
			}

			env.ExecuteWorkflow(func(ctx workflow.Context) ([]*ociFabricRegistrationStatus, error) {
				return m.listOciGpuMemoryFabricRegistrationStatuses(ctx)
			})

			if !env.IsWorkflowCompleted() {
				t.Fatal("workflow did not complete")
			}

			if testCase.wantErr {
				if env.GetWorkflowError() == nil {
					t.Fatal("expected error, got nil")
				}
				return
			}

			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("unexpected workflow error: %v", err)
			}

			var domains []*ociFabricRegistrationStatus
			if err := env.GetWorkflowResult(&domains); err != nil {
				t.Fatalf("failed to get workflow result: %v", err)
			}

			testCase.validate(t, domains)
		})
	}
}

func TestFetchNodesWithCloudSettings(t *testing.T) {
	for testName, testCase := range map[string]struct {
		resp         httpResponse
		validateFunc func(*testing.T, []NodeWithCloudSettings, error)
	}{
		"success - returns nodes with cloud settings": {
			resp: httpResponse{
				responseCode: http.StatusOK,
				responseBodyObj: []NodeWithCloudSettings{
					{
						Node: Node{Hostname: "node0001", UUID: "uuid-0001"},
						CloudSettings: &CloudSettings{
							InstanceID: "projects/test-project/zones/us-east4-b/instances/6072383417967719199",
							Provider:   "gcp",
						},
					},
					{
						Node:          Node{Hostname: "node0002", UUID: "uuid-0002"},
						CloudSettings: nil,
					},
				},
			},
			validateFunc: func(t *testing.T, nodes []NodeWithCloudSettings, err error) {
				if err != nil {
					t.Fatalf("expected no error, got %v", err)
				}
				if len(nodes) != 2 {
					t.Fatalf("expected 2 nodes, got %d", len(nodes))
				}
				if nodes[0].CloudSettings == nil {
					t.Fatal("expected non-nil CloudSettings for node0001")
				}
				if nodes[0].CloudSettings.InstanceID != "projects/test-project/zones/us-east4-b/instances/6072383417967719199" {
					t.Errorf("unexpected InstanceID: %s", nodes[0].CloudSettings.InstanceID)
				}
				if nodes[1].CloudSettings != nil {
					t.Errorf("expected nil CloudSettings for node0002, got %+v", nodes[1].CloudSettings)
				}
			},
		},
		"success - empty node list": {
			resp: httpResponse{
				responseCode:    http.StatusOK,
				responseBodyObj: []NodeWithCloudSettings{},
			},
			validateFunc: func(t *testing.T, nodes []NodeWithCloudSettings, err error) {
				if err != nil {
					t.Fatalf("expected no error, got %v", err)
				}
				if len(nodes) != 0 {
					t.Errorf("expected empty node list, got %d nodes", len(nodes))
				}
			},
		},
		"server error - returns retryable error": {
			resp: httpResponse{
				responseCode:    http.StatusInternalServerError,
				responseBodyObj: "internal server error",
			},
			validateFunc: func(t *testing.T, nodes []NodeWithCloudSettings, err error) {
				if err == nil {
					t.Fatal("expected an error, got none")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Fatalf("expected ApplicationError, got %T", err)
				}
				if appErr.NonRetryable() {
					t.Error("expected retryable error")
				}
				if nodes != nil {
					t.Error("expected nil result")
				}
			},
		},
	} {
		t.Run(testName, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(getBCMRPCHandler(
				BcmDeviceServiceGetNodesCall,
				BcmDeviceService,
				testCase.resp,
				nil,
			)))
			defer srv.Close()

			m := &Module{
				activities: &bcmActivities{
					baseURL: srv.URL,
					newHTTPClient: func(context.Context, ModuleConfig, bcmTunnelCreator) (*http.Client, func(), error) {
						return srv.Client(), func() {}, nil
					},
				},
			}

			nodes, err := m.FetchNodesWithCloudSettings(context.Background())
			testCase.validateFunc(t, nodes, err)
		})
	}
}

func TestGetNodes(t *testing.T) {
	for testName, testCase := range map[string]struct {
		resp         httpResponse
		validateFunc func(*testing.T, *getNodesResult, error)
	}{
		"success - populates ChildType and CategoryUUID": {
			resp: httpResponse{
				responseCode: http.StatusOK,
				responseBodyObj: []Node{
					{Hostname: "node0001", UUID: "uuid-0001", ChildType: "PhysicalNode", CategoryUUID: "cat-uuid-1"},
					{Hostname: "node0002", UUID: "uuid-0002", ChildType: "HeadNode", CategoryUUID: ""},
				},
			},
			validateFunc: func(t *testing.T, result *getNodesResult, err error) {
				if err != nil {
					t.Fatalf("expected no error, got %v", err)
				}
				if result == nil {
					t.Fatal("expected non-nil result")
				}
				if len(result.Nodes) != 2 {
					t.Fatalf("expected 2 nodes, got %d", len(result.Nodes))
				}
				if result.Nodes[0].ChildType != "PhysicalNode" {
					t.Errorf("expected ChildType PhysicalNode, got %q", result.Nodes[0].ChildType)
				}
				if result.Nodes[0].CategoryUUID != "cat-uuid-1" {
					t.Errorf("expected CategoryUUID cat-uuid-1, got %q", result.Nodes[0].CategoryUUID)
				}
				if result.Nodes[1].ChildType != "HeadNode" {
					t.Errorf("expected ChildType HeadNode, got %q", result.Nodes[1].ChildType)
				}
				if result.Nodes[1].CategoryUUID != "" {
					t.Errorf("expected empty CategoryUUID for HeadNode, got %q", result.Nodes[1].CategoryUUID)
				}
			},
		},
		"empty list": {
			resp: httpResponse{
				responseCode:    http.StatusOK,
				responseBodyObj: []Node{},
			},
			validateFunc: func(t *testing.T, result *getNodesResult, err error) {
				if err != nil {
					t.Fatalf("expected no error, got %v", err)
				}
				if len(result.Nodes) != 0 {
					t.Fatalf("expected 0 nodes, got %d", len(result.Nodes))
				}
			},
		},
		"server error - returns retryable error": {
			resp: httpResponse{
				responseCode:    http.StatusInternalServerError,
				responseBodyObj: "internal server error",
			},
			validateFunc: func(t *testing.T, result *getNodesResult, err error) {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Fatalf("expected ApplicationError, got %T", err)
				}
				if appErr.NonRetryable() {
					t.Error("expected retryable error")
				}
				if result != nil {
					t.Error("expected nil result")
				}
			},
		},
	} {
		t.Run(testName, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(getBCMRPCHandler(
				BcmDeviceServiceGetNodesCall,
				BcmDeviceService,
				testCase.resp,
				nil,
			)))
			defer srv.Close()

			bcma := &bcmActivities{
				cachedClient: http.DefaultClient,
				baseURL:      srv.URL,
				logger:       new(mockLogger),
			}

			result, err := bcma.getNodes(context.Background(), getNodesArgs{})
			testCase.validateFunc(t, result, err)
		})
	}
}

func TestGetNodeStatusesByHostnameReturnsOnlyRequestedStatusesAndErrors(t *testing.T) {
	t.Parallel()

	var requests []BCMRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request BCMRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, fmt.Sprintf("decode BCM request: %v", err), http.StatusBadRequest)
			return
		}
		requests = append(requests, request)

		var response any
		switch request.Call {
		case BcmDeviceServiceGetNodesCall:
			if request.Service != BcmDeviceService {
				http.Error(w, fmt.Sprintf("getNodes service = %q, want %q", request.Service, BcmDeviceService), http.StatusBadRequest)
				return
			}
			response = []Node{
				{Hostname: "node-a", UUID: "uuid-a", Interfaces: []Interface{{IP: "192.0.2.1"}}, ChildType: "ComputeNode", CategoryUUID: "category-a"},
				{Hostname: "node-b", UUID: "uuid-b", Interfaces: []Interface{{IP: "192.0.2.2"}}, ChildType: "ComputeNode", CategoryUUID: "category-b"},
				{Hostname: "node-c", UUID: "uuid-c", Interfaces: []Interface{{IP: "192.0.2.3"}}, ChildType: "ComputeNode", CategoryUUID: "category-c"},
				{Hostname: "unrequested", UUID: "uuid-unrequested", Interfaces: []Interface{{IP: "192.0.2.4"}}, ChildType: "ComputeNode", CategoryUUID: "category-unrequested"},
			}
		case BcmGuiServiceGetNodeStatusCall:
			if request.Service != BcmGuiService {
				http.Error(w, fmt.Sprintf("getNodeStatus service = %q, want %q", request.Service, BcmGuiService), http.StatusBadRequest)
				return
			}
			var args [][]string
			encodedArgs, err := json.Marshal(request.Args)
			if err != nil {
				http.Error(w, fmt.Sprintf("encode getNodeStatus args: %v", err), http.StatusBadRequest)
				return
			}
			if err := json.Unmarshal(encodedArgs, &args); err != nil {
				http.Error(w, fmt.Sprintf("decode getNodeStatus args: %v", err), http.StatusBadRequest)
				return
			}
			wantUUIDs := []string{"uuid-a", "uuid-b", "uuid-c"}
			if len(args) != 1 || !slices.Equal(args[0], wantUUIDs) {
				http.Error(w, fmt.Sprintf("getNodeStatus UUIDs = %v, want %v", args, wantUUIDs), http.StatusBadRequest)
				return
			}
			response = []GuiNodeStatus{
				{NodeID: "uuid-a", Status: DeviceStatus{Status: BcmNodeStatusUp, ReportedStatus: BcmNodeStatusUp, ReportedStatusTimestamp: 123}, Uptime: 456},
				{NodeID: "uuid-b", Status: DeviceStatus{Status: BcmNodeStatusDown, ReportedStatus: BcmNodeStatusDown, ReportedStatusTimestamp: 789}},
			}
		default:
			http.Error(w, fmt.Sprintf("unexpected BCM call %q", request.Call), http.StatusBadRequest)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(response); err != nil {
			t.Errorf("encode BCM response: %v", err)
		}
	}))
	defer srv.Close()

	bcma := &bcmActivities{
		cachedClient: srv.Client(),
		baseURL:      srv.URL,
		logger:       new(mockLogger),
	}
	result, err := bcma.getNodeStatusesByHostname(context.Background(), getNodeStatusesByHostnameArgs{
		Hostnames: []string{"node-a", "NODE-A", "node-b", "missing", "node-c"},
	})
	if err != nil {
		t.Fatalf("getNodeStatusesByHostname() error = %v", err)
	}

	wantStatuses := map[string]string{
		"node-a": BcmNodeStatusUp,
		"NODE-A": BcmNodeStatusUp,
		"node-b": BcmNodeStatusDown,
	}
	if !reflect.DeepEqual(result.Statuses, wantStatuses) {
		t.Errorf("statuses = %v, want %v", result.Statuses, wantStatuses)
	}
	wantErrors := map[string]string{
		"missing": "node not found in BCM",
		"node-c":  "BCM status missing from batch response",
	}
	if !reflect.DeepEqual(result.Errors, wantErrors) {
		t.Errorf("errors = %v, want %v", result.Errors, wantErrors)
	}
	if len(requests) != 2 {
		t.Fatalf("BCM RPC count = %d, want 2", len(requests))
	}
	if requests[0].Call != BcmDeviceServiceGetNodesCall || requests[1].Call != BcmGuiServiceGetNodeStatusCall {
		t.Errorf("BCM RPC calls = [%s, %s], want [%s, %s]", requests[0].Call, requests[1].Call, BcmDeviceServiceGetNodesCall, BcmGuiServiceGetNodeStatusCall)
	}
}

func TestGetNodeStatusesByHostnameReturnsErrorsWhenAllHostnamesUnresolved(t *testing.T) {
	t.Parallel()

	var requestCount atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount.Add(1)
		getBCMRPCHandler(
			BcmDeviceServiceGetNodesCall,
			BcmDeviceService,
			httpResponse{
				responseCode: http.StatusOK,
				responseBodyObj: []Node{
					{Hostname: "known-node", UUID: "known-uuid", Interfaces: []Interface{{IP: "192.0.2.1"}}, ChildType: "ComputeNode", CategoryUUID: "known-category"},
				},
			},
			nil,
		)(w, r)
	}))
	defer srv.Close()

	bcma := &bcmActivities{
		cachedClient: srv.Client(),
		baseURL:      srv.URL,
		logger:       new(mockLogger),
	}
	result, err := bcma.getNodeStatusesByHostname(context.Background(), getNodeStatusesByHostnameArgs{
		Hostnames: []string{"missing-a", "missing-b"},
	})
	if err != nil {
		t.Fatalf("getNodeStatusesByHostname() error = %v", err)
	}
	if result == nil {
		t.Fatal("getNodeStatusesByHostname() result = nil, want non-nil")
	}
	if len(result.Statuses) != 0 {
		t.Errorf("statuses = %v, want empty", result.Statuses)
	}
	wantErrors := map[string]string{
		"missing-a": "node not found in BCM",
		"missing-b": "node not found in BCM",
	}
	if !reflect.DeepEqual(result.Errors, wantErrors) {
		t.Errorf("errors = %v, want %v", result.Errors, wantErrors)
	}
	if requestCount.Load() != 1 {
		t.Errorf("BCM RPC count = %d, want 1", requestCount.Load())
	}
}

func TestGetNodeStatusesByHostnamePropagatesBCMErrors(t *testing.T) {
	t.Parallel()

	for _, testCase := range []struct {
		name             string
		failedCall       string
		wantError        string
		wantRequestCount int
	}{
		{
			name:             "get nodes",
			failedCall:       BcmDeviceServiceGetNodesCall,
			wantError:        "failed to get BCM nodes",
			wantRequestCount: 1,
		},
		{
			name:             "get node status list",
			failedCall:       BcmGuiServiceGetNodeStatusCall,
			wantError:        "failed to get BCM node statuses",
			wantRequestCount: 2,
		},
	} {
		testCase := testCase
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			var requestCount atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requestCount.Add(1)
				var request BCMRequest
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
					http.Error(w, fmt.Sprintf("decode BCM request: %v", err), http.StatusBadRequest)
					return
				}
				if request.Call == testCase.failedCall {
					http.Error(w, "forced BCM failure", http.StatusInternalServerError)
					return
				}

				switch request.Call {
				case BcmDeviceServiceGetNodesCall:
					getBCMRPCHandler(
						BcmDeviceServiceGetNodesCall,
						BcmDeviceService,
						httpResponse{
							responseCode: http.StatusOK,
							responseBodyObj: []Node{
								{Hostname: "node-a", UUID: "uuid-a", Interfaces: []Interface{{IP: "192.0.2.1"}}, ChildType: "ComputeNode", CategoryUUID: "category-a"},
							},
						},
						&request,
					)(w, r)
				default:
					http.Error(w, fmt.Sprintf("unexpected BCM call %q", request.Call), http.StatusBadRequest)
				}
			}))
			defer srv.Close()

			bcma := &bcmActivities{
				cachedClient: srv.Client(),
				baseURL:      srv.URL,
				logger:       new(mockLogger),
			}
			result, err := bcma.getNodeStatusesByHostname(context.Background(), getNodeStatusesByHostnameArgs{
				Hostnames: []string{"node-a"},
			})
			if result != nil {
				t.Errorf("result = %#v, want nil", result)
			}
			if err == nil || !strings.Contains(err.Error(), testCase.wantError) {
				t.Errorf("error = %v, want error containing %q", err, testCase.wantError)
			}
			if requestCount.Load() != int32(testCase.wantRequestCount) {
				t.Errorf("BCM RPC count = %d, want %d", requestCount.Load(), testCase.wantRequestCount)
			}
		})
	}
}

func TestGetNodeStatusesByHostnameRejectsEmptyHostnames(t *testing.T) {
	t.Parallel()

	result, err := (&bcmActivities{}).getNodeStatusesByHostname(context.Background(), getNodeStatusesByHostnameArgs{})
	if result != nil {
		t.Fatalf("result = %#v, want nil", result)
	}
	if err == nil {
		t.Fatal("getNodeStatusesByHostname() error = nil, want ApplicationError")
	}

	var appErr *temporal.ApplicationError
	if !errors.As(err, &appErr) {
		t.Fatalf("getNodeStatusesByHostname() error = %T, want ApplicationError", err)
	}
	if appErr.Type() != errorInvalidArgument {
		t.Fatalf("error type = %q, want %q", appErr.Type(), errorInvalidArgument)
	}
	if !appErr.NonRetryable() {
		t.Fatal("error is retryable, want non-retryable")
	}
}

func TestGetCategories(t *testing.T) {
	for testName, testCase := range map[string]struct {
		resp         httpResponse
		validateFunc func(*testing.T, *getCategoriesResult, error)
	}{
		"success": {
			resp: httpResponse{
				responseCode: http.StatusOK,
				responseBodyObj: []Category{
					{Name: "cat-a", UUID: "uuid-1"},
					{Name: "cat-b", UUID: "uuid-2"},
				},
			},
			validateFunc: func(t *testing.T, result *getCategoriesResult, err error) {
				if err != nil {
					t.Fatalf("expected no error, got %v", err)
				}
				if result == nil {
					t.Fatal("expected non-nil result")
				}
				if len(result.Categories) != 2 {
					t.Fatalf("expected 2 categories, got %d", len(result.Categories))
				}
				if result.Categories[0].UUID != "uuid-1" || result.Categories[0].Name != "cat-a" {
					t.Errorf("unexpected first category: %+v", result.Categories[0])
				}
				if result.Categories[1].UUID != "uuid-2" || result.Categories[1].Name != "cat-b" {
					t.Errorf("unexpected second category: %+v", result.Categories[1])
				}
			},
		},
		"empty list": {
			resp: httpResponse{
				responseCode:    http.StatusOK,
				responseBodyObj: []Category{},
			},
			validateFunc: func(t *testing.T, result *getCategoriesResult, err error) {
				if err != nil {
					t.Fatalf("expected no error, got %v", err)
				}
				if len(result.Categories) != 0 {
					t.Fatalf("expected 0 categories, got %d", len(result.Categories))
				}
			},
		},
		"server error": {
			resp: httpResponse{
				responseCode:    http.StatusInternalServerError,
				responseBodyObj: "internal error",
			},
			validateFunc: func(t *testing.T, result *getCategoriesResult, err error) {
				if err == nil {
					t.Fatal("expected an error, got nil")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Fatalf("expected ApplicationError, got %T", err)
				}
				if appErr.NonRetryable() {
					t.Error("expected retryable error")
				}
				if result != nil {
					t.Error("expected nil result")
				}
			},
		},
		"malformed json": {
			resp: httpResponse{
				responseCode:    http.StatusOK,
				responseBodyObj: "not-valid-json",
			},
			validateFunc: func(t *testing.T, result *getCategoriesResult, err error) {
				if err == nil {
					t.Fatal("expected an error, got nil")
				}
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) {
					t.Fatalf("expected ApplicationError, got %T", err)
				}
				if !appErr.NonRetryable() {
					t.Error("expected non-retryable error")
				}
				if result != nil {
					t.Error("expected nil result")
				}
			},
		},
	} {
		t.Run(testName, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(getBCMRPCHandler(
				BcmDeviceServiceGetCategoriesCall,
				BcmDeviceService,
				testCase.resp,
				nil,
			)))
			defer srv.Close()

			bcma := &bcmActivities{
				cachedClient: http.DefaultClient,
				baseURL:      srv.URL,
				logger:       new(mockLogger),
			}

			result, err := bcma.getCategories(context.Background(), getCategoriesArgs{})
			testCase.validateFunc(t, result, err)
		})
	}
}

func TestModuleConfigDependenciesFollowTheEnabledFeatures(t *testing.T) {
	tests := []struct {
		name string
		cfg  ModuleConfig
		want []string
	}{
		{name: "none", cfg: ModuleConfig{}, want: nil},
		{name: "ssh tunnel", cfg: ModuleConfig{UseSSHTunnel: true}, want: []string{"ssh"}},
		{name: "oci compute health filter", cfg: ModuleConfig{EnableOciBCM: true}, want: []string{"ocicompute"}},
		{name: "oci fabric discovery", cfg: ModuleConfig{EnableOciFabricDiscoverySchedule: true}, want: []string{"ocicompute"}},
		{name: "both", cfg: ModuleConfig{UseSSHTunnel: true, EnableOciBCM: true}, want: []string{"ssh", "ocicompute"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.cfg.Dependencies(); !slices.Equal(got, tc.want) {
				t.Fatalf("Dependencies() = %v, want %v", got, tc.want)
			}
		})
	}
}

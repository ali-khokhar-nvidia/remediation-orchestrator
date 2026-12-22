// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nautobot

import (
	"context"
	"slices"
	"strings"
	"testing"

	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func newRegistryTestModule(t *testing.T, mock *NautobotMockServer, rc *RegistryConfig) *Module {
	t.Helper()
	server := mock.Start()
	t.Cleanup(mock.Close)

	mockW := worker.NewMockWorker()
	mockS := mockstore.NewMockStore(mockstore.MockStoreData{})
	m, err := NewModule(
		&ModuleConfig{URL: server.URL, Token: testToken, Vlans: []string{"vlan-a"}, RegistryConfig: rc},
		mockW, mockS, nil,
		func(context.Context, core.WorkflowExecutionRequest) (client.WorkflowRun, error) { return nil, nil },
	)
	if err != nil {
		t.Fatalf("NewModule() error = %v", err)
	}
	return m
}

func testRegistryConfig() *RegistryConfig {
	return &RegistryConfig{}
}

func registryTray(id, name, serial string) RegistryDevice {
	return RegistryDevice{
		Id:         id,
		Name:       name,
		Serial:     serial,
		DeviceType: DeviceType{Model: defaultComputeModels[0]},
		Status:     Status{Name: "Active"},
		Role:       Role{Name: "server"},
	}
}

func collectRegistryNodes(t *testing.T, m *Module) *getRegistryNodesResult {
	t.Helper()
	result, err := m.registry.getRegistryNodes(context.Background(), getRegistryNodesArgs{})
	if err != nil {
		t.Fatalf("getRegistryNodes() error = %v", err)
	}
	return result
}

// TestModuleConfigFleetScope verifies script scope validation and the providers'
// VLAN requirement on the shared parent config.
func TestModuleConfigFleetScope(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		config  *ModuleConfig
		wantErr bool
	}{
		{name: "vlans only", config: &ModuleConfig{Vlans: []string{"v"}, RegistryConfig: &RegistryConfig{}}},
		{name: "no vlans", config: &ModuleConfig{RegistryConfig: &RegistryConfig{}}, wantErr: true},
		{name: "no vlans with topology", config: &ModuleConfig{TopologyConfig: &TopologyConfig{}}, wantErr: true},
		{name: "blank vlan", config: &ModuleConfig{Vlans: []string{"v", " "}, RegistryConfig: &RegistryConfig{}}, wantErr: true},
		{name: "blank compute model", config: &ModuleConfig{Vlans: []string{"v"}, ComputeModels: []string{" "}, RegistryConfig: &RegistryConfig{}}, wantErr: true},
		{name: "locations only", config: &ModuleConfig{Locations: []string{" example-location "}}},
		{name: "locations cannot replace registry vlans", config: &ModuleConfig{Locations: []string{"example-location"}, RegistryConfig: &RegistryConfig{}}, wantErr: true},
		{name: "locations cannot replace topology vlans", config: &ModuleConfig{Locations: []string{"example-location"}, TopologyConfig: &TopologyConfig{}}, wantErr: true},
		{name: "blank location", config: &ModuleConfig{Locations: []string{"example-location", " "}}, wantErr: true},
		{name: "locations with blank compute model", config: &ModuleConfig{Locations: []string{"example-location"}, ComputeModels: []string{" "}}, wantErr: true},
		{name: "blank vlan without provider", config: &ModuleConfig{Vlans: []string{" "}}, wantErr: true},
		{name: "no consumers skips scope check", config: &ModuleConfig{}},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tt.config.URL = "https://nautobot.example.com"
			tt.config.Token = testToken
			err := tt.config.Validate()
			if (err != nil) != tt.wantErr {
				t.Errorf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestRegistryGetNodesMapsDevices(t *testing.T) {
	t.Parallel()

	full := registryTray("uuid-1", "gpu1-nvl2-gp1-row1-dc1", "SERIAL1")
	full.AssetTag = "ASSET1"
	full.Tenant = registryNamedRef{Name: "dsx"}
	full.DeviceType.DeviceFamily = &registryNamedRef{Name: "GB200"}
	full.PrimaryIP4 = &registryIPAddress{Address: "10.0.0.5/24"}

	mock := NewNautobotMockServer(t)
	mock.SetRegistryFixtures([]RegistryDevice{full})
	m := newRegistryTestModule(t, mock, testRegistryConfig())

	result := collectRegistryNodes(t, m)
	if len(result.Nodes) != 1 {
		t.Fatalf("got %d nodes, want 1", len(result.Nodes))
	}
	node := result.Nodes[0]

	if node.DatacenterNodeID != "SERIAL1" {
		t.Errorf("DatacenterNodeID = %q, want SERIAL1", node.DatacenterNodeID)
	}
	if node.ClusterID != registryClusterID {
		t.Errorf("ClusterID = %q, want %q", node.ClusterID, registryClusterID)
	}
	if node.Hostname != "gpu1-nvl2-gp1-row1-dc1" {
		t.Errorf("Hostname = %q", node.Hostname)
	}
	if node.IP.String() != "10.0.0.5" {
		t.Errorf("IP = %q, want 10.0.0.5", node.IP)
	}
	if got := node.Identifiers[RegistryIdentifierNautobot].SystemNodeID; got != "uuid-1" {
		t.Errorf("nautobot identifier = %q, want uuid-1", got)
	}
	if got := node.Identifiers[RegistryIdentifierAssetTag].SystemNodeID; got != "ASSET1" {
		t.Errorf("asset_tag identifier = %q, want ASSET1", got)
	}
	if len(node.Categories) != 0 {
		t.Errorf("Categories = %v, want none", node.Categories)
	}

	wantTags := []string{
		"source:nautobot",
		"status:Active",
		"role:server",
		"tenant:dsx",
		"device_family:GB200",
		"device_type:" + defaultComputeModels[0],
	}
	if !slices.Equal(node.Tags, wantTags) {
		t.Errorf("Tags = %v, want %v", node.Tags, wantTags)
	}
}

func TestRegistryGetNodesMissingOptionalMetadata(t *testing.T) {
	t.Parallel()

	mock := NewNautobotMockServer(t)
	mock.SetRegistryFixtures([]RegistryDevice{registryTray("uuid-1", "gpu1", "SERIAL1")})
	m := newRegistryTestModule(t, mock, testRegistryConfig())

	result := collectRegistryNodes(t, m)
	if len(result.Nodes) != 1 {
		t.Fatalf("got %d nodes, want 1", len(result.Nodes))
	}
	node := result.Nodes[0]
	if node.IP.IsValid() {
		t.Errorf("IP = %q, want unset", node.IP)
	}
	if _, ok := node.Identifiers[RegistryIdentifierAssetTag]; ok {
		t.Error("asset_tag identifier present, want absent")
	}
	wantTags := []string{"source:nautobot", "status:Active", "role:server", "device_type:" + defaultComputeModels[0]}
	if !slices.Equal(node.Tags, wantTags) {
		t.Errorf("Tags = %v, want %v", node.Tags, wantTags)
	}
}

func TestRegistryGetNodesExcludesComponentsAndDeduplicates(t *testing.T) {
	t.Parallel()

	trayA := registryTray("uuid-a", "gpu2", "SERIALA")
	trayB := registryTray("uuid-b", "gpu1", "SERIALB")
	dpu := registryTray("uuid-dpu", "gpu1-dpu0", "") // no serial, but excluded first
	dpu.DeviceType.Model = "BlueField B3240"

	mock := NewNautobotMockServer(t)
	// trayA listed twice: a device with several cabled interfaces appears
	// once per interface.
	mock.SetRegistryFixtures([]RegistryDevice{trayA, dpu, trayA, trayB})
	m := newRegistryTestModule(t, mock, testRegistryConfig())

	result := collectRegistryNodes(t, m)
	if result.DevicesRead != 3 {
		t.Errorf("DevicesRead = %d, want 3", result.DevicesRead)
	}
	if result.ExcludedComponents != 1 {
		t.Errorf("ExcludedComponents = %d, want 1", result.ExcludedComponents)
	}
	if len(result.Nodes) != 2 {
		t.Fatalf("got %d nodes, want 2", len(result.Nodes))
	}
	// Sorted by DatacenterNodeID for deterministic sync payloads.
	if result.Nodes[0].DatacenterNodeID != "SERIALA" || result.Nodes[1].DatacenterNodeID != "SERIALB" {
		t.Errorf("nodes = [%s, %s], want sorted [SERIALA, SERIALB]",
			result.Nodes[0].DatacenterNodeID, result.Nodes[1].DatacenterNodeID)
	}
}

func TestRegistryGetNodesFailsClosed(t *testing.T) {
	t.Parallel()

	dupA := registryTray("uuid-a", "gpu1", "SAME")
	dupB := registryTray("uuid-b", "gpu2", "SAME")
	noSerial := registryTray("uuid-c", "gpu3", "")
	component := registryTray("uuid-d", "switch-1", "SW1")
	component.DeviceType.Model = "GB200 NVLink Switch"

	tests := []struct {
		name    string
		devices []RegistryDevice
		wantIn  string
	}{
		{name: "empty scope", devices: nil, wantIn: "no devices"},
		{name: "all conflicting", devices: []RegistryDevice{dupA, dupB}, wantIn: "unidentifiable"},
		{name: "all excluded", devices: []RegistryDevice{component}, wantIn: "unidentifiable"},
		{name: "every device unserialized", devices: []RegistryDevice{noSerial}, wantIn: "unidentifiable"},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			mock := NewNautobotMockServer(t)
			mock.SetRegistryFixtures(tt.devices)
			m := newRegistryTestModule(t, mock, testRegistryConfig())

			_, err := m.registry.getRegistryNodes(context.Background(), getRegistryNodesArgs{})
			if err == nil {
				t.Fatal("expected error")
			}
			if !strings.Contains(err.Error(), tt.wantIn) {
				t.Errorf("error %q does not contain %q", err, tt.wantIn)
			}
		})
	}
}

// Devices sharing a serial, hostname, or primary IP claim one identity; all
// members of the conflict are skipped and counted while the rest of the fleet
// still syncs.
func TestRegistryGetNodesSkipsConflictingIdentity(t *testing.T) {
	t.Parallel()

	dupSerialA := registryTray("uuid-a", "gpu1", "SAME")
	dupSerialB := registryTray("uuid-b", "gpu2", "SAME")
	dupNameA := registryTray("uuid-c", "gpu-same", "SERIALC")
	dupNameB := registryTray("uuid-d", "gpu-same", "SERIALD")
	dupIPA := registryTray("uuid-e", "gpu5", "SERIALE")
	dupIPA.PrimaryIP4 = &registryIPAddress{Address: "10.0.0.9/24"}
	dupIPB := registryTray("uuid-f", "gpu6", "SERIALF")
	dupIPB.PrimaryIP4 = &registryIPAddress{Address: "10.0.0.9"}
	good := registryTray("uuid-g", "gpu7", "SERIALG")

	mock := NewNautobotMockServer(t)
	mock.SetRegistryFixtures([]RegistryDevice{dupSerialA, dupSerialB, dupNameA, dupNameB, dupIPA, dupIPB, good})
	m := newRegistryTestModule(t, mock, testRegistryConfig())

	result := collectRegistryNodes(t, m)
	if result.IdentityConflicts != 6 {
		t.Errorf("IdentityConflicts = %d, want 6", result.IdentityConflicts)
	}
	if len(result.Nodes) != 1 || result.Nodes[0].DatacenterNodeID != "SERIALG" {
		t.Fatalf("nodes = %v, want only SERIALG", result.Nodes)
	}
}

// A tray with a missing serial, missing name, or unparseable primary IP must
// not block the rest of the fleet: it is dropped from the authoritative set,
// which leaves its existing row to be marked stale rather than failing the
// whole sync.
func TestRegistryGetNodesSkipsIncompleteIdentity(t *testing.T) {
	t.Parallel()

	badIP := registryTray("uuid-d", "gpu4", "SERIAL4")
	badIP.PrimaryIP4 = &registryIPAddress{Address: "not-an-ip"}

	mock := NewNautobotMockServer(t)
	mock.SetRegistryFixtures([]RegistryDevice{
		registryTray("uuid-a", "gpu1", "SERIAL1"),
		registryTray("uuid-b", "gpu2", ""),
		registryTray("uuid-c", "", "SERIAL2"),
		badIP,
		registryTray("uuid-e", "gpu3", "SERIAL3"),
	})
	m := newRegistryTestModule(t, mock, testRegistryConfig())

	result := collectRegistryNodes(t, m)
	if result.MissingIdentity != 3 {
		t.Errorf("MissingIdentity = %d, want 3", result.MissingIdentity)
	}
	if result.ExcludedComponents != 0 {
		t.Errorf("ExcludedComponents = %d, want 0; incomplete identity is a data defect, not a component", result.ExcludedComponents)
	}
	if len(result.Nodes) != 2 {
		t.Fatalf("got %d nodes, want 2", len(result.Nodes))
	}
}

func TestRegistryNotConfigured(t *testing.T) {
	t.Parallel()

	mock := NewNautobotMockServer(t)
	server := mock.Start()
	t.Cleanup(mock.Close)
	m := newTopologyTestModule(t, server, nil)

	if m.HasRegistry() {
		t.Error("HasRegistry() = true, want false without [modules.nautobot.registry]")
	}
}

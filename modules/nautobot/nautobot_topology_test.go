// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nautobot

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/topology"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

const testToken = "testtoken0123456789012345678901234567890"

func newTopologyTestModule(t *testing.T, server *httptest.Server, tc *TopologyConfig, computeModels ...string) *Module {
	t.Helper()

	mockW := worker.NewMockWorker()
	mockS := mockstore.NewMockStore(mockstore.MockStoreData{})
	m, err := NewModule(
		&ModuleConfig{URL: server.URL, Token: testToken, Vlans: []string{"909"}, ComputeModels: computeModels, TopologyConfig: tc},
		mockW, mockS, dbtest.NewMaestroTestDB(t),
		func(context.Context, core.WorkflowExecutionRequest) (client.WorkflowRun, error) { return nil, nil },
		func(context.Context, *starlark.Function, map[string]any) (*scriptrt.ExecuteHandle, error) {
			return nil, nil
		},
	)
	if err != nil {
		t.Fatalf("NewModule() error = %v", err)
	}
	return m
}

// syncTopology runs the sync activity as the workflow would.
func syncTopology(t *testing.T, m *Module) {
	t.Helper()
	if _, err := m.topology.syncTopology(t.Context(), syncTopologyArgs{}); err != nil {
		t.Fatalf("syncTopology() error = %v", err)
	}
}

func trayMember(name string) DcimDevice {
	return DcimDevice{Name: name, DeviceType: DeviceType{Model: defaultComputeModels[0]}}
}

func rackedTrayMember(name, rack string) DcimDevice {
	member := trayMember(name)
	member.Rack = Rack{Name: rack}
	member.Location = Location{Name: "dh-02"}
	return member
}

// trayDomain builds a domain of count trays named after the domain, mirroring
// the DSX hostname shape (gpu<n>-nvl2-gp1-row1-dc1).
func trayDomain(id, prefix, suffix string, count int) NvlinkDomain {
	domain := NvlinkDomain{Id: id, Name: prefix + "-" + suffix}
	for i := count; i >= 1; i-- {
		domain.Members = append(domain.Members, trayMember(fmt.Sprintf("gpu%d-%s-row1-%s", i, prefix, suffix)))
	}
	return domain
}

func domainInterface(id, name string) TopologyInterface {
	return TopologyInterface{ConnectedInterface: &ConnectedInterface{
		Device: TopologyDevice{Name: "device-" + id, NvlinkDomain: []NvlinkDomainRef{{Id: id, Name: name}}},
	}}
}

func TestTopology_GetTopologyCtx(t *testing.T) {
	fullDomain := trayDomain("domain-a", "nvl2-gp1", "dc1", 18)

	mixedDomain := trayDomain("domain-a", "nvl2-gp1", "dc1", 2)
	mixedDomain.Members = append(mixedDomain.Members,
		DcimDevice{Name: "dpu-1", DeviceType: DeviceType{Model: "BlueField B3240"}},
		DcimDevice{Name: "nvswitch-1", DeviceType: DeviceType{Model: "GB200 NVLink Switch"}},
		DcimDevice{Name: "powershelf-1", DeviceType: DeviceType{Model: "GB200 Power Shelf"}},
		DcimDevice{Name: "leaf-1", DeviceType: DeviceType{Model: "MSN2201-CB2RC"}},
	)

	secondDomain := trayDomain("domain-b", "nvl1-gp1", "dc1", 3)

	otherHardwareDomain := NvlinkDomain{Id: "domain-c", Name: "nvl3-gp1-dc1", Members: []DcimDevice{
		{Name: "host1-nvl3-gp1-row1-dc1", DeviceType: DeviceType{Model: "Vera Rubin Compute Tray"}},
		trayMember("gpu1-nvl3-gp1-row1-dc1"),
	}}

	cases := []struct {
		desc          string
		interfaces    []TopologyInterface
		domains       []NvlinkDomain
		computeModels []string
		wantBlocks    []string
		wantHostnames map[string][]string
	}{
		{
			desc:       "full domain keeps every tray",
			interfaces: []TopologyInterface{domainInterface("domain-a", "nvl2-gp1-dc1")},
			domains:    []NvlinkDomain{fullDomain},
			wantBlocks: []string{"nvl2-gp1-dc1"},
			wantHostnames: map[string][]string{
				"nvl2-gp1-dc1": {
					"gpu1-nvl2-gp1-row1-dc1", "gpu10-nvl2-gp1-row1-dc1", "gpu11-nvl2-gp1-row1-dc1",
					"gpu12-nvl2-gp1-row1-dc1", "gpu13-nvl2-gp1-row1-dc1", "gpu14-nvl2-gp1-row1-dc1",
					"gpu15-nvl2-gp1-row1-dc1", "gpu16-nvl2-gp1-row1-dc1", "gpu17-nvl2-gp1-row1-dc1",
					"gpu18-nvl2-gp1-row1-dc1", "gpu2-nvl2-gp1-row1-dc1", "gpu3-nvl2-gp1-row1-dc1",
					"gpu4-nvl2-gp1-row1-dc1", "gpu5-nvl2-gp1-row1-dc1", "gpu6-nvl2-gp1-row1-dc1",
					"gpu7-nvl2-gp1-row1-dc1", "gpu8-nvl2-gp1-row1-dc1", "gpu9-nvl2-gp1-row1-dc1",
				},
			},
		},
		{
			desc:       "non-tray rack co-residents are dropped",
			interfaces: []TopologyInterface{domainInterface("domain-a", "nvl2-gp1-dc1")},
			domains:    []NvlinkDomain{mixedDomain},
			wantBlocks: []string{"nvl2-gp1-dc1"},
			wantHostnames: map[string][]string{
				"nvl2-gp1-dc1": {"gpu1-nvl2-gp1-row1-dc1", "gpu2-nvl2-gp1-row1-dc1"},
			},
		},
		{
			desc: "two domains are indexed by sorted name",
			interfaces: []TopologyInterface{
				domainInterface("domain-a", "nvl2-gp1-dc1"),
				domainInterface("domain-b", "nvl1-gp1-dc1"),
			},
			domains:    []NvlinkDomain{fullDomain, secondDomain},
			wantBlocks: []string{"nvl1-gp1-dc1", "nvl2-gp1-dc1"},
		},
		{
			desc: "uncabled interfaces and domainless devices are skipped",
			interfaces: []TopologyInterface{
				{ConnectedInterface: nil},
				{ConnectedInterface: &ConnectedInterface{Device: TopologyDevice{Name: "cpu-1"}}},
				domainInterface("domain-b", "nvl1-gp1-dc1"),
			},
			domains:    []NvlinkDomain{fullDomain, secondDomain},
			wantBlocks: []string{"nvl1-gp1-dc1"},
		},
		{
			desc:       "no domains in scope yields an empty topology",
			interfaces: []TopologyInterface{{ConnectedInterface: nil}},
			domains:    []NvlinkDomain{fullDomain},
			wantBlocks: []string{},
		},
		{
			desc:          "configured compute models replace the default set",
			interfaces:    []TopologyInterface{domainInterface("domain-c", "nvl3-gp1-dc1")},
			domains:       []NvlinkDomain{otherHardwareDomain},
			computeModels: []string{"Vera Rubin Compute Tray"},
			wantBlocks:    []string{"nvl3-gp1-dc1"},
			wantHostnames: map[string][]string{
				"nvl3-gp1-dc1": {"host1-nvl3-gp1-row1-dc1"},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.desc, func(t *testing.T) {
			mockServer := NewNautobotMockServer(t)
			server := mockServer.Start()
			defer mockServer.Close()
			mockServer.SetTopologyFixtures(tc.interfaces, tc.domains)

			m := newTopologyTestModule(t, server, &TopologyConfig{}, tc.computeModels...)
			syncTopology(t, m)

			top, err := m.GetTopologyCtx(t.Context())
			if err != nil {
				t.Fatalf("GetTopologyCtx() error = %v", err)
			}

			if len(top.Blocks) != len(tc.wantBlocks) {
				t.Fatalf("got %d blocks, want %d", len(top.Blocks), len(tc.wantBlocks))
			}
			for i, block := range top.Blocks {
				if block.Name != tc.wantBlocks[i] {
					t.Errorf("block %d name = %q, want %q", i, block.Name, tc.wantBlocks[i])
				}
				if block.DomainName != tc.wantBlocks[i] {
					t.Errorf("block %d domain name = %q, want %q", i, block.DomainName, tc.wantBlocks[i])
				}
				if block.Index != i {
					t.Errorf("block %d index = %d, want %d", i, block.Index, i)
				}
				want, ok := tc.wantHostnames[block.Name]
				if !ok {
					continue
				}
				if got := block.Hostnames(); !slices.Equal(got, want) {
					t.Errorf("block %s hostnames = %v, want %v", block.Name, got, want)
				}
				if block.Size != len(want) {
					t.Errorf("block %s size = %d, want %d", block.Name, block.Size, len(want))
				}
			}
		})
	}
}

// Nautobot returns nvlink_domain as a list, empty for a device in no domain.
// This body is trimmed from a captured response; decoding it into anything
// object-shaped fails outright, so the sync never reaches the assembly step.
const rawInterfacesResponse = `{"data": {"interfaces": [
  {"connected_interface": null},
  {"connected_interface": {"device": {"name": "gpu1-nvl2-gp1-row1-dc1", "serial": "", "device_type": {"model": "GB200 Compute Tray"}, "nvlink_domain": [{"id": "domain-a", "name": "nvl2-gp1-dc1"}]}}},
  {"connected_interface": {"device": {"name": "gpu1-nvl2-gp1-row1-dc1-dpu6", "serial": "", "device_type": {"model": "BlueField B3240"}, "nvlink_domain": [{"id": "domain-a", "name": "nvl2-gp1-dc1"}]}}},
  {"connected_interface": {"device": {"name": "cpu-1", "serial": "", "device_type": {"model": "SR675"}, "nvlink_domain": []}}}
]}}`

func TestTopology_ScopeFromWireFormat(t *testing.T) {
	mockServer := NewNautobotMockServer(t)
	server := mockServer.Start()
	defer mockServer.Close()
	mockServer.SetTopologyFixtures(nil, []NvlinkDomain{trayDomain("domain-a", "nvl2-gp1", "dc1", 18)})
	mockServer.SetRawInterfacesResponse(rawInterfacesResponse)

	m := newTopologyTestModule(t, server, &TopologyConfig{})
	syncTopology(t, m)

	top, err := m.GetTopologyCtx(t.Context())
	if err != nil {
		t.Fatalf("GetTopologyCtx() error = %v", err)
	}
	if len(top.Blocks) != 1 {
		t.Fatalf("got %d blocks, want 1", len(top.Blocks))
	}
	if got := top.Blocks[0].DomainName; got != "nvl2-gp1-dc1" {
		t.Errorf("domain name = %q, want nvl2-gp1-dc1", got)
	}
	if got := len(top.Blocks[0].Hostnames()); got != 18 {
		t.Errorf("got %d hostnames, want 18", got)
	}
}

// A rejected query is HTTP 200 with an errors key, which decodes into an
// empty scope — indistinguishable from a site with no NVLink hardware — so it
// must fail the sync rather than overwrite the table with nothing.
func TestTopology_GraphQLErrorFailsTheSync(t *testing.T) {
	mockServer := NewNautobotMockServer(t)
	server := mockServer.Start()
	defer mockServer.Close()
	mockServer.SetRawInterfacesResponse(
		`{"errors": [{"message": "Cannot query field \"nvlink_domain\" on type \"DeviceType\".", "locations": [{"line": 5, "column": 27}]}]}`)

	m := newTopologyTestModule(t, server, &TopologyConfig{})
	_, err := m.topology.fetchTopology(t.Context())
	if err == nil {
		t.Fatal("fetchTopology() returned nil error for a GraphQL errors response")
	}
	if !strings.Contains(err.Error(), "Cannot query field") {
		t.Errorf("error = %v, want the GraphQL message", err)
	}
}

// A GraphQL error names its failure in one of several fields depending on how
// the query died, so all of them have to survive into the message a human
// reads. A rejected query reports locations, a field that failed partway
// through reports path.
func TestGraphQLErrors(t *testing.T) {
	cases := []struct {
		desc string
		body string
		want string
	}{
		{
			desc: "a body with no errors key is not an error",
			body: `{"data": {"interfaces": []}}`,
		},
		{
			desc: "a body that is not json is left to the caller's decode",
			body: `<html>502 Bad Gateway</html>`,
		},
		{
			desc: "rejected query reports where in the query text it failed",
			body: `{"errors": [{"message": "Cannot query field \"moose\" on type \"DeviceType\".", "locations": [{"line": 5, "column": 27}]}]}`,
			want: `GraphQL error: Cannot query field "moose" on type "DeviceType". (line 5 column 27)`,
		},
		{
			desc: "field that failed mid-execution reports where in the result it failed",
			body: `{"data": {"interfaces": [null]}, "errors": [{"message": "timed out", "path": ["interfaces", 1, "connected_interface"]}]}`,
			want: "GraphQL error: timed out (path [interfaces 1 connected_interface])",
		},
		{
			desc: "server-defined extensions are passed through as received",
			body: `{"errors": [{"message": "denied", "extensions": {"code": "FORBIDDEN"}}]}`,
			want: `GraphQL error: denied (extensions {"code": "FORBIDDEN"})`,
		},
		{
			desc: "a message with nothing else stands alone",
			body: `{"errors": [{"message": "denied"}]}`,
			want: "GraphQL error: denied",
		},
		{
			desc: "every reported error is kept",
			body: `{"errors": [{"message": "first"}, {"message": "second"}]}`,
			want: "GraphQL error: first; second",
		},
	}

	for _, tc := range cases {
		t.Run(tc.desc, func(t *testing.T) {
			err := graphQLErrors([]byte(tc.body))
			if tc.want == "" {
				if err != nil {
					t.Fatalf("graphQLErrors() = %v, want nil", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("graphQLErrors() = nil, want %q", tc.want)
			}
			if err.Error() != tc.want {
				t.Errorf("graphQLErrors() = %q, want %q", err.Error(), tc.want)
			}
		})
	}
}

// hostRow is one stored per-host row, read back raw so a broken read path
// cannot hide a broken write.
type hostRow struct {
	DomainName string `db:"domain_name"`
	Hostname   string `db:"hostname"`
	Rack       string `db:"rack"`
	DataHall   string `db:"datahall"`
}

func readHostRows(t *testing.T, m *Module) []hostRow {
	t.Helper()
	rows, err := m.topology.pool.Query(t.Context(),
		"SELECT domain_name, hostname, rack, datahall FROM nautobot_topology_nodes ORDER BY domain_name, hostname")
	if err != nil {
		t.Fatalf("querying nautobot_topology_nodes: %v", err)
	}
	got, err := pgx.CollectRows(rows, pgx.RowToStructByName[hostRow])
	if err != nil {
		t.Fatalf("reading nautobot_topology_nodes: %v", err)
	}
	return got
}

// domainRow is one presence row the sync upserts into domains.
type domainRow struct {
	Name      string `db:"name"`
	ClusterID string `db:"cluster_id"`
	LastSeen  bool   `db:"last_seen"`
}

func TestTopology_SyncWritesBlocksAndDomains(t *testing.T) {
	mockServer := NewNautobotMockServer(t)
	server := mockServer.Start()
	defer mockServer.Close()
	mockServer.SetTopologyFixtures(
		[]TopologyInterface{
			domainInterface("domain-a", "nvl2-gp1-dc1"),
			domainInterface("domain-b", "nvl1-gp1-dc1"),
		},
		[]NvlinkDomain{
			{Id: "domain-a", Name: "nvl2-gp1-dc1", Members: []DcimDevice{
				rackedTrayMember("gpu1-nvl2-gp1-row1-dc1", "a04"),
				rackedTrayMember("gpu2-nvl2-gp1-row1-dc1", "a04"),
			}},
			trayDomain("domain-b", "nvl1-gp1", "dc1", 3),
		},
	)

	m := newTopologyTestModule(t, server, &TopologyConfig{})
	syncTopology(t, m)

	got := readHostRows(t, m)
	want := []hostRow{
		{DomainName: "nvl1-gp1-dc1", Hostname: "gpu1-nvl1-gp1-row1-dc1"},
		{DomainName: "nvl1-gp1-dc1", Hostname: "gpu2-nvl1-gp1-row1-dc1"},
		{DomainName: "nvl1-gp1-dc1", Hostname: "gpu3-nvl1-gp1-row1-dc1"},
		{DomainName: "nvl2-gp1-dc1", Hostname: "gpu1-nvl2-gp1-row1-dc1", Rack: "a04", DataHall: "dh-02"},
		{DomainName: "nvl2-gp1-dc1", Hostname: "gpu2-nvl2-gp1-row1-dc1", Rack: "a04", DataHall: "dh-02"},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("host rows = %v, want %v", got, want)
	}

	// The domains rows are the durable record of every domain ever seen.
	domainRows, err := m.topology.pool.Query(t.Context(),
		"SELECT name, cluster_id, last_seen_at IS NOT NULL AS last_seen FROM domains ORDER BY name")
	if err != nil {
		t.Fatalf("querying domains: %v", err)
	}
	domains, err := pgx.CollectRows(domainRows, pgx.RowToStructByName[domainRow])
	if err != nil {
		t.Fatalf("reading domains: %v", err)
	}

	seen := make([]string, 0, len(domains))
	for _, d := range domains {
		if d.ClusterID != "" {
			t.Errorf("domain %s cluster_id = %q, want empty", d.Name, d.ClusterID)
		}
		if !d.LastSeen {
			t.Errorf("domain %s has no last_seen_at", d.Name)
		}
		seen = append(seen, d.Name)
	}
	if want := []string{"nvl1-gp1-dc1", "nvl2-gp1-dc1"}; !slices.Equal(seen, want) {
		t.Errorf("domains = %v, want %v", seen, want)
	}
}

// The sync is an authoritative overwrite, so a domain Nautobot stopped listing
// stops answering lookups.
func TestTopology_SyncOverwritesPreviousBlocks(t *testing.T) {
	mockServer := NewNautobotMockServer(t)
	server := mockServer.Start()
	defer mockServer.Close()
	mockServer.SetTopologyFixtures(
		[]TopologyInterface{
			domainInterface("domain-a", "nvl2-gp1-dc1"),
			domainInterface("domain-b", "nvl1-gp1-dc1"),
		},
		[]NvlinkDomain{
			trayDomain("domain-a", "nvl2-gp1", "dc1", 2),
			trayDomain("domain-b", "nvl1-gp1", "dc1", 3),
		},
	)

	m := newTopologyTestModule(t, server, &TopologyConfig{})
	syncTopology(t, m)
	if got := len(readHostRows(t, m)); got != 5 {
		t.Fatalf("got %d host rows after the first sync, want 5", got)
	}

	mockServer.SetTopologyFixtures(
		[]TopologyInterface{domainInterface("domain-b", "nvl1-gp1-dc1")},
		[]NvlinkDomain{trayDomain("domain-b", "nvl1-gp1", "dc1", 3)},
	)
	syncTopology(t, m)

	got := readHostRows(t, m)
	if len(got) != 3 || got[0].DomainName != "nvl1-gp1-dc1" {
		t.Fatalf("got %v after the second sync, want only nvl1-gp1-dc1 hosts", got)
	}

	// The provider is strictly current: a departed host misses with the
	// sentinel everywhere. Attributing it is deliberately unsupported until
	// the departed-domain derivation is reworked off its slurm assumptions.
	top, err := m.GetTopologyCtx(t.Context())
	if err != nil {
		t.Fatalf("GetTopologyCtx() error = %v", err)
	}
	if len(top.Blocks) != 1 || top.Blocks[0].Name != "nvl1-gp1-dc1" {
		t.Fatalf("GetTopologyCtx() blocks = %v, want only nvl1-gp1-dc1", top.Blocks)
	}
	if _, hostErr := m.GetHostnamesInDomain(t.Context(), "gpu1-nvl2-gp1-row1-dc1"); !errors.Is(hostErr, topology.ErrNoDomainForHostname) {
		t.Errorf("GetHostnamesInDomain() for a departed host = %v, want ErrNoDomainForHostname", hostErr)
	}
	if _, nameErr := m.GetDomainName(t.Context(), "gpu1-nvl2-gp1-row1-dc1"); !errors.Is(nameErr, topology.ErrNoDomainForHostname) {
		t.Errorf("GetDomainName() for a departed host = %v, want ErrNoDomainForHostname", nameErr)
	}
}

// An empty snapshot over a populated table is more likely a transient glitch
// than a real decommission, so the write refuses it and the previous rows keep
// answering. An empty snapshot over an empty table stays a no-op.
func TestTopology_SyncRefusesEmptyOverwrite(t *testing.T) {
	mockServer := NewNautobotMockServer(t)
	server := mockServer.Start()
	defer mockServer.Close()

	// Empty over empty is fine: a site with no NVLink hardware syncs clean.
	mockServer.SetTopologyFixtures([]TopologyInterface{{ConnectedInterface: nil}}, nil)
	m := newTopologyTestModule(t, server, &TopologyConfig{})
	syncTopology(t, m)

	mockServer.SetTopologyFixtures(
		[]TopologyInterface{domainInterface("domain-a", "nvl2-gp1-dc1")},
		[]NvlinkDomain{trayDomain("domain-a", "nvl2-gp1", "dc1", 2)},
	)
	syncTopology(t, m)
	if got := len(readHostRows(t, m)); got != 2 {
		t.Fatalf("got %d host rows after the first sync, want 2", got)
	}

	mockServer.SetTopologyFixtures([]TopologyInterface{{ConnectedInterface: nil}}, nil)
	fetched, err := m.topology.fetchTopology(t.Context())
	if err != nil {
		t.Fatalf("fetchTopology() error = %v", err)
	}
	if _, writeErr := m.topology.writeTopologyToDB(t.Context(), *fetched); writeErr == nil || !strings.Contains(writeErr.Error(), "refusing to overwrite") {
		t.Fatalf("writeTopologyToDB() with an empty snapshot error = %v, want refusal", writeErr)
	}

	// The refused wipe leaves reads answering from the previous snapshot.
	if got := len(readHostRows(t, m)); got != 2 {
		t.Fatalf("got %d host rows after the refused sync, want 2", got)
	}
	name, err := m.GetDomainName(t.Context(), "gpu1-nvl2-gp1-row1-dc1")
	if err != nil {
		t.Fatalf("GetDomainName() after a refused sync error = %v", err)
	}
	if name != "nvl2-gp1-dc1" {
		t.Errorf("GetDomainName() after a refused sync = %q, want nvl2-gp1-dc1", name)
	}
	// A host the site never had still misses with the sentinel.
	if _, err := m.GetDomainName(t.Context(), "unrelated-host"); !errors.Is(err, topology.ErrNoDomainForHostname) {
		t.Errorf("GetDomainName() for a never-seen host = %v, want ErrNoDomainForHostname", err)
	}
}

// An outage fails the fetch before the write, so the table keeps answering;
// emptying it would make every lookup read as a skippable miss.
func TestTopology_SyncFailureLeavesPreviousRows(t *testing.T) {
	mockServer := NewNautobotMockServer(t)
	server := mockServer.Start()
	mockServer.SetTopologyFixtures(
		[]TopologyInterface{domainInterface("domain-a", "nvl2-gp1-dc1")},
		[]NvlinkDomain{trayDomain("domain-a", "nvl2-gp1", "dc1", 2)},
	)

	m := newTopologyTestModule(t, server, &TopologyConfig{})
	syncTopology(t, m)
	mockServer.Close()

	if _, err := m.topology.fetchTopology(t.Context()); err == nil {
		t.Fatal("fetchTopology() succeeded against a closed server, want error")
	}

	got, err := m.GetDomainName(t.Context(), "gpu1-nvl2-gp1-row1-dc1")
	if err != nil {
		t.Fatalf("GetDomainName() after a failed sync error = %v", err)
	}
	if got != "nvl2-gp1-dc1" {
		t.Errorf("GetDomainName() = %q, want nvl2-gp1-dc1", got)
	}
}

// Nautobot is contacted once per sync and never from a read path.
func TestTopology_ReadsDoNotContactNautobot(t *testing.T) {
	mockServer := NewNautobotMockServer(t)
	server := mockServer.Start()
	defer mockServer.Close()
	mockServer.SetTopologyFixtures(
		[]TopologyInterface{domainInterface("domain-a", "nvl2-gp1-dc1")},
		[]NvlinkDomain{trayDomain("domain-a", "nvl2-gp1", "dc1", 3)},
	)

	m := newTopologyTestModule(t, server, &TopologyConfig{})
	syncTopology(t, m)

	for _, hostname := range []string{
		"gpu1-nvl2-gp1-row1-dc1",
		"gpu2-nvl2-gp1-row1-dc1",
		"gpu3-nvl2-gp1-row1-dc1",
	} {
		if _, err := m.GetDomainName(t.Context(), hostname); err != nil {
			t.Fatalf("GetDomainName(%s) error = %v", hostname, err)
		}
	}
	if _, err := m.GetTopologyCtx(t.Context()); err != nil {
		t.Fatalf("GetTopologyCtx() error = %v", err)
	}

	if got := mockServer.InterfacesQueryCount(); got != 1 {
		t.Errorf("scope query ran %d times for one sync plus four reads, want 1", got)
	}
	if got := mockServer.DomainsQueryCount(); got != 1 {
		t.Errorf("membership query ran %d times for one sync plus four reads, want 1", got)
	}
}

func TestTopology_GetDomainName(t *testing.T) {
	cases := []struct {
		desc     string
		hostname string
		want     string
		wantErr  string
	}{
		{
			desc:     "member resolves to the name nautobot gave the domain",
			hostname: "gpu1-nvl2-gp1-row1-dc1",
			want:     "nvl2-gp1-dc1",
		},
		{
			// A hostname pattern would have answered confidently here;
			// membership does not list this machine.
			desc:     "hostname nautobot does not list names the hostname",
			hostname: "gpu9-nvl2-gp1-row1-dc1",
			wantErr:  `"gpu9-nvl2-gp1-row1-dc1"`,
		},
		{
			desc:     "hostname resolves nowhere",
			hostname: "unrelated-host",
			wantErr:  `"unrelated-host"`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.desc, func(t *testing.T) {
			mockServer := NewNautobotMockServer(t)
			server := mockServer.Start()
			defer mockServer.Close()
			mockServer.SetTopologyFixtures(
				[]TopologyInterface{domainInterface("domain-a", "nvl2-gp1-dc1")},
				[]NvlinkDomain{trayDomain("domain-a", "nvl2-gp1", "dc1", 2)},
			)

			m := newTopologyTestModule(t, server, &TopologyConfig{})
			syncTopology(t, m)

			got, err := m.GetDomainName(t.Context(), tc.hostname)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("GetDomainName() error = %v, want error containing %q", err, tc.wantErr)
				}
				// callers skip only on this sentinel
				if !errors.Is(err, topology.ErrNoDomainForHostname) {
					t.Fatalf("GetDomainName() error = %v, want errors.Is ErrNoDomainForHostname", err)
				}
				if _, locationErr := m.GetNodeLocation(t.Context(), tc.hostname); !errors.Is(locationErr, topology.ErrNoDomainForHostname) {
					t.Fatalf("GetNodeLocation() error = %v, want errors.Is ErrNoDomainForHostname", locationErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("GetDomainName() error = %v", err)
			}
			if got != tc.want {
				t.Errorf("GetDomainName() = %q, want %q", got, tc.want)
			}
		})
	}
}

// A database outage must not read as a per-hostname miss, or callers would skip
// every host and succeed empty.
func TestTopology_GetDomainNameQueryFailureIsNotAMiss(t *testing.T) {
	mockServer := NewNautobotMockServer(t)
	server := mockServer.Start()
	defer mockServer.Close()
	mockServer.SetTopologyFixtures(
		[]TopologyInterface{domainInterface("domain-a", "nvl2-gp1-dc1")},
		[]NvlinkDomain{trayDomain("domain-a", "nvl2-gp1", "dc1", 2)},
	)

	m := newTopologyTestModule(t, server, &TopologyConfig{})
	syncTopology(t, m)
	m.topology.pool.Close()

	_, err := m.GetDomainName(t.Context(), "gpu1-nvl2-gp1-row1-dc1")
	if err == nil {
		t.Fatal("GetDomainName() succeeded against a closed pool, want error")
	}
	if errors.Is(err, topology.ErrNoDomainForHostname) {
		t.Fatalf("GetDomainName() outage error = %v, must not wrap ErrNoDomainForHostname", err)
	}
}

func TestTopology_GetHostnamesInDomain(t *testing.T) {
	cases := []struct {
		desc     string
		hostname string
		want     []string
		wantErr  bool
	}{
		{
			desc:     "hostname is a domain member",
			hostname: "gpu1-nvl2-gp1-row1-dc1",
			want:     []string{"gpu1-nvl2-gp1-row1-dc1", "gpu2-nvl2-gp1-row1-dc1"},
		},
		{
			// The name matches the pattern and names a domain we hold, but
			// Nautobot does not list it as a member. Membership is the answer,
			// not the name, so this is an error rather than a widened lookup.
			desc:     "hostname is not a member of the domain its name suggests",
			hostname: "gpu9-nvl2-gp1-row1-dc1",
			wantErr:  true,
		},
		{
			desc:     "hostname resolves nowhere",
			hostname: "gpu1-nvl7-gp9-row1-dc1",
			wantErr:  true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.desc, func(t *testing.T) {
			mockServer := NewNautobotMockServer(t)
			server := mockServer.Start()
			defer mockServer.Close()
			mockServer.SetTopologyFixtures(
				[]TopologyInterface{domainInterface("domain-a", "nvl2-gp1-dc1")},
				[]NvlinkDomain{trayDomain("domain-a", "nvl2-gp1", "dc1", 2)},
			)

			m := newTopologyTestModule(t, server, &TopologyConfig{})
			syncTopology(t, m)

			got, err := m.GetHostnamesInDomain(t.Context(), tc.hostname)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("GetHostnamesInDomain() = %v, want error", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("GetHostnamesInDomain() error = %v", err)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("GetHostnamesInDomain() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestTopology_GetNodeLocation(t *testing.T) {
	mockServer := NewNautobotMockServer(t)
	server := mockServer.Start()
	defer mockServer.Close()
	// domain-a carries rack assignments; domain-b's members have none.
	racked := NvlinkDomain{Id: "domain-a", Name: "nvl2-gp1-dc1", Members: []DcimDevice{
		rackedTrayMember("gpu1-nvl2-gp1-row1-dc1", "a04"),
		rackedTrayMember("gpu2-nvl2-gp1-row1-dc1", "a05"),
	}}
	mockServer.SetTopologyFixtures(
		[]TopologyInterface{
			domainInterface("domain-a", "nvl2-gp1-dc1"),
			domainInterface("domain-b", "nvl1-gp1-dc1"),
		},
		[]NvlinkDomain{
			racked,
			trayDomain("domain-b", "nvl1-gp1", "dc1", 1),
		},
	)

	m := newTopologyTestModule(t, server, &TopologyConfig{})
	syncTopology(t, m)

	cases := []struct {
		desc     string
		hostname string
		want     topology.NodeLocation
	}{
		{
			desc:     "racked host resolves to its domain and rack",
			hostname: "gpu2-nvl2-gp1-row1-dc1",
			want:     topology.NodeLocation{NodeName: "gpu2-nvl2-gp1-row1-dc1", DomainName: "nvl2-gp1-dc1", RackName: "a05"},
		},
		{
			desc:     "host without a rack assignment resolves to its domain alone",
			hostname: "gpu1-nvl1-gp1-row1-dc1",
			want:     topology.NodeLocation{NodeName: "gpu1-nvl1-gp1-row1-dc1", DomainName: "nvl1-gp1-dc1"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.desc, func(t *testing.T) {
			got, err := m.GetNodeLocation(t.Context(), tc.hostname)
			if err != nil {
				t.Fatalf("GetNodeLocation() error = %v", err)
			}
			if got != tc.want {
				t.Errorf("GetNodeLocation() = %+v, want %+v", got, tc.want)
			}
		})
	}

	// The location must agree with the hierarchy for every in-topology host.
	hierarchy, err := m.GetTopologyHierarchyCtx(t.Context())
	if err != nil {
		t.Fatalf("GetTopologyHierarchyCtx() error = %v", err)
	}
	for _, domain := range hierarchy.Root().ChildrenOfType(topology.ScopeTypeDomain) {
		for _, hostname := range domain.DescendantNodeNames() {
			location, err := m.GetNodeLocation(t.Context(), hostname)
			if err != nil {
				t.Fatalf("GetNodeLocation(%s) error = %v", hostname, err)
			}
			if location.DomainName != domain.Name {
				t.Errorf("GetNodeLocation(%s).DomainName = %q, hierarchy has %q", hostname, location.DomainName, domain.Name)
			}
			if rack := domain.Child(topology.ScopeTypeRack, location.RackName); location.RackName != "" && rack == nil {
				t.Errorf("GetNodeLocation(%s).RackName = %q, missing from the hierarchy", hostname, location.RackName)
			}
		}
	}
}

func TestTopology_GetTopologyHierarchyCtx(t *testing.T) {
	mockServer := NewNautobotMockServer(t)
	server := mockServer.Start()
	defer mockServer.Close()
	// domain-a spans two racks (the nvl576 shape); domain-b's members carry no
	// rack assignment.
	multiRack := NvlinkDomain{Id: "domain-a", Name: "nvl2-gp1-dc1", Members: []DcimDevice{
		rackedTrayMember("gpu1-nvl2-gp1-row1-dc1", "a04"),
		rackedTrayMember("gpu2-nvl2-gp1-row1-dc1", "a04"),
		rackedTrayMember("gpu3-nvl2-gp1-row1-dc1", "a05"),
	}}
	mockServer.SetTopologyFixtures(
		[]TopologyInterface{
			domainInterface("domain-a", "nvl2-gp1-dc1"),
			domainInterface("domain-b", "nvl1-gp1-dc1"),
		},
		[]NvlinkDomain{
			multiRack,
			trayDomain("domain-b", "nvl1-gp1", "dc1", 3),
		},
	)

	m := newTopologyTestModule(t, server, &TopologyConfig{})
	syncTopology(t, m)

	hierarchy, err := m.GetTopologyHierarchyCtx(t.Context())
	if err != nil {
		t.Fatalf("GetTopologyHierarchyCtx() error = %v", err)
	}

	domains := hierarchy.Root().ChildrenOfType(topology.ScopeTypeDomain)
	if len(domains) != 2 {
		t.Fatalf("got %d domain scopes, want 2", len(domains))
	}

	// Racked hosts group under rack scopes inside their domain.
	domain := hierarchy.Root().Child(topology.ScopeTypeDomain, "nvl2-gp1-dc1")
	if domain == nil {
		t.Fatal("missing domain scope nvl2-gp1-dc1")
	}
	if got := domain.DescendantNodeNames(); len(got) != 3 {
		t.Errorf("domain nvl2-gp1-dc1 has %d nodes, want 3: %v", len(got), got)
	}
	racks := domain.ChildrenOfType(topology.ScopeTypeRack)
	if len(racks) != 2 {
		t.Fatalf("got %d rack scopes, want 2", len(racks))
	}
	rack := domain.Child(topology.ScopeTypeRack, "a04")
	if rack == nil {
		t.Fatal("missing rack scope a04")
	}
	if got := rack.DescendantNodeNames(); len(got) != 2 {
		t.Errorf("rack a04 has %d nodes, want 2: %v", len(got), got)
	}

	// Hosts Nautobot leaves without a rack hang directly off the domain.
	domain = hierarchy.Root().Child(topology.ScopeTypeDomain, "nvl1-gp1-dc1")
	if domain == nil {
		t.Fatal("missing domain scope nvl1-gp1-dc1")
	}
	if got := domain.DescendantNodeNames(); len(got) != 3 {
		t.Errorf("domain nvl1-gp1-dc1 has %d nodes, want 3: %v", len(got), got)
	}
	if racklessRacks := domain.ChildrenOfType(topology.ScopeTypeRack); len(racklessRacks) != 0 {
		t.Errorf("got %d rack scopes for rackless hosts, want 0", len(racklessRacks))
	}
}

func TestTopologyConfig_Validate(t *testing.T) {
	cases := []struct {
		desc    string
		cfg     *TopologyConfig
		wantErr string
	}{
		{
			desc: "absent topology config is valid",
			cfg:  nil,
		},
		{
			desc: "full config is valid",
			cfg:  &TopologyConfig{SyncInterval: "1h"},
		},
		{
			desc:    "invalid sync interval",
			cfg:     &TopologyConfig{SyncInterval: "forever"},
			wantErr: "invalid sync_interval",
		},
		{
			desc:    "non-positive sync interval",
			cfg:     &TopologyConfig{SyncInterval: "0s"},
			wantErr: "sync_interval must be positive",
		},
	}

	for _, tc := range cases {
		t.Run(tc.desc, func(t *testing.T) {
			_, err := tc.cfg.Validate()
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("Validate() error = %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("Validate() error = %v, want error containing %q", err, tc.wantErr)
			}
		})
	}
}

// Nothing upstream guarantees domain names unique or member lists
// duplicate-free, and dirty data must not wedge the sync. Same-named domains
// merge into one, matching how every reader keys domains by name.
func TestTopology_SyncSurvivesDuplicateNamesAndHostnames(t *testing.T) {
	mockServer := NewNautobotMockServer(t)
	server := mockServer.Start()
	defer mockServer.Close()

	first := trayDomain("domain-a", "nvl2-gp1", "dc1", 2)
	// Same name under a different Nautobot id, with one member listed twice.
	twin := NvlinkDomain{Id: "domain-b", Name: first.Name, Members: []DcimDevice{
		trayMember("gpu9-nvl2-gp1-row1-dc1"),
		trayMember("gpu9-nvl2-gp1-row1-dc1"),
	}}

	mockServer.SetTopologyFixtures(
		[]TopologyInterface{
			domainInterface("domain-a", first.Name),
			domainInterface("domain-b", twin.Name),
		},
		[]NvlinkDomain{first, twin},
	)

	m := newTopologyTestModule(t, server, &TopologyConfig{})
	syncTopology(t, m)

	if got := len(readHostRows(t, m)); got != 3 {
		t.Fatalf("got %d host rows, want 3 (duplicate member collapsed)", got)
	}
	name, err := m.GetDomainName(t.Context(), "gpu9-nvl2-gp1-row1-dc1")
	if err != nil {
		t.Fatalf("GetDomainName() error = %v", err)
	}
	if name != first.Name {
		t.Errorf("GetDomainName() = %q, want %q", name, first.Name)
	}
	hostnames, err := m.GetHostnamesInDomain(t.Context(), "gpu9-nvl2-gp1-row1-dc1")
	if err != nil {
		t.Fatalf("GetHostnamesInDomain() error = %v", err)
	}
	if len(hostnames) != 3 {
		t.Errorf("GetHostnamesInDomain() = %v, want the merged domain's 3 hosts", hostnames)
	}
}

// Wiring-only callers (schedule reconciliation, cmd/replay) construct with a
// nil pool; uses must fail with a clear error that is not a per-hostname miss.
func TestTopology_NilPoolErrorsAtUse(t *testing.T) {
	mockW := worker.NewMockWorker()
	mockS := mockstore.NewMockStore(mockstore.MockStoreData{})
	m, err := NewModule(
		&ModuleConfig{URL: "https://nautobot.example.com", Token: testToken, Vlans: []string{"909"}, TopologyConfig: &TopologyConfig{}},
		mockW, mockS, nil,
		func(context.Context, core.WorkflowExecutionRequest) (client.WorkflowRun, error) { return nil, nil },
		func(context.Context, *starlark.Function, map[string]any) (*scriptrt.ExecuteHandle, error) {
			return nil, nil
		},
	)
	if err != nil {
		t.Fatalf("NewModule() with topology and nil pool error = %v, want wiring-only construction to succeed", err)
	}

	if _, topErr := m.GetTopologyCtx(t.Context()); topErr == nil || !strings.Contains(topErr.Error(), "database pool") {
		t.Errorf("GetTopologyCtx() error = %v, want database pool error", topErr)
	}
	_, err = m.GetDomainName(t.Context(), "gpu1-nvl2-gp1-row1-dc1")
	if err == nil || !strings.Contains(err.Error(), "database pool") {
		t.Errorf("GetDomainName() error = %v, want database pool error", err)
	}
	if errors.Is(err, topology.ErrNoDomainForHostname) {
		t.Errorf("GetDomainName() nil-pool error = %v, must not wrap ErrNoDomainForHostname", err)
	}
	if _, err := m.topology.writeTopologyToDB(t.Context(), topologySnapshot{}); err == nil || !strings.Contains(err.Error(), "database pool") {
		t.Errorf("writeTopologyToDB() error = %v, want database pool error", err)
	}
}

func TestTopology_NotConfigured(t *testing.T) {
	mockServer := NewNautobotMockServer(t)
	server := mockServer.Start()
	defer mockServer.Close()

	m := newTopologyTestModule(t, server, nil)
	if m.HasTopology() {
		t.Fatal("HasTopology() = true without a topology config")
	}
	if _, err := m.GetTopologyCtx(t.Context()); err == nil {
		t.Error("GetTopologyCtx() returned nil error without a topology config")
	}
	if _, err := m.GetHostnamesInDomain(t.Context(), "gpu1-nvl2-gp1-row1-dc1"); err == nil {
		t.Error("GetHostnamesInDomain() returned nil error without a topology config")
	}
}

func seedTopologyRow(t *testing.T, m *Module, tenantUUID uuid.UUID, domain, hostname, rack string) {
	t.Helper()
	_, err := m.topology.pool.Exec(t.Context(), `
		INSERT INTO nautobot_topology_nodes (tenant_uuid, domain_name, hostname, rack)
		VALUES (@tenant_uuid, @domain_name, @hostname, @rack)`, pgx.NamedArgs{
		"tenant_uuid": tenantUUID,
		"domain_name": domain,
		"hostname":    hostname,
		"rack":        rack,
	})
	if err != nil {
		t.Fatalf("seed topology row %s: %v", hostname, err)
	}
}

func nodeLocations(t *testing.T, m *Module, hostnames ...string) map[string]topology.NodeLocation {
	t.Helper()
	got, err := m.GetNodeLocations(t.Context(), hostnames)
	if err != nil {
		t.Fatalf("GetNodeLocations() error = %v", err)
	}
	return got
}

func newLocationsTestModule(t *testing.T) *Module {
	t.Helper()
	mockServer := NewNautobotMockServer(t)
	server := mockServer.Start()
	t.Cleanup(mockServer.Close)
	return newTopologyTestModule(t, server, &TopologyConfig{})
}

func TestTopology_GetNodeLocationsReturnsPlacedHostsAndOmitsUnlisted(t *testing.T) {
	t.Parallel()
	m := newLocationsTestModule(t)
	seedTopologyRow(t, m, tenant.DefaultTenantUUID, "dom-1", "host-a", "rack-1")
	seedTopologyRow(t, m, tenant.DefaultTenantUUID, "dom-1", "host-b", "")
	seedTopologyRow(t, m, tenant.DefaultTenantUUID, "dom-2", "host-unasked", "rack-9")

	got := nodeLocations(t, m, "host-a", "host-b", "host-unlisted")
	want := map[string]topology.NodeLocation{
		"host-a": {NodeName: "host-a", DomainName: "dom-1", RackName: "rack-1"},
		"host-b": {NodeName: "host-b", DomainName: "dom-1"},
	}
	if !maps.Equal(got, want) {
		t.Errorf("GetNodeLocations() = %+v, want %+v (an unlisted hostname is absent)", got, want)
	}
}

// Every reader must place a host Nautobot lists in two domains in the same one
func TestTopology_ReadersAgreeOnAHostListedInTwoDomains(t *testing.T) {
	t.Parallel()
	m := newLocationsTestModule(t)
	seedTopologyRow(t, m, tenant.DefaultTenantUUID, "dom-b", "host-a", "rack-b")
	seedTopologyRow(t, m, tenant.DefaultTenantUUID, "dom-a", "host-a", "rack-a")
	// Only dom-b lists host-b, so dom-b's member list differs from dom-a's
	seedTopologyRow(t, m, tenant.DefaultTenantUUID, "dom-b", "host-b", "rack-b")
	ctx := t.Context()

	domain, err := m.topology.getDomainName(ctx, "host-a")
	if err != nil || domain != "dom-a" {
		t.Errorf("getDomainName() = %q, %v, want dom-a", domain, err)
	}
	location, err := m.topology.getNodeLocation(ctx, "host-a")
	if want := (topology.NodeLocation{NodeName: "host-a", DomainName: "dom-a", RackName: "rack-a"}); err != nil || location != want {
		t.Errorf("getNodeLocation() = %+v, %v, want %+v", location, err, want)
	}
	batch, err := m.GetNodeLocations(ctx, []string{"host-a", "host-b"})
	if want := map[string]topology.NodeLocation{
		"host-a": {NodeName: "host-a", DomainName: "dom-a", RackName: "rack-a"},
		"host-b": {NodeName: "host-b", DomainName: "dom-b", RackName: "rack-b"},
	}; err != nil || !maps.Equal(batch, want) {
		t.Errorf("GetNodeLocations() = %+v, %v, want %+v", batch, err, want)
	}
	locations, err := m.topology.getNodeLocations(ctx)
	if want := []topology.NodeLocation{
		{NodeName: "host-a", DomainName: "dom-a", RackName: "rack-a"},
		{NodeName: "host-b", DomainName: "dom-b", RackName: "rack-b"},
	}; err != nil || !slices.Equal(locations, want) {
		t.Errorf("getNodeLocations() = %+v, %v, want %+v", locations, err, want)
	}
	members, err := m.topology.getHostnamesInDomain(ctx, "host-a")
	if err != nil || !slices.Equal(members, []string{"host-a"}) {
		t.Errorf("getHostnamesInDomain() = %v, %v, want [host-a] from dom-a", members, err)
	}
	if got, want := nodeLocations(t, m, "host-a")["host-a"], (topology.NodeLocation{NodeName: "host-a", DomainName: "dom-a", RackName: "rack-a"}); got != want {
		t.Errorf("GetNodeLocations()[host-a] = %+v, want %+v", got, want)
	}
}

func TestTopology_GetNodeLocationsIsTenantScoped(t *testing.T) {
	t.Parallel()
	m := newLocationsTestModule(t)
	// a listed host keeps this tenant's topology synced, so the miss below is the tenant filter's
	seedTopologyRow(t, m, tenant.DefaultTenantUUID, "dom-1", "host-unrelated", "rack-1")
	seedTopologyRow(t, m, uuid.New(), "dom-other", "host-a", "rack-other")

	if got := nodeLocations(t, m, "host-a"); len(got) != 0 {
		t.Errorf("GetNodeLocations() = %+v, want another tenant's topology invisible", got)
	}
}

func TestTopology_GetNodeLocationsEmptyTableIsAnEmptyMapNotAnError(t *testing.T) {
	t.Parallel()
	m := newLocationsTestModule(t)

	if got := nodeLocations(t, m, "host-a"); got == nil || len(got) != 0 {
		t.Errorf("GetNodeLocations() = %+v, want an empty map for a tenant with no topology rows", got)
	}
}

func TestTopology_GetNodeLocationsNoMatchInASyncedTopologyIsNotAnError(t *testing.T) {
	t.Parallel()
	m := newLocationsTestModule(t)
	seedTopologyRow(t, m, tenant.DefaultTenantUUID, "dom-1", "host-a", "rack-1")

	got := nodeLocations(t, m, "host-unknown")
	if got == nil || len(got) != 0 {
		t.Errorf("GetNodeLocations() = %+v, want an empty map for unknown hostnames", got)
	}
}

func TestTopology_GetNodeLocationsNotConfigured(t *testing.T) {
	t.Parallel()
	m := &Module{}
	if _, err := m.GetNodeLocations(t.Context(), []string{"host-a"}); !errors.Is(err, topology.ErrRackNamingNotConfigured) {
		t.Errorf("GetNodeLocations() error = %v, want ErrRackNamingNotConfigured", err)
	}
}

// An empty request must answer nothing rather than read the whole tenant
func TestTopology_GetNodeLocationsEmptyRequestAnswersNothing(t *testing.T) {
	t.Parallel()
	m := newLocationsTestModule(t)
	seedTopologyRow(t, m, tenant.DefaultTenantUUID, "dom-1", "host-a", "rack-1")

	for _, hostnames := range [][]string{nil, {}} {
		if got := nodeLocations(t, m, hostnames...); got == nil || len(got) != 0 {
			t.Errorf("GetNodeLocations(%v) = %+v, want an empty map", hostnames, got)
		}
	}
}

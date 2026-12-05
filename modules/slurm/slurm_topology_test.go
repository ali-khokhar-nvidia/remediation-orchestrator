// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/commandtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	topo "github.com/dsx-ai-factory/remediation-orchestrator/sdk/topology"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// expandPattern expands a slurm node pattern into a sorted hostname slice for test use.
func expandPattern(t *testing.T, pattern string) []string {
	t.Helper()
	hostnames, err := enumeratePattern(pattern, 0, "")
	if err != nil {
		t.Fatalf("expandPattern(%q): %v", pattern, err)
	}
	return hostnames
}

// makeTestBlock constructs a Block with all fields set, for use in tests that need
// NodePattern and DomainName alongside the hostname list.
func makeTestBlock(index int, name, nodePattern, domainName string, hostnames []string) *Block {
	b := NewBlock(index, name, nodePattern, hostnames)
	b.DomainName = domainName
	return b
}

func TestParseBlockString(t *testing.T) {
	type testCase struct {
		name        string
		input       string
		wantName    string
		wantIndex   int
		wantSize    int
		wantPattern string
		expectErr   bool
		mustContain []string
	}

	tests := []testCase{
		{
			name:        "happy path",
			input:       "BlockName=block001 BlockIndex=0 Nodes=nvl72011-T[01-08,10-18] BlockSize=16",
			wantName:    "block001",
			wantIndex:   0,
			wantSize:    16,
			wantPattern: "nvl72011-T[01-08,10-18]",
			mustContain: []string{"nvl72011-T01", "nvl72011-T18"},
		},
		{
			name:      "empty node pattern",
			input:     "BlockName=block001 BlockIndex=0 Nodes= BlockSize=16",
			expectErr: true,
		},
		{
			name:      "zero block size",
			input:     "BlockName=block001 BlockIndex=0 Nodes=nvl72011-T[01-08] BlockSize=0",
			expectErr: true,
		},
		{
			name:      "empty node pattern and zero size",
			input:     "BlockName=block001 BlockIndex=0 Nodes= BlockSize=0",
			expectErr: true,
		},
		{
			name:      "missing block name",
			input:     "BlockIndex=0 Nodes=nvl72011-T[01-08] BlockSize=16",
			expectErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			block, err := ParseBlockString(tc.input)

			if tc.expectErr {
				assert.Error(t, err)
				return
			}

			assert.NoError(t, err)
			assert.Equal(t, tc.wantName, block.Name)
			assert.Equal(t, tc.wantIndex, block.Index)
			assert.Equal(t, tc.wantSize, block.Size)
			assert.Equal(t, tc.wantPattern, block.NodePattern)

			for _, node := range tc.mustContain {
				assert.True(t, block.ContainsNode(node), "block should contain %s", node)
			}
		})
	}
}

func TestBlock_ContainsNode(t *testing.T) {
	type testCase struct {
		name        string
		block       *Block
		contains    []string
		notContains []string
	}

	tests := []testCase{
		{
			name:        "empty block",
			block:       &Block{},
			notContains: []string{"node0", "node1", "node2"},
		},
		{
			name:     "single node",
			block:    NewBlock(0, "", "", expandPattern(t, "node0")),
			contains: []string{"node0"},
		},
		{
			name:        "single range",
			block:       NewBlock(0, "", "", expandPattern(t, "node[0-2]")),
			contains:    []string{"node0", "node1", "node2"},
			notContains: []string{"node3", "node4", "node5", "foo"},
		},
		{
			name:        "multiple ranges",
			block:       NewBlock(0, "", "", expandPattern(t, "node[0-2]-[4-5]")),
			contains:    []string{"node0-4", "node0-5", "node1-4", "node1-5", "node2-4", "node2-5"},
			notContains: []string{"node3", "node4", "node5", "node0-6"},
		},
		{
			name:        "range with specific one-off value",
			block:       NewBlock(0, "", "", expandPattern(t, "node[0-2,128]")),
			contains:    []string{"node0", "node1", "node2", "node128"},
			notContains: []string{"node3", "node4", "node5", "foo"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			for _, node := range tc.contains {
				assert.True(t, tc.block.ContainsNode(node))
			}
			for _, node := range tc.notContains {
				assert.False(t, tc.block.ContainsNode(node))
			}
		})
	}
}

func TestModule_syncTopology(t *testing.T) {
	tests := []struct {
		name                 string
		mockScontrolOutput   string
		mockScontrolError    error
		mockScontrolExitCode int
		expectedBlocks       []*Block
		expectErr            bool
		rackNamingConfig     *RackNamingConfig
		topologyName         string
	}{
		{
			name:         "named topology - topology name is passed to scontrol",
			topologyName: "batch",
			mockScontrolOutput: `
				BlockName=block037 BlockIndex=0 Nodes=nvl72d037-T[01-18] BlockSize=18
				BlockName=block003 BlockIndex=1 Nodes=nvl72d003-T[01-15,17-18] BlockSize=18
			`,
			mockScontrolExitCode: 0,
			expectedBlocks: []*Block{
				{Name: "block037", Index: 0, Size: 18, NodePattern: "nvl72d037-T[01-18]", DomainName: "nvl72d037"},
				{Name: "block003", Index: 1, Size: 18, NodePattern: "nvl72d003-T[01-15,17-18]", DomainName: "nvl72d003"},
			},
			rackNamingConfig: &RackNamingConfig{
				NodeIDPattern:       "(nvl72d\\d+)-T(\\d+)",
				RackNameMatchGroup:  1,
				NodeIndexMatchGroup: 2,
				NodesPerRack:        18,
			},
		},
		{
			name: "successful topology sync",
			mockScontrolOutput: `
			BlockName=block001 BlockIndex=0 Nodes=nvl72011-T[01-08,10-18] BlockSize=16
			BlockName=block002 BlockIndex=1 Nodes=nvl72011-T[19-26] BlockSize=8
			`,
			mockScontrolExitCode: 0,
			expectedBlocks: []*Block{
				{Name: "block001", Index: 0, Size: 16, NodePattern: "nvl72011-T[01-08,10-18]"},
				{Name: "block002", Index: 1, Size: 8, NodePattern: "nvl72011-T[19-26]"},
			},
		},
		{
			name: "aggregated topology summary is excluded from rack blocks",
			mockScontrolOutput: `
				BlockName=block001 BlockIndex=0 Nodes=fabric002-R01-T[01-04] BlockSize=4
				BlockName=block002 BlockIndex=1 Nodes=fabric002-R02-T[01-04] BlockSize=4
				AggregatedBlock=block[001-002] BlockIndex=2 Nodes=fabric002-R01-T[01-04],fabric002-R02-T[01-04] BlockSize=8
			`,
			mockScontrolExitCode: 0,
			expectedBlocks: []*Block{
				{Name: "block001", Index: 0, Size: 4, NodePattern: "fabric002-R01-T[01-04]", DomainName: "fabric002"},
				{Name: "block002", Index: 1, Size: 4, NodePattern: "fabric002-R02-T[01-04]", DomainName: "fabric002"},
			},
			rackNamingConfig: &RackNamingConfig{
				NodeIDPattern:        `^((fabric[0-9]+)-R[0-9]+)-T([0-9]+)$`,
				DomainNameMatchGroup: 2,
				RackNameMatchGroup:   1,
				NodeIndexMatchGroup:  3,
				NodesPerRack:         4,
			},
		},
		{
			name: "real OCI topology snippet",
			mockScontrolOutput: `
				BlockName=block001 BlockIndex=0 Nodes=nvl72011-T[01-08,10-18] BlockSize=16
				BlockName=block002 BlockIndex=1 Nodes=nvl72043-T[02,09,14],fake[00001-00013] BlockSize=16
				BlockName=block003 BlockIndex=2 Nodes=nvl72102-T[01-18] BlockSize=16
			`,
			mockScontrolExitCode: 0,
			expectedBlocks: []*Block{
				{Name: "block001", Index: 0, Size: 16, NodePattern: "nvl72011-T[01-08,10-18]"},
				{Name: "block002", Index: 1, Size: 16, NodePattern: "nvl72043-T[02,09,14],fake[00001-00013]"},
				{Name: "block003", Index: 2, Size: 16, NodePattern: "nvl72102-T[01-18]"},
			},
		},
		{
			name:              "scontrol command fails",
			mockScontrolError: fmt.Errorf("connection failed"),
			expectErr:         true,
		},
		{
			name:                 "scontrol returns non-zero exit code",
			mockScontrolOutput:   "error: no topology found",
			mockScontrolExitCode: 1,
			expectErr:            true,
		},
		{
			name: "rack naming - empty block pattern",
			mockScontrolOutput: `
				BlockName=block001 BlockIndex=0 Nodes= BlockSize=0
			`,
			mockScontrolExitCode: 0,
			expectErr:            true,
		},
		{
			name: "rack naming happy path - hostname matches pattern",
			mockScontrolOutput: `
				BlockName=block001 BlockIndex=0 Nodes=nvl72011-T[01-08] BlockSize=8
				BlockName=block002 BlockIndex=1 Nodes=nvl72011-T[09-16] BlockSize=8
			`,
			mockScontrolExitCode: 0,
			expectedBlocks: []*Block{
				{Name: "block001", Index: 0, Size: 8, NodePattern: "nvl72011-T[01-08]", DomainName: "nvl72011"},
				{Name: "block002", Index: 1, Size: 8, NodePattern: "nvl72011-T[09-16]", DomainName: "nvl72011"},
			},
			rackNamingConfig: &RackNamingConfig{
				NodeIDPattern:       "(nvl\\d+)-T(\\d+)",
				RackNameMatchGroup:  1,
				NodeIndexMatchGroup: 2,
				NodesPerRack:        18,
			},
		},
		{
			name: "rack naming - hostname doesn't match pattern, DomainName stays empty",
			mockScontrolOutput: `
				BlockName=block001 BlockIndex=0 Nodes=different-pattern[01-08] BlockSize=8
			`,
			mockScontrolExitCode: 0,
			expectedBlocks: []*Block{
				{Name: "block001", Index: 0, Size: 8, NodePattern: "different-pattern[01-08]", DomainName: ""},
			},
			rackNamingConfig: &RackNamingConfig{
				NodeIDPattern:       "(nvl\\d+)-T(\\d+)",
				RackNameMatchGroup:  1,
				NodeIndexMatchGroup: 2,
				NodesPerRack:        18,
			},
		},
		{
			name: "rack naming - no configuration, DomainName stays empty",
			mockScontrolOutput: `
				BlockName=block001 BlockIndex=0 Nodes=nvl72011-T[01-08] BlockSize=8
			`,
			mockScontrolExitCode: 0,
			expectedBlocks: []*Block{
				{Name: "block001", Index: 0, Size: 8, NodePattern: "nvl72011-T[01-08]", DomainName: ""},
			},
		},
		{
			name: "rack naming - mixed blocks, some match and some don't",
			mockScontrolOutput: `
				BlockName=block001 BlockIndex=0 Nodes=nvl72011-T[01-04] BlockSize=4
				BlockName=block002 BlockIndex=1 Nodes=other-host[01-04] BlockSize=4
				BlockName=block003 BlockIndex=2 Nodes=nvl72043-T[01-04] BlockSize=4
			`,
			mockScontrolExitCode: 0,
			expectedBlocks: []*Block{
				{Name: "block001", Index: 0, Size: 4, NodePattern: "nvl72011-T[01-04]", DomainName: "nvl72011"},
				{Name: "block002", Index: 1, Size: 4, NodePattern: "other-host[01-04]", DomainName: ""},
				{Name: "block003", Index: 2, Size: 4, NodePattern: "nvl72043-T[01-04]", DomainName: "nvl72043"},
			},
			rackNamingConfig: &RackNamingConfig{
				NodeIDPattern:       "(nvl\\d+)-T(\\d+)",
				RackNameMatchGroup:  1,
				NodeIndexMatchGroup: 2,
				NodesPerRack:        18,
			},
		},
		{
			name: "rack naming - block with leading non-matching hostnames (fake placeholders)",
			mockScontrolOutput: `
				BlockName=block001 BlockIndex=0 Nodes=nvl72011-T[01-16],fake[00001-00002] BlockSize=18
			`,
			mockScontrolExitCode: 0,
			expectedBlocks: []*Block{
				{Name: "block001", Index: 0, Size: 18, NodePattern: "nvl72011-T[01-16],fake[00001-00002]", DomainName: "nvl72011"},
			},
			rackNamingConfig: &RackNamingConfig{
				NodeIDPattern:       "(nvl\\d+)-T(\\d+)",
				RackNameMatchGroup:  1,
				NodeIndexMatchGroup: 2,
				NodesPerRack:        18,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pool := dbtest.NewMaestroTestDB(t)
			clusterID := "test-cluster"
			setupSlurmTestData(t, pool, clusterID)

			expectedTopologyArgs := []string{"show", "topology"}
			if tc.topologyName != "" {
				expectedTopologyArgs = append(expectedTopologyArgs, tc.topologyName)
			}
			mockCommand := commandtest.NewMockCommandExecutor(map[commandtest.MockExecuteCommandArgs]*commandtest.MockCommandResponse{
				commandtest.NewMockExecuteCommandArgs(command.ExecuteCommandArgs{
					NodeID:  "test-node-001",
					Command: "sudo $(which scontrol)",
					Args:    expectedTopologyArgs,
				}): {
					Result: &command.ExecuteCommandResult{
						ExitCode: tc.mockScontrolExitCode,
						Stdout:   tc.mockScontrolOutput,
						Stderr:   "",
					},
					Error: tc.mockScontrolError,
				},
			})

			module := &Module{
				command:      mockCommand,
				clusterID:    clusterID,
				useSudo:      true,
				topologyName: tc.topologyName,
				sa: &slurmActivities{
					pool: pool,
				},
				noderegistry: &noderegistry.MockNodeRegistry{
					Nodes: []*noderegistry.DatacenterNode{
						{
							DatacenterNodeID: "test-node-001",
							ClusterID:        clusterID,
							Hostname:         "test-host-001",
							Identifiers: map[string]*noderegistry.SystemNodeIdentifier{
								"slurm": {SystemNodeID: "test-node-001"},
							},
						},
					},
				},
			}

			if tc.rackNamingConfig != nil {
				module.rackNamingConfig = *tc.rackNamingConfig
			}

			module.getNodesWithPaginationFn = temporalutil.RegisterActivity(
				worker.NewMockWorker(),
				"slurm", "get_nodes_with_pagination",
				module.sa.getNodesWithPagination,
				temporalutil.DefaultFastTimeout,
			)

			testSuite := &testsuite.WorkflowTestSuite{}
			env := testSuite.NewTestWorkflowEnvironment()
			env.RegisterActivityWithOptions(module.sa.getNodesWithPagination, activity.RegisterOptions{
				Name: "slurm/get_nodes_with_pagination",
			})
			env.RegisterActivityWithOptions(module.writeTopologyToDB, activity.RegisterOptions{
				Name: "slurm/write_topology_to_db",
			})
			module.writeTopologyToDbFn = temporalutil.RegisterActivity(
				worker.NewMockWorker(),
				"slurm", "write_topology_to_db",
				module.writeTopologyToDB,
				temporalutil.DefaultFastTimeout,
			)
			env.RegisterWorkflow(module.syncTopology)
			env.ExecuteWorkflow(module.syncTopology)

			err := env.GetWorkflowError()
			if tc.expectErr {
				assert.Error(t, err)
				return
			}

			assert.NoError(t, err)

			topology, err := module.GetTopologyCtx(t.Context())
			assert.NoError(t, err)
			assert.Len(t, topology.Blocks, len(tc.expectedBlocks))

			for i, expected := range tc.expectedBlocks {
				actual := topology.Blocks[i]
				assert.Equal(t, expected.Name, actual.Name, "block %d name mismatch", i)
				assert.Equal(t, expected.Index, actual.Index, "block %d index mismatch", i)
				assert.Equal(t, expected.Size, actual.Size, "block %d size mismatch", i)
				assert.Equal(t, expected.NodePattern, actual.NodePattern, "block %d node pattern mismatch", i)
				assert.Equal(t, expected.DomainName, actual.DomainName, "block %d domain name mismatch", i)
				assert.Equal(t, expandPattern(t, expected.NodePattern), actual.Hostnames(), "block %d hostnames mismatch", i)

				if expected.DomainName != "" {
					assert.Equal(t, expected.DomainName, actual.DisplayName(), "block %d DisplayName should return DomainName when set", i)
				} else {
					assert.Equal(t, expected.NodePattern, actual.DisplayName(), "block %d DisplayName should fall back to NodePattern when DomainName is empty", i)
				}
			}

			expectedDomains := make(map[string]struct{})
			for _, b := range tc.expectedBlocks {
				if b.DomainName != "" {
					expectedDomains[b.DomainName] = struct{}{}
				}
			}
			var domainCount int
			err = pool.QueryRow(t.Context(),
				`SELECT COUNT(*) FROM domains WHERE cluster_id = $1`, "test-cluster").Scan(&domainCount)
			require.NoError(t, err)
			assert.Equal(t, len(expectedDomains), domainCount,
				"domains table should be auto-populated with deduped DomainName values")
		})
	}
}

// populate the database with test data so that GetAvailableNode() can find something
func setupSlurmTestData(t *testing.T, pool *pgxpool.Pool, clusterID string) {
	ctx := context.Background()

	_, err := pool.Exec(ctx, `
        INSERT INTO slurm_nodes (cluster_id, node_id, scontrol_state, reason, stale, reason_changed_at, last_busy_at)
        VALUES
            ($1, 'test-node-001', ARRAY['IDLE'], '', false, now(), now()),
            ($1, 'test-node-002', ARRAY['DOWN'], '', false, now(), now()),
            ($1, 'test-node-003', ARRAY['DOWN'], 'maintenance', false, now(), now())
    `, clusterID)
	require.NoError(t, err)

	_, err = pool.Exec(ctx, `
        INSERT INTO slurm_partitions (cluster_id, name)
        VALUES
            ($1, 'compute'),
            ($1, 'gpu')
        ON CONFLICT (tenant_uuid, cluster_id, name) DO NOTHING
    `, clusterID)
	require.NoError(t, err)

	_, err = pool.Exec(ctx, `
        INSERT INTO slurm_nodes_partitions (cluster_id, node_id, partition_name)
        VALUES
            ($1, 'test-node-001', 'compute'),
            ($1, 'test-node-002', 'compute'),
            ($1, 'test-node-003', 'compute')
    `, clusterID)
	require.NoError(t, err)
}

func TestBlock_DisplayName(t *testing.T) {
	tests := []struct {
		name            string
		block           *Block
		expectedDisplay string
	}{
		{
			name:            "DomainName is set - returns DomainName",
			block:           &Block{Name: "block001", DomainName: "nvl72011"},
			expectedDisplay: "nvl72011",
		},
		{
			name:            "DomainName not set - falls back to NodePattern",
			block:           &Block{Name: "block002", NodePattern: "other-host[01-16]"},
			expectedDisplay: "other-host[01-16]",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expectedDisplay, tc.block.DisplayName())
		})
	}
}

func TestTopology_FindBlockForHostname(t *testing.T) {
	b1 := NewBlock(0, "block001", "nvl72011-T[01-08,10-18]", expandPattern(t, "nvl72011-T[01-08,10-18]"))
	b2 := NewBlock(1, "block002", "nvl72011-T[09-18]", expandPattern(t, "nvl72011-T[09-18]"))
	testTopology := &Topology{
		Blocks: []*Block{b1, b2},
	}

	tests := []struct {
		name         string
		hostname     string
		wantBlockIdx int
		expectErr    bool
	}{
		{name: "happy path", hostname: "nvl72011-T01", wantBlockIdx: 0},
		{name: "happy path 2", hostname: "nvl72011-T09", wantBlockIdx: 1},
		{name: "not found", hostname: "nvl72011-T00", expectErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			block, err := testTopology.FindBlockForHostname(tc.hostname)
			if tc.expectErr {
				assert.Error(t, err)
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tc.wantBlockIdx, block.Index)
		})
	}
}

func TestModule_GetHostnamesInDomain(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	clusterID := "test-cluster"

	_, err := pool.Exec(ctx,
		"INSERT INTO slurm_topology_blocks (cluster_id, index, name, pattern, size) VALUES ($1, $2, $3, $4, $5)",
		clusterID, 0, "block001", "nvl72011-T[01-08]", 8)
	require.NoError(t, err)

	_, err = pool.Exec(ctx,
		"INSERT INTO slurm_topology_blocks (cluster_id, index, name, pattern, size) VALUES ($1, $2, $3, $4, $5)",
		clusterID, 1, "block002", "nvl72012-T[01-16],fake[00001-00002]", 18)
	require.NoError(t, err)

	_, err = pool.Exec(ctx,
		"INSERT INTO slurm_topology_blocks (cluster_id, index, name, pattern, size) VALUES ($1, $2, $3, $4, $5)",
		clusterID, 2, "block003", "nvl72011-T[09-16]", 8)
	if err != nil {
		t.Fatalf("insert block003: %v", err)
	}

	module := &Module{
		sa:        &slurmActivities{pool: pool},
		clusterID: clusterID,
		rackNamingConfig: RackNamingConfig{
			NodeIDPattern:       "(nvl\\d+)-T(\\d+)",
			RackNameMatchGroup:  1,
			NodeIndexMatchGroup: 2,
			NodesPerRack:        18,
		},
	}

	tests := []struct {
		name      string
		hostname  string
		wantLen   int
		expectErr bool
	}{
		{name: "hostname in topology", hostname: "nvl72011-T01", wantLen: 8},
		{name: "hostname not in topology, domain regex matches existing block", hostname: "nvl72011-T99", wantLen: 8},
		{name: "hostname matches regex but no block has that domain", hostname: "nvl99999-T01", expectErr: true},
		{name: "hostname doesn't match regex at all", hostname: "unknown-host", expectErr: true},
		{name: "block padded with fake placeholders excludes fakes", hostname: "nvl72012-T01", wantLen: 16},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			hostnames, err := module.GetHostnamesInDomain(ctx, tc.hostname)
			if tc.expectErr {
				assert.Error(t, err)
				return
			}
			assert.NoError(t, err)
			assert.Len(t, hostnames, tc.wantLen)
		})
	}
}

func TestModule_GetHostnamesInHierarchicalDomain(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)
	const clusterID = "test-cluster"

	blocks := []struct {
		index   int
		name    string
		pattern string
		size    int
	}{
		{index: 0, name: "block-a-1", pattern: "domain-a-rack-01-node-[01-02]", size: 2},
		{index: 1, name: "block-a-2", pattern: "domain-a-rack-02-node-[01-02]", size: 2},
		{index: 2, name: "block-b-1", pattern: "domain-b-rack-01-node-[01-02]", size: 2},
		{index: 3, name: "block-mixed", pattern: "domain-a-rack-03-node-01,domain-b-rack-02-node-01", size: 2},
	}
	for _, block := range blocks {
		_, err := pool.Exec(ctx,
			"INSERT INTO slurm_topology_blocks (cluster_id, index, name, pattern, size) VALUES ($1, $2, $3, $4, $5)",
			clusterID, block.index, block.name, block.pattern, block.size)
		if err != nil {
			t.Fatalf("insert topology block %s: %v", block.name, err)
		}
	}

	module := &Module{
		sa:        &slurmActivities{pool: pool},
		clusterID: clusterID,
		rackNamingConfig: RackNamingConfig{
			NodeIDPattern:        `^(domain-[a-z]+)-(rack-[0-9]+)-node-([0-9]+)$`,
			DomainNameMatchGroup: 1,
			RackNameMatchGroup:   2,
			NodeIndexMatchGroup:  3,
			NodesPerRack:         2,
		},
	}

	tests := []struct {
		name     string
		hostname string
		want     []string
	}{
		{
			name:     "domain spans blocks",
			hostname: "domain-a-rack-01-node-01",
			want: []string{
				"domain-a-rack-01-node-01",
				"domain-a-rack-01-node-02",
				"domain-a-rack-02-node-01",
				"domain-a-rack-02-node-02",
				"domain-a-rack-03-node-01",
			},
		},
		{
			name:     "mixed block uses hostname domain",
			hostname: "domain-b-rack-02-node-01",
			want: []string{
				"domain-b-rack-01-node-01",
				"domain-b-rack-01-node-02",
				"domain-b-rack-02-node-01",
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			hostnames, err := module.GetHostnamesInDomain(ctx, tc.hostname)
			if err != nil {
				t.Fatalf("GetHostnamesInDomain() error = %v", err)
			}
			if !slices.Equal(hostnames, tc.want) {
				t.Fatalf("GetHostnamesInDomain() = %v, want %v", hostnames, tc.want)
			}
		})
	}
}

func insertSlurmNodes(t *testing.T, pool *pgxpool.Pool, names ...string) {
	t.Helper()
	for _, name := range names {
		_, err := pool.Exec(t.Context(), `
			INSERT INTO slurm_nodes (tenant_uuid, cluster_id, node_id, scontrol_state, reason, stale, reason_changed_at, last_busy_at)
			VALUES ($1, '', $2, ARRAY['IDLE'], '', false, now(), now())`, tenant.DefaultTenantUUID, name)
		if err != nil {
			t.Fatalf("insert slurm node %s: %v", name, err)
		}
	}
}

func TestModule_NoSlurmTopologyUsesRackNaming(t *testing.T) {
	t.Parallel()

	poolPattern := RackNamingConfig{
		NodeIDPattern:        `^(pool\d+-(\d+))$`,
		RackNameMatchGroup:   1,
		DomainNameMatchGroup: 1,
		NodeIndexMatchGroup:  2,
		NodesPerRack:         1,
	}

	t.Run("one node per domain", func(t *testing.T) {
		t.Parallel()
		pool := dbtest.NewMaestroTestDB(t)
		insertSlurmNodes(t, pool, "pool0-0001", "pool0-0002", "cpu-0001")
		module := &Module{sa: &slurmActivities{pool: pool}, topologySource: TopologySourceRackNaming, rackNamingConfig: poolPattern}

		got, err := module.GetHostnamesInDomain(t.Context(), "pool0-0001")
		if err != nil {
			t.Fatalf("GetHostnamesInDomain() error = %v", err)
		}
		if want := []string{"pool0-0001"}; !slices.Equal(got, want) {
			t.Fatalf("GetHostnamesInDomain() = %v, want %v", got, want)
		}

		hierarchy, err := module.GetTopologyHierarchyCtx(t.Context())
		if err != nil {
			t.Fatalf("GetTopologyHierarchyCtx() error = %v", err)
		}
		domains := hierarchy.Root().ChildrenOfType(topo.ScopeTypeDomain)
		names := topologyScopeNames(domains)
		slices.Sort(names)
		if want := []string{"pool0-0001", "pool0-0002"}; !slices.Equal(names, want) {
			t.Fatalf("domains = %v, want %v", names, want)
		}
		for _, domain := range domains {
			if slices.Contains(domain.DescendantNodeNames(), "cpu-0001") {
				t.Fatalf("cpu-0001 placed in domain %s", domain.Name)
			}
		}
	})

	t.Run("several nodes per domain", func(t *testing.T) {
		t.Parallel()
		pool := dbtest.NewMaestroTestDB(t)
		insertSlurmNodes(t, pool, "nvl72d01-T02", "nvl72d01-T01", "nvl72d02-T01", "cpu-0001")
		module := &Module{
			sa:             &slurmActivities{pool: pool},
			topologySource: TopologySourceRackNaming,
			rackNamingConfig: RackNamingConfig{
				NodeIDPattern:       `(nvl72d\d+)-[tT](\d+)`,
				RackNameMatchGroup:  1,
				NodeIndexMatchGroup: 2,
				NodesPerRack:        18,
			},
		}

		got, err := module.GetHostnamesInDomain(t.Context(), "nvl72d01-T01")
		if err != nil {
			t.Fatalf("GetHostnamesInDomain() error = %v", err)
		}
		if want := []string{"nvl72d01-T01", "nvl72d01-T02"}; !slices.Equal(got, want) {
			t.Fatalf("GetHostnamesInDomain() = %v, want %v", got, want)
		}
	})

	t.Run("no synced node in the domain", func(t *testing.T) {
		t.Parallel()
		pool := dbtest.NewMaestroTestDB(t)
		insertSlurmNodes(t, pool, "pool0-0001")
		module := &Module{sa: &slurmActivities{pool: pool}, topologySource: TopologySourceRackNaming, rackNamingConfig: poolPattern}

		if got, err := module.GetHostnamesInDomain(t.Context(), "pool0-0009"); err == nil {
			t.Fatalf("GetHostnamesInDomain() = %v, want error", got)
		}
	})

	t.Run("slurm source without blocks fails loudly", func(t *testing.T) {
		t.Parallel()
		pool := dbtest.NewMaestroTestDB(t)
		insertSlurmNodes(t, pool, "pool0-0001")
		module := &Module{sa: &slurmActivities{pool: pool}, rackNamingConfig: poolPattern}

		if got, err := module.GetHostnamesInDomain(t.Context(), "pool0-0001"); err == nil {
			t.Fatalf("GetHostnamesInDomain() = %v, want error", got)
		}
	})

	t.Run("unknown source does not read as slurm", func(t *testing.T) {
		t.Parallel()
		module := &Module{topologySource: "nautobot", rackNamingConfig: poolPattern}

		if got, err := module.GetHostnamesInDomain(t.Context(), "pool0-0001"); err == nil {
			t.Fatalf("GetHostnamesInDomain() = %v, want error", got)
		}
		if _, err := module.GetTopologyHierarchyCtx(t.Context()); err == nil {
			t.Fatal("GetTopologyHierarchyCtx() error = nil, want error")
		}
	})
}

func TestModuleGetTopologyHierarchyCtx(t *testing.T) {
	tests := []struct {
		name             string
		blocks           []string
		rackNamingConfig RackNamingConfig
		prepare          func(*Module)
		wantErr          error
		assert           func(*testing.T, *topo.Hierarchy)
	}{
		{
			name:   "nodes without configured grouping",
			blocks: []string{"node-[01-02]"},
			assert: func(t *testing.T, hierarchy *topo.Hierarchy) {
				if got := hierarchy.Root().DescendantNodeNames(); !slices.Equal(got, []string{"node-01", "node-02"}) {
					t.Fatalf("nodes = %v", got)
				}
				if domains := hierarchy.Root().ChildrenOfType(topo.ScopeTypeDomain); len(domains) != 0 {
					t.Fatalf("domains = %d, want 0", len(domains))
				}
			},
		},
		{
			name:   "flat topology keeps explicit equal domain and rack scopes",
			blocks: []string{"rack-a-node-[01-02]"},
			rackNamingConfig: RackNamingConfig{
				NodeIDPattern:       `^(rack-[a-z]+)-node-([0-9]+)$`,
				RackNameMatchGroup:  1,
				NodeIndexMatchGroup: 2,
				NodesPerRack:        2,
			},
			assert: func(t *testing.T, hierarchy *topo.Hierarchy) {
				domain := hierarchy.Root().Child(topo.ScopeTypeDomain, "rack-a")
				if domain == nil {
					t.Fatal("domain rack-a is missing")
				}
				rack := domain.Child(topo.ScopeTypeRack, "rack-a")
				if rack == nil {
					t.Fatal("rack rack-a is missing")
				}
				if got := rack.DescendantNodeNames(); !slices.Equal(got, []string{"rack-a-node-01", "rack-a-node-02"}) {
					t.Fatalf("rack nodes = %v", got)
				}
			},
		},
		{
			name: "hierarchical topology resolves each hostname across mixed blocks",
			blocks: []string{
				"domain-a-rack-01-node-[01-02]",
				"domain-a-rack-02-node-01,domain-b-rack-01-node-01,service-node",
				"domain-a-rack-01-node-01",
			},
			rackNamingConfig: RackNamingConfig{
				NodeIDPattern:        `^(domain-[a-z]+)-(rack-[0-9]+)-node-([0-9]+)$`,
				DomainNameMatchGroup: 1,
				RackNameMatchGroup:   2,
				NodeIndexMatchGroup:  3,
				NodesPerRack:         2,
			},
			assert: func(t *testing.T, hierarchy *topo.Hierarchy) {
				domains := hierarchy.Root().ChildrenOfType(topo.ScopeTypeDomain)
				if len(domains) != 2 || domains[0].Name != "domain-a" || domains[1].Name != "domain-b" {
					t.Fatalf("domains = %v", topologyScopeNames(domains))
				}
				if got := domains[0].DescendantNodeNames(); !slices.Equal(got, []string{
					"domain-a-rack-01-node-01",
					"domain-a-rack-01-node-02",
					"domain-a-rack-02-node-01",
				}) {
					t.Fatalf("domain-a nodes = %v", got)
				}
				if got := domains[1].DescendantNodeNames(); !slices.Equal(got, []string{"domain-b-rack-01-node-01"}) {
					t.Fatalf("domain-b nodes = %v", got)
				}
				if service := hierarchy.Root().Child(topo.ScopeTypeNode, "service-node"); service == nil {
					t.Fatal("unscoped service node is missing")
				}
			},
		},
		{
			// NVL576 naming: the domain and the rack are different capture groups
			// and the rack name carries the domain prefix.
			name: "nvl576 naming nests domain-qualified racks under the domain",
			blocks: []string{
				"fabric002-R01-T[01-04]",
				"fabric002-R02-T[01-04]",
				"fabric003-R01-T[01-04]",
			},
			rackNamingConfig: RackNamingConfig{
				NodeIDPattern:        `^((fabric[0-9]+)-R[0-9]+)-T([0-9]+)$`,
				DomainNameMatchGroup: 2,
				RackNameMatchGroup:   1,
				NodeIndexMatchGroup:  3,
				NodesPerRack:         4,
			},
			assert: func(t *testing.T, hierarchy *topo.Hierarchy) {
				domains := hierarchy.Root().ChildrenOfType(topo.ScopeTypeDomain)
				if got := topologyScopeNames(domains); !slices.Equal(got, []string{"fabric002", "fabric003"}) {
					t.Fatalf("domains = %v", got)
				}
				racks := domains[0].ChildrenOfType(topo.ScopeTypeRack)
				if got := topologyScopeNames(racks); !slices.Equal(got, []string{"fabric002-R01", "fabric002-R02"}) {
					t.Fatalf("fabric002 racks = %v", got)
				}
				if got := racks[1].DescendantNodeNames(); !slices.Equal(got, []string{
					"fabric002-R02-T01", "fabric002-R02-T02", "fabric002-R02-T03", "fabric002-R02-T04",
				}) {
					t.Fatalf("fabric002-R02 nodes = %v", got)
				}
			},
		},
		{
			name:   "unexpected location resolver errors fail hierarchy build",
			blocks: []string{"rack-a-node-01"},
			rackNamingConfig: RackNamingConfig{
				NodeIDPattern:       `^(rack-[a-z]+)-node-([0-9]+)$`,
				RackNameMatchGroup:  1,
				NodeIndexMatchGroup: 2,
				NodesPerRack:        1,
			},
			prepare: func(module *Module) {
				// Simulate failed cache initialization so resolver errors cannot be hidden as unscoped nodes.
				module.rackNameOnce.Do(func() {})
			},
			wantErr: topo.ErrRackNamingNotConfigured,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			blocks := make([]*Block, 0, len(tt.blocks))
			for index, pattern := range tt.blocks {
				hostnames := expandPattern(t, pattern)
				blocks = append(blocks, NewBlock(index, fmt.Sprintf("block-%d", index), pattern, hostnames))
			}

			module := &Module{
				rackNamingConfig: tt.rackNamingConfig,
			}
			if tt.prepare != nil {
				tt.prepare(module)
			}
			hierarchy, err := module.buildTopologyHierarchy(&Topology{Blocks: blocks})
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("buildTopologyHierarchy() error = %v, want %v", err, tt.wantErr)
				}
				// The per-host lookup shares the resolver, so it must fail the same way.
				if _, locationErr := module.GetNodeLocation(t.Context(), blocks[0].Hostnames()[0]); !errors.Is(locationErr, tt.wantErr) {
					t.Fatalf("GetNodeLocation() error = %v, want %v", locationErr, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("buildTopologyHierarchy() error = %v", err)
			}
			tt.assert(t, hierarchy)
			assertNodeLocationsMatchHierarchy(t, module, hierarchy)
		})
	}
}

// assertNodeLocationsMatchHierarchy checks GetNodeLocation against the
// hierarchy built from the same configuration: every scoped host resolves to
// the domain and rack that contain it, and every unscoped host misses with the
// sentinel callers skip on. The hierarchy is what the domain pages render, so
// the per-host lookup that stands in for it on departed hosts has to agree.
func assertNodeLocationsMatchHierarchy(t *testing.T, module *Module, hierarchy *topo.Hierarchy) {
	t.Helper()
	root := hierarchy.Root()
	for _, domain := range root.ChildrenOfType(topo.ScopeTypeDomain) {
		for _, rack := range domain.ChildrenOfType(topo.ScopeTypeRack) {
			for _, hostname := range rack.DescendantNodeNames() {
				want := topo.NodeLocation{NodeName: hostname, DomainName: domain.Name, RackName: rack.Name}
				if got, err := module.GetNodeLocation(t.Context(), hostname); err != nil || got != want {
					t.Errorf("GetNodeLocation(%q) = %+v, %v; hierarchy places it at %+v", hostname, got, err, want)
				}
			}
		}
	}
	wantMiss := topo.ErrNoDomainForHostname
	if module.rackNamingConfig.NodeIDPattern == "" {
		wantMiss = topo.ErrRackNamingNotConfigured
	}
	for _, node := range root.ChildrenOfType(topo.ScopeTypeNode) {
		if _, err := module.GetNodeLocation(t.Context(), node.Name); !errors.Is(err, wantMiss) {
			t.Errorf("GetNodeLocation(%q) error = %v, want %v for an unscoped host", node.Name, err, wantMiss)
		}
	}
}

func topologyScopeNames(scopes []*topo.Scope) []string {
	names := make([]string, 0, len(scopes))
	for _, scope := range scopes {
		names = append(names, scope.Name)
	}
	return names
}

func TestSlurmTopologyScopesByTenant(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.NewMaestroTestDB(t)

	const clusterID = "shared-cluster"
	module := &Module{
		sa:        &slurmActivities{pool: pool},
		clusterID: clusterID,
	}
	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	ctxA := tenantcontext.WithTenantUUIDInContext(ctx, tenantA.String())
	ctxB := tenantcontext.WithTenantUUIDInContext(ctx, tenantB.String())

	tenantATopology := Topology{Blocks: []*Block{
		makeTestBlock(0, "tenant-a-block-0", "tenant-a-node[01-02]", "shared-domain", expandPattern(t, "tenant-a-node[01-02]")),
		makeTestBlock(1, "tenant-a-block-1", "tenant-a-node03", "tenant-a-domain", expandPattern(t, "tenant-a-node03")),
	}}
	tenantBTopology := Topology{Blocks: []*Block{
		makeTestBlock(0, "tenant-b-block-0", "tenant-b-node[01-03]", "shared-domain", expandPattern(t, "tenant-b-node[01-03]")),
	}}

	if _, err := module.writeTopologyToDB(ctxA, tenantATopology); err != nil {
		t.Fatalf("write tenant A topology: %v", err)
	}
	if _, err := module.writeTopologyToDB(ctxB, tenantBTopology); err != nil {
		t.Fatalf("write tenant B topology: %v", err)
	}

	assertTopologyRowCount(t, ctx, pool, tenantA, clusterID, 2)
	assertTopologyRowCount(t, ctx, pool, tenantB, clusterID, 1)
	assertDomainRowCount(t, ctx, pool, tenantA, clusterID, 2)
	assertDomainRowCount(t, ctx, pool, tenantB, clusterID, 1)
	assertTopologyBlocks(t, ctxA, module, map[int]string{
		0: "tenant-a-node[01-02]",
		1: "tenant-a-node03",
	})
	assertTopologyBlocks(t, ctxB, module, map[int]string{
		0: "tenant-b-node[01-03]",
	})

	tenantAReplacement := Topology{Blocks: []*Block{
		makeTestBlock(0, "tenant-a-updated-block", "tenant-a-updated[01-02]", "shared-domain", expandPattern(t, "tenant-a-updated[01-02]")),
	}}
	if _, err := module.writeTopologyToDB(ctxA, tenantAReplacement); err != nil {
		t.Fatalf("rewrite tenant A topology: %v", err)
	}

	assertTopologyRowCount(t, ctx, pool, tenantA, clusterID, 1)
	assertTopologyRowCount(t, ctx, pool, tenantB, clusterID, 1)
	assertDomainRowCount(t, ctx, pool, tenantA, clusterID, 2)
	assertDomainRowCount(t, ctx, pool, tenantB, clusterID, 1)
	assertTopologyBlocks(t, ctxA, module, map[int]string{
		0: "tenant-a-updated[01-02]",
	})
	assertTopologyBlocks(t, ctxB, module, map[int]string{
		0: "tenant-b-node[01-03]",
	})

	hostnamesA, err := module.GetHostnamesInDomain(ctxA, "tenant-a-updated01")
	if err != nil {
		t.Fatalf("get tenant A hostnames in domain: %v", err)
	}
	if len(hostnamesA) != 2 {
		t.Fatalf("tenant A hostnames count = %d, want 2: %v", len(hostnamesA), hostnamesA)
	}

	hostnamesB, err := module.GetHostnamesInDomain(ctxB, "tenant-b-node01")
	if err != nil {
		t.Fatalf("get tenant B hostnames in domain: %v", err)
	}
	if len(hostnamesB) != 3 {
		t.Fatalf("tenant B hostnames count = %d, want 3: %v", len(hostnamesB), hostnamesB)
	}

	if _, err := module.GetHostnamesInDomain(ctxA, "tenant-b-node01"); err == nil {
		t.Fatalf("tenant A resolved tenant B topology hostname")
	}
}

func assertTopologyRowCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, tenantUUID uuid.UUID, clusterID string, want int) {
	t.Helper()

	var got int
	err := pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM slurm_topology_blocks
		WHERE tenant_uuid = @tenant_uuid AND cluster_id = @cluster_id`,
		pgx.NamedArgs{"tenant_uuid": tenantUUID, "cluster_id": clusterID},
	).Scan(&got)
	if err != nil {
		t.Fatalf("count topology rows for tenant %s: %v", tenantUUID, err)
	}
	if got != want {
		t.Fatalf("topology row count for tenant %s = %d, want %d", tenantUUID, got, want)
	}
}

func assertDomainRowCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, tenantUUID uuid.UUID, clusterID string, want int) {
	t.Helper()

	var got int
	err := pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM domains
		WHERE tenant_uuid = @tenant_uuid AND cluster_id = @cluster_id`,
		pgx.NamedArgs{"tenant_uuid": tenantUUID, "cluster_id": clusterID},
	).Scan(&got)
	if err != nil {
		t.Fatalf("count domain rows for tenant %s: %v", tenantUUID, err)
	}
	if got != want {
		t.Fatalf("domain row count for tenant %s = %d, want %d", tenantUUID, got, want)
	}
}

func assertTopologyBlocks(t *testing.T, ctx context.Context, module *Module, want map[int]string) {
	t.Helper()

	topology, err := module.GetTopologyCtx(ctx)
	if err != nil {
		t.Fatalf("get topology: %v", err)
	}
	if len(topology.Blocks) != len(want) {
		t.Fatalf("topology block count = %d, want %d", len(topology.Blocks), len(want))
	}
	for _, block := range topology.Blocks {
		wantPattern, ok := want[block.Index]
		if !ok {
			t.Fatalf("unexpected topology block index %d with pattern %s", block.Index, block.NodePattern)
		}
		if block.NodePattern != wantPattern {
			t.Fatalf("topology block %d pattern = %s, want %s", block.Index, block.NodePattern, wantPattern)
		}
	}
}

// TestBlockSerializationRoundTrip proves the private hostnames field survives the
// default Temporal data converter via the MarshalJSON/UnmarshalJSON pair, and that
// decode canonicalizes order.
func TestBlockSerializationRoundTrip(t *testing.T) {
	dc := converter.GetDefaultDataConverter()

	topo := &Topology{Blocks: []*Block{
		NewBlock(0, "b1", "", []string{"n2", "n3", "n1"}), // NewBlock sorts on construction
	}}
	payload, err := dc.ToPayload(topo)
	require.NoError(t, err)
	assert.Contains(t, string(payload.GetData()), `"Hostnames":["n1","n2","n3"]`)

	var out Topology
	require.NoError(t, dc.FromPayload(payload, &out))
	assert.Equal(t, []string{"n1", "n2", "n3"}, out.Blocks[0].Hostnames())

	// A payload written by a producer that did not sort is canonicalized on decode.
	var b Block
	require.NoError(t, json.Unmarshal([]byte(`{"Name":"b2","Hostnames":["z","a"]}`), &b))
	assert.Equal(t, []string{"a", "z"}, b.Hostnames())
}

// A size mismatch between the declared block size and the enumerated pattern is a
// coherence warning, not an error: the hostnames are returned regardless.
func TestEnumeratePattern_SizeMismatchWarnsButSucceeds(t *testing.T) {
	got, err := enumeratePattern("node[0-3]", 99, "block001")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []string{"node0", "node1", "node2", "node3"}
	if !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestMatchesRackNaming(t *testing.T) {
	valid := RackNamingConfig{
		NodeIDPattern:        `^((fabric[0-9]+)-R[0-9]+)-T([0-9]+)$`,
		RackNameMatchGroup:   1,
		DomainNameMatchGroup: 2,
		NodeIndexMatchGroup:  3,
		NodesPerRack:         4,
	}
	tests := []struct {
		name           string
		config         RackNamingConfig
		hostname       string
		wantMatches    bool
		wantConfigured bool
	}{
		{name: "covered hostname", config: valid, hostname: "fabric002-R01-T01", wantMatches: true, wantConfigured: true},
		{name: "uncovered hostname", config: valid, hostname: "cpu-0001", wantMatches: false, wantConfigured: true},
		{name: "no pattern configured", config: RackNamingConfig{}, hostname: "fabric002-R01-T01", wantMatches: false, wantConfigured: false},
		{name: "invalid pattern reads as unconfigured", config: RackNamingConfig{NodeIDPattern: "("}, hostname: "fabric002-R01-T01", wantMatches: false, wantConfigured: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// a fresh Module per case: the compiled pattern is cached once
			sm := &Module{rackNamingConfig: tt.config}
			matches, configured := sm.MatchesRackNaming(tt.hostname)
			if matches != tt.wantMatches || configured != tt.wantConfigured {
				t.Errorf("MatchesRackNaming(%q) = (%v, %v), want (%v, %v)", tt.hostname, matches, configured, tt.wantMatches, tt.wantConfigured)
			}
		})
	}
}

func TestModuleGetNodeLocations(t *testing.T) {
	t.Parallel()
	configured := &Module{rackNamingConfig: RackNamingConfig{
		NodeIDPattern:        `^(domain-[a-z]+)-(rack-[0-9]+)-node-([0-9]+)$`,
		DomainNameMatchGroup: 1,
		RackNameMatchGroup:   2,
		NodeIndexMatchGroup:  3,
		NodesPerRack:         4,
	}}

	got, err := configured.GetNodeLocations(t.Context(), []string{"domain-a-rack-01-node-01", "mgmt-host"})
	want := map[string]topo.NodeLocation{
		"domain-a-rack-01-node-01": {NodeName: "domain-a-rack-01-node-01", DomainName: "domain-a", RackName: "rack-01"},
	}
	if err != nil || !maps.Equal(got, want) {
		t.Errorf("GetNodeLocations() = %+v, %v, want %+v (a host outside the pattern is absent)", got, err, want)
	}
	if got, err := configured.GetNodeLocations(t.Context(), nil); err != nil || got == nil || len(got) != 0 {
		t.Errorf("GetNodeLocations(nil) = %+v, %v, want an empty map", got, err)
	}
	if _, err := (&Module{}).GetNodeLocations(t.Context(), []string{"domain-a-rack-01-node-01"}); !errors.Is(err, topo.ErrRackNamingNotConfigured) {
		t.Errorf("unconfigured GetNodeLocations() error = %v, want ErrRackNamingNotConfigured", err)
	}
}

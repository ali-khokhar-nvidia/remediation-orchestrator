// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package syncnoderegistry

import (
	"regexp"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
)

func TestModuleConfigValidate(t *testing.T) {
	tests := []struct {
		name        string
		config      ModuleConfig
		expectError bool
		errorMsg    string
	}{
		{
			name: "invalid config with slurm data source",
			config: ModuleConfig{
				SyncInterval: "5m",
				Populator:    "slurm",
			},
			expectError: true,
			errorMsg:    "only [\"script\" \"kubernetes\" \"nautobot\"] populators are supported",
		},
		{
			name: "invalid config with shoreline data source",
			config: ModuleConfig{
				SyncInterval: "10s",
				Populator:    "shoreline",
			},
			expectError: true,
			errorMsg:    "only [\"script\" \"kubernetes\" \"nautobot\"] populators are supported",
		},
		{
			name: "valid config with script data source",
			config: ModuleConfig{
				SyncInterval: "10s",
				Populator:    "script",
			},
			expectError: false,
		},
		{
			name: "valid config with kubernetes data source",
			config: ModuleConfig{
				SyncInterval: "10s",
				Populator:    "kubernetes",
			},
			expectError: false,
		},
		{
			name: "invalid sync interval",
			config: ModuleConfig{
				SyncInterval: "invalid",
				Populator:    "slurm",
			},
			expectError: true,
			errorMsg:    "failed to parse sync interval",
		},
		{
			name: "invalid data source",
			config: ModuleConfig{
				SyncInterval: "5m",
				Populator:    "invalid",
			},
			expectError: true,
			errorMsg:    "only [\"script\" \"kubernetes\" \"nautobot\"] populators are supported",
		},
		{
			name: "valid config with hardcoded nodes",
			config: ModuleConfig{
				SyncInterval: "5m",
				Populator:    "script",
				HardcodedNodes: []*noderegistry.DatacenterNode{
					{
						DatacenterNodeID: "node1",
						ClusterID:        "cluster1",
						Hostname:         "host1.example.com",
					},
				},
			},
			expectError: false,
		},
		{
			name: "invalid hardcoded node - missing datacenter node id",
			config: ModuleConfig{
				SyncInterval: "5m",
				Populator:    "script",
				HardcodedNodes: []*noderegistry.DatacenterNode{
					{
						ClusterID: "cluster1",
						Hostname:  "host1.example.com",
					},
				},
			},
			expectError: true,
			errorMsg:    "hardcoded node at index 0 is invalid",
		},
		{
			name: "valid config with hostname tag patterns",
			config: ModuleConfig{
				SyncInterval: "5m",
				Populator:    "script",
				HostnameTagPatterns: map[string]string{
					"gpu-node":     "^gpu-.*",
					"compute-node": "^compute-.*",
				},
			},
			expectError: false,
		},
		{
			name: "invalid hostname tag pattern - empty tag name",
			config: ModuleConfig{
				SyncInterval: "5m",
				Populator:    "script",
				HostnameTagPatterns: map[string]string{
					"": "^gpu-.*",
				},
			},
			expectError: true,
			errorMsg:    "tag name cannot be empty in hostname tag patterns",
		},
		{
			name: "invalid hostname tag pattern - empty pattern",
			config: ModuleConfig{
				SyncInterval: "5m",
				Populator:    "script",
				HostnameTagPatterns: map[string]string{
					"gpu-node": "",
				},
			},
			expectError: true,
			errorMsg:    "hostname regex pattern cannot be empty for tag 'gpu-node'",
		},
		{
			name: "invalid hostname tag pattern - invalid regex",
			config: ModuleConfig{
				SyncInterval: "5m",
				Populator:    "script",
				HostnameTagPatterns: map[string]string{
					"gpu-node": "[invalid",
				},
			},
			expectError: true,
			errorMsg:    "invalid hostname regex pattern '[invalid' for tag 'gpu-node'",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.config.Validate()
			if tt.expectError {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.errorMsg)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestModuleConfigGetters(t *testing.T) {
	config := &ModuleConfig{
		HardcodedNodes: []*noderegistry.DatacenterNode{
			{
				DatacenterNodeID: "node1",
				ClusterID:        "cluster1",
				Hostname:         "host1.example.com",
				Tags:             []string{"hardcoded"},
			},
		},
		HostnameTagPatterns: map[string]string{
			"gpu-node": "^gpu-.*",
			"storage":  ".*-storage-.*",
		},
	}

	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	t.Run("GetHardcodedNodes", func(t *testing.T) {
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			nodes, err := config.GetHardcodedNodes(ctx)
			assert.NoError(t, err)
			assert.Len(t, nodes, 1)
			assert.Equal(t, "node1", nodes[0].DatacenterNodeID)
			assert.Equal(t, "cluster1", nodes[0].ClusterID)
			assert.Equal(t, "host1.example.com", nodes[0].Hostname)
			return nil
		})
	})

	t.Run("GetHostnameTagPatterns", func(t *testing.T) {
		env := testSuite.NewTestWorkflowEnvironment()
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			patterns, err := config.GetHostnameTagPatterns(ctx)
			assert.NoError(t, err)
			assert.Len(t, patterns, 2)
			assert.Equal(t, "^gpu-.*", patterns["gpu-node"])
			assert.Equal(t, ".*-storage-.*", patterns["storage"])
			return nil
		})
	})
}

func TestApplyTagMappings(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}

	t.Run("no hostname tag patterns configured", func(t *testing.T) {
		module := &Module{compiledHostnameTagMappings: map[string]*regexp.Regexp{}}
		nodes := []*noderegistry.DatacenterNode{
			{Hostname: "gpu-node-001.example.com"},
		}

		env := testSuite.NewTestWorkflowEnvironment()
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			err := module.applyHostnameTagMappings(ctx, nodes)
			assert.NoError(t, err)
			assert.Empty(t, nodes[0].Tags)
			return nil
		})
	})

	t.Run("apply hostname tag patterns successfully", func(t *testing.T) {
		// Create module with precompiled patterns
		compiledPatterns := map[string]*regexp.Regexp{
			"gpu-node":     regexp.MustCompile("^gpu-.*"),
			"compute-node": regexp.MustCompile("^compute-.*"),
			"storage-node": regexp.MustCompile(".*-storage-.*"),
			"production":   regexp.MustCompile("^prod-.*"),
		}

		module := &Module{compiledHostnameTagMappings: compiledPatterns}

		nodes := []*noderegistry.DatacenterNode{
			{
				DatacenterNodeID: "node1",
				Hostname:         "gpu-worker-001.example.com",
			},
			{
				DatacenterNodeID: "node2",
				Hostname:         "compute-node-042.example.com",
			},
			{
				DatacenterNodeID: "node3",
				Hostname:         "prod-storage-001.example.com",
			},
			{
				DatacenterNodeID: "node4",
				Hostname:         "dev-web-server.example.com",
			},
		}

		env := testSuite.NewTestWorkflowEnvironment()
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			err := module.applyHostnameTagMappings(ctx, nodes)
			assert.NoError(t, err)

			// Check node1 - should have gpu-node tag
			assert.Contains(t, nodes[0].Tags, "gpu-node")
			assert.NotContains(t, nodes[0].Tags, "compute-node")

			// Check node2 - should have compute-node tag
			assert.Contains(t, nodes[1].Tags, "compute-node")
			assert.NotContains(t, nodes[1].Tags, "gpu-node")

			// Check node3 - should have both storage-node and production tags
			assert.Contains(t, nodes[2].Tags, "storage-node")
			assert.Contains(t, nodes[2].Tags, "production")

			// Check node4 - should have no tags
			assert.Empty(t, nodes[3].Tags)

			return nil
		})
	})

	t.Run("avoid duplicate tags", func(t *testing.T) {
		compiledPatterns := map[string]*regexp.Regexp{
			"gpu-node": regexp.MustCompile("gpu"),
		}

		module := &Module{compiledHostnameTagMappings: compiledPatterns}

		nodes := []*noderegistry.DatacenterNode{
			{
				DatacenterNodeID: "node1",
				Hostname:         "gpu-worker-001.example.com",
				Tags:             []string{"gpu-node", "existing-tag"}, // Already has gpu-node tag
			},
		}

		env := testSuite.NewTestWorkflowEnvironment()
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			err := module.applyHostnameTagMappings(ctx, nodes)
			assert.NoError(t, err)

			// Should still have exactly one gpu-node tag
			gpuNodeCount := 0
			for _, tag := range nodes[0].Tags {
				if tag == "gpu-node" {
					gpuNodeCount++
				}
			}
			assert.Equal(t, 1, gpuNodeCount)
			assert.Contains(t, nodes[0].Tags, "existing-tag")

			return nil
		})
	})
}

func TestModuleConfigDependenciesIncludeThePopulatorsModule(t *testing.T) {
	tests := map[string][]string{
		PopulatorScript:     {"noderegistry", "scriptnoderegistrypopulator"},
		PopulatorKubernetes: {"noderegistry", "kubernetes"},
		PopulatorNautobot:   {"noderegistry"},
		"":                  {"noderegistry"},
	}
	for populator, want := range tests {
		t.Run(populator, func(t *testing.T) {
			if got := (ModuleConfig{Populator: populator}).Dependencies(); !slices.Equal(got, want) {
				t.Fatalf("Dependencies() = %v, want %v", got, want)
			}
		})
	}
}

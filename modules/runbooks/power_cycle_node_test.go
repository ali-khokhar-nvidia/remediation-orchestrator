// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
)

// Create a mock cluster to test the power cycle node runbook
func createModuleAndClusterConfigForPowerCycleTestWithOfflineDuration(t *testing.T, env *testsuite.TestWorkflowEnvironment, offlineDuration time.Duration) (*Module, *ClusterConfig) {
	cluster := CreateMockCluster(t, env)
	cluster.AddCommandHandlerForAllNodes(
		"echo test",
		func(n *mockNode, env map[string]string, stdout io.StringWriter, stderr io.StringWriter) (exitCode int, err error) {
			stdout.WriteString(`test`)
			return 0, nil
		},
	)
	cluster.AddCommandHandlerForAllNodes(
		"cat /proc/uptime",
		func(n *mockNode, env map[string]string, stdout io.StringWriter, stderr io.StringWriter) (exitCode int, err error) {
			stdout.WriteString("5.00 4.50\n")
			return 0, nil
		},
	)

	computeNode := cluster.AddNode("the-node", "node-hostname")

	controlNode := cluster.AddNode("the-control", "control-hostname")
	controlNode.AddBasicCommandHandler("ip --json route", basicCommandHandlerResult{
		stdout: `[{"dst":"198.18.0.0/16","gateway":"192.0.2.10","dev":"eth0","flags":[]}]`,
	})
	// ipmitool mc reset cold handler
	controlNode.AddCommandHandler(ipmitoolCommand+" node-hostname.bmc.example.test operator mc reset cold",
		func(n *mockNode, env map[string]string, stdout io.StringWriter, stderr io.StringWriter) (exitCode int, err error) {
			if env["REDFISH_PASSWORD"] != "{secret:RUNBOOKS_REDFISH_PASSWORD}" {
				return 1, fmt.Errorf("wrong BMC password")
			}

			stdout.WriteString(`calling "impitool ... mc reset cold" for hostname node-hostname.bmc.example.test`)
			return 0, nil
		})
	// ipmitool chassis power off handler
	controlNode.AddCommandHandler(ipmitoolCommand+" node-hostname.bmc.example.test operator chassis power off",
		func(n *mockNode, env map[string]string, stdout io.StringWriter, stderr io.StringWriter) (exitCode int, err error) {
			if env["REDFISH_PASSWORD"] != "{secret:RUNBOOKS_REDFISH_PASSWORD}" {
				return 1, fmt.Errorf("wrong BMC password")
			}

			stdout.WriteString(`calling "impitool ... chassis power off" for hostname node-hostname.bmc.example.test`)
			computeNode.SetOfflineForDuration(offlineDuration)
			return 0, nil
		})
	// ipmitool chassis power on handler
	controlNode.AddCommandHandler(ipmitoolCommand+" node-hostname.bmc.example.test operator chassis power on",
		func(n *mockNode, env map[string]string, stdout io.StringWriter, stderr io.StringWriter) (exitCode int, err error) {
			if env["REDFISH_PASSWORD"] != "{secret:RUNBOOKS_REDFISH_PASSWORD}" {
				return 1, fmt.Errorf("wrong BMC password")
			}

			stdout.WriteString(`calling "impitool ... chassis power on" for hostname node-hostname.bmc.example.test`)
			if computeNode.IsOffline() {
				t.Logf(`compute node is still offline`)
				return 1, nil
			}
			return 0, nil
		})

	config := &ClusterConfig{
		BmcRedfishUser:   "operator",
		BmcNetwork:       "bmc.example.test",
		BmcRoute:         "198.18.0.0/16",
		ControlHostnames: []NodeHostname{NodeHostname(controlNode.hostname)},
	}

	mockModule := &Module{
		command:      cluster,
		nodeRegistry: cluster.BuildMockNodeRegistry(),
		featureFlags: featureflags.NewMockFeatureFlags(nil),
	}
	mockModule.bmcPasswordResetImpl = func(ctx workflow.Context, m *Module, args *bmcPasswordResetArgs) (*bmcPasswordResetResult, error) {
		t.Logf("mock bmcPasswordResetImpl succeeds")
		return &bmcPasswordResetResult{}, nil
	}
	mockModule.getControlHostImpl = func(ctx workflow.Context, m *Module, args *getControlHostArgs) (*getControlHostResult, error) {
		// Return the control host from the mock cluster
		for _, hostname := range args.config.ControlHostnames {
			node := &noderegistry.DatacenterNode{
				DatacenterNodeID: "the-control",
				Hostname:         string(hostname),
			}
			return &getControlHostResult{
				node: node,
			}, nil
		}
		return nil, fmt.Errorf("no control host found")
	}
	mockModule.bmcResetImpl = bmcResetImpl

	return mockModule, config
}

func TestPowerCycleNodeHealthy(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	mockModule, config := createModuleAndClusterConfigForPowerCycleTestWithOfflineDuration(t, env, 1*time.Minute)

	env.ExecuteWorkflow(func(ctx workflow.Context) (*PowerCycleNodeResult, error) {
		return powerCycleNodeImpl(ctx, mockModule, &PowerCycleNodeArgs{
			config: config,
			nodeID: NodeID("the-node"),
		})
	})
	var result *PowerCycleNodeResult
	err := env.GetWorkflowResult(&result)
	if err != nil {
		t.Errorf("TestPowerCycleNodeHealthy expected to succeed, but failed with %v", err)
		return
	}
	if !result.Success {
		t.Errorf("TestPowerCycleNodeHealthy expected Success=true, but got Success=false")
	}
}

func TestPowerCycleNodeStaysOffline(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	mockModule, config := createModuleAndClusterConfigForPowerCycleTestWithOfflineDuration(t, env, 24*time.Hour)

	env.ExecuteWorkflow(func(ctx workflow.Context) (*PowerCycleNodeResult, error) {
		return powerCycleNodeImpl(ctx, mockModule, &PowerCycleNodeArgs{
			config: config,
			nodeID: NodeID("the-node"),
		})
	})
	var result *PowerCycleNodeResult
	err := env.GetWorkflowResult(&result)
	if err != nil {
		t.Logf("TestPowerCycleNodeStaysOffline failed as expected with %v", err)
	} else {
		t.Errorf("TestPowerCycleNodeStaysOffline expected to fail, but succeeded")
	}
	if result != nil && result.Success {
		t.Errorf("TestPowerCycleNodeStaysOffline expected Success=false, but got Success=true")
	}
}

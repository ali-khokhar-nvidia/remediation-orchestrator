// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"fmt"
	"io"
	"testing"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
)

type bmcResetTestOptions struct {
	includeControlHost  bool
	mcResetColdSucceeds bool
}

// Create a mock cluster to test the power cycle node runbook
func createModuleAndClusterConfigForBmcResetTest(
	t *testing.T,
	env *testsuite.TestWorkflowEnvironment,
	options bmcResetTestOptions,
) (*Module, *ClusterConfig) {
	cluster := CreateMockCluster(t, env)
	cluster.AddCommandHandlerForAllNodes(
		"echo test",
		func(n *mockNode, env map[string]string, stdout io.StringWriter, stderr io.StringWriter) (exitCode int, err error) {
			stdout.WriteString(`test`)
			return 0, nil
		},
	)

	_ = cluster.AddNode("the-node", "node-hostname")

	controlHostnames := []NodeHostname{}
	if options.includeControlHost {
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
				if options.mcResetColdSucceeds {
					return 0, nil
				} else {
					return 1, nil
				}
			})
		controlHostnames = append(controlHostnames, NodeHostname(controlNode.hostname))
	}

	config := &ClusterConfig{
		BmcRedfishUser:   "operator",
		BmcNetwork:       "bmc.example.test",
		BmcRoute:         "198.18.0.0/16",
		ControlHostnames: controlHostnames,
	}

	mockModule := &Module{
		command:      cluster,
		nodeRegistry: cluster.BuildMockNodeRegistry(),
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

func TestBmcResetHealthy(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	mockModule, config := createModuleAndClusterConfigForBmcResetTest(t, env, bmcResetTestOptions{
		includeControlHost:  true,
		mcResetColdSucceeds: true,
	})

	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, err := bmcResetImpl(ctx, mockModule, &BmcResetArgs{
			config: config,
			nodeID: NodeID("the-node"),
		})
		return err
	})
	err := env.GetWorkflowError()
	if err != nil {
		t.Errorf("TestBmcResetHealthy expected to succeed, but failed with %v", err)
	}
}

func TestBmcResetNoControlHost(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	mockModule, config := createModuleAndClusterConfigForBmcResetTest(t, env, bmcResetTestOptions{
		includeControlHost:  false,
		mcResetColdSucceeds: false,
	})

	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, err := bmcResetImpl(ctx, mockModule, &BmcResetArgs{
			config: config,
			nodeID: NodeID("the-node"),
		})
		return err
	})
	err := env.GetWorkflowError()
	if err != nil {
		t.Logf("TestBmcResetNoControlHost failed as expected with %v", err)
	} else {
		t.Errorf("TestBmcResetNoControlHost expected to fail, but succeeded")
	}
}

func TestBmcResetMcResetFails(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	mockModule, config := createModuleAndClusterConfigForBmcResetTest(t, env, bmcResetTestOptions{
		includeControlHost:  true,
		mcResetColdSucceeds: false,
	})

	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, err := bmcResetImpl(ctx, mockModule, &BmcResetArgs{
			config: config,
			nodeID: NodeID("the-node"),
		})
		return err
	})
	err := env.GetWorkflowError()
	if err != nil {
		t.Logf("TestBmcResetMcResetFails failed as expected with %v", err)
	} else {
		t.Errorf("TestBmcResetMcResetFails expected to fail, but succeeded")
	}
}

func TestBmcResetPasswordResetFailsButBmcResetSucceeds(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	mockModule, config := createModuleAndClusterConfigForBmcResetTest(t, env, bmcResetTestOptions{
		includeControlHost:  true,
		mcResetColdSucceeds: true,
	})

	// Override the bmcPasswordResetImpl to fail
	mockModule.bmcPasswordResetImpl = func(ctx workflow.Context, m *Module, args *bmcPasswordResetArgs) (*bmcPasswordResetResult, error) {
		t.Logf("mock bmcPasswordResetImpl fails as expected")
		return nil, fmt.Errorf("password reset failed - node might be offline")
	}

	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, err := bmcResetImpl(ctx, mockModule, &BmcResetArgs{
			config: config,
			nodeID: NodeID("the-node"),
		})
		return err
	})
	err := env.GetWorkflowError()
	if err != nil {
		t.Errorf("TestBmcResetPasswordResetFailsButBmcResetSucceeds expected to succeed despite password reset failure, but failed with %v", err)
	} else {
		t.Logf("TestBmcResetPasswordResetFailsButBmcResetSucceeds succeeded as expected - BMC reset continues even when password reset fails")
	}
}

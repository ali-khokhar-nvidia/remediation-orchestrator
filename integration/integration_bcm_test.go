// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"fmt"
	"testing"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/bcmsim"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/bcm"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
)

func TestBCM_RestartNode(t *testing.T) {
	t.Parallel()

	script := `
def test_restart_node(node):
	"""test_restart_node restarts a node

	Args:
	  node: string, the name of the node to restart
	"""
	bcm_primary.restart_node(node)

register_workflow(test_restart_node)
`
	scriptName := "test_restart_node.star"

	sim, err := bcmsim.NewBCMSimulator(t, "primary")
	if err != nil {
		t.Fatalf("failed to create BCM simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithSimulator("bcm", sim),
	)

	node := "node0001"

	wfRun := env.RunWorkflow(scriptName, "test_restart_node", map[string]any{
		"node": node,
	})

	// check the workflow is waiting for the node status to be up
	if err = temporaltest.WaitForAnyActivityRetry(t.Context(), env.TemporalService.GetClient(), wfRun); err != nil {
		t.Fatalf("failed to wait for node restarted retry: %v", err)
	}

	// setting node status back to up so that the workflow can proceed
	sim.UpdateNodeStatus(node, bcmsim.UpdateNodeStatusArgs{
		Status: bcm.BcmNodeStatusUp,
		Uptime: uint64Ptr(5),
	})

	if err = wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get workflow result: %v", err)
	}
}

func TestBCM_ResetNode(t *testing.T) {
	t.Parallel()

	script := `
def test_reset_node(node):
	"""test_reset_node resets a node

	Args:
	  node: string, the name of the node to reset
	"""
	bcm_primary.reset_node(node)

register_workflow(test_reset_node)
`
	scriptName := "test_reset_node.star"

	sim, err := bcmsim.NewBCMSimulator(t, "primary")
	if err != nil {
		t.Fatalf("failed to create BCM simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithSimulator("bcm", sim),
	)

	node := "node0001"

	wfRun := env.RunWorkflow(scriptName, "test_reset_node", map[string]any{
		"node": node,
	})

	// check the workflow is waiting for the node status to be up
	if err = temporaltest.WaitForAnyActivityRetry(t.Context(), env.TemporalService.GetClient(), wfRun); err != nil {
		t.Fatalf("failed to wait for node restarted retry: %v", err)
	}

	sim.UpdateNodeStatus(node, bcmsim.UpdateNodeStatusArgs{
		Status: bcm.BcmNodeStatusUp,
		Uptime: uint64Ptr(5),
	})

	// check the workflow completes, bcm simulator reset node automatically sets it back to up
	if err = wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get workflow result: %v", err)
	}
}

func TestBCM_TerminateNode(t *testing.T) {
	t.Parallel()

	script := `
def test_terminate_node(node):
	"""test_terminate_node terminates a node

	Args:
	  node: string, the name of the node to terminate
	"""
	bcm_primary.terminate_node(node)

register_workflow(test_terminate_node)
`
	scriptName := "test_terminate_node.star"
	sim, err := bcmsim.NewBCMSimulator(t, "primary")
	if err != nil {
		t.Fatalf("failed to create BCM simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithSimulator("bcm", sim),
	)

	node := "node0001"
	wfRun := env.RunWorkflow(scriptName, "test_terminate_node", map[string]any{
		"node": node,
	})

	// check the workflow is waiting for the node to be terminated
	if err = temporaltest.WaitForAnyActivityRetry(t.Context(), env.TemporalService.GetClient(), wfRun); err != nil {
		t.Fatalf("failed to wait for node terminated retry: %v", err)
	}

	// without setting instance ID to "", the workflow will wait for the node to be terminated
	sim.UpdateInstanceID(node, "")

	if err = wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get workflow result: %v", err)
	}
}

func TestBCM_CloseNode(t *testing.T) {
	t.Parallel()

	script := `
def test_close_node(node, message, update_message):
	"""Close one BCM node and return the RPC result.

	Args:
	  node: string, the name of the node to close
	  message: string, information to display in the device status
	  update_message: bool, the BCM updateMessage option

	Returns:
	  bool: whether BCM closed the node
	"""
	return bcm_primary.close_node(node, message=message, update_message=update_message)

register_workflow(test_close_node)
`
	scriptName := "test_close_node.star"
	sim, err := bcmsim.NewBCMSimulator(t, "primary")
	if err != nil {
		t.Fatalf("failed to create BCM simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithSimulator("bcm", sim),
	)

	node := "node0001"
	message := "maintenance requested"
	wfRun := env.RunWorkflow(scriptName, "test_close_node", map[string]any{
		"node":           node,
		"message":        message,
		"update_message": true,
	})

	if err = wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get workflow result: %v", err)
	}

	var success bool
	if err = env.QueryWorkflow(wfRun.GetID(), wfRun.GetRunID(), "test_close_node", &success); err != nil {
		t.Fatalf("failed to query workflow: %v", err)
	}
	if !success {
		t.Fatal("expected node to be closed successfully")
	}

	n, err := sim.GetNode(node)
	if err != nil {
		t.Fatalf("failed to get node: %v", err)
	}
	calls := sim.GetCloseCalls()
	if len(calls) != 1 {
		t.Fatalf("close calls = %d, want 1", len(calls))
	}
	if len(calls[0].DeviceUUIDs) != 1 || calls[0].DeviceUUIDs[0] != n.UUID {
		t.Fatalf("closed device UUIDs = %v, want [%s]", calls[0].DeviceUUIDs, n.UUID)
	}
	if calls[0].UserMessage != message {
		t.Fatalf("close message = %q, want %q", calls[0].UserMessage, message)
	}
	if !calls[0].UpdateMessage {
		t.Fatal("close updateMessage = false, want true")
	}

	status, err := sim.GetNodeStatus(node)
	if err != nil {
		t.Fatalf("failed to get node status: %v", err)
	}
	if status.Status.Status != bcmsim.BcmNodeStatusClosed {
		t.Fatalf("node status = %q, want %q", status.Status.Status, bcmsim.BcmNodeStatusClosed)
	}
}

func TestBCM_PowerOnNode(t *testing.T) {
	t.Parallel()

	script := `
def test_power_on_node(node):
	"""test_power_on_node powers on a node

	Args:
	  node: string, the name of the node to power on

	Returns:
	  bool: whether the node was powered on successfully.
	"""
	return bcm_primary.power_on_node(node)

register_workflow(test_power_on_node)
`
	scriptName := "test_power_on_node.star"

	sim, err := bcmsim.NewBCMSimulator(t, "primary")
	if err != nil {
		t.Fatalf("failed to create BCM simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithSimulator("bcm", sim),
	)

	node := "node0001"
	sim.UpdateNodeStatus(node, bcmsim.UpdateNodeStatusArgs{
		Status: bcmsim.BcmNodeStatusDown,
	})

	wfRun := env.RunWorkflow(scriptName, "test_power_on_node", map[string]any{
		"node": node,
	})

	if err = wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get workflow result: %v", err)
	}

	// fetching the success result from the workflow
	var success bool
	if err = env.QueryWorkflow(wfRun.GetID(), wfRun.GetRunID(), "test_power_on_node", &success); err != nil {
		t.Fatalf("failed to query workflow: %v", err)
	}

	if !success {
		t.Fatalf("expected node to be powered on successfully")
	}

	status, err := sim.GetNodeStatus(node)
	if err != nil {
		t.Fatalf("failed to get node status: %v", err)
	}
	if status.Status.Status != bcm.BcmNodeStatusUp {
		t.Fatalf("node status = %q, want %q", status.Status.Status, bcm.BcmNodeStatusUp)
	}
}

func TestBCM_GetOciNodeWithoutCompartmentID(t *testing.T) {
	t.Parallel()

	script := `
def test_get_oci_node(node):
	"""test_get_oci_node gets the OCI node details

	Args:
	  node: string, the name of the node to get the OCI node details

	Returns:
	    any: workflow result.
	"""
	return bcm_primary.get_oci_node(node)

register_workflow(test_get_oci_node)
`
	scriptName := "test_get_oci_node.star"

	sim, err := bcmsim.NewBCMSimulator(t, "primary")
	if err != nil {
		t.Fatalf("failed to create BCM simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithSimulator("bcm", sim),
	)

	node := "node0001"
	if err = sim.ClearCompartmentID(node); err != nil {
		t.Fatalf("failed to clear compartment ID for node %s: %v", node, err)
	}

	wfRun := env.RunWorkflow(scriptName, "test_get_oci_node", map[string]any{
		"node": node,
	})

	if err = wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get workflow result: %v", err)
	}

	// fetching the node from the workflow result
	var bcmNode bcm.OciCloudNode
	if err = env.QueryWorkflow(wfRun.GetID(), wfRun.GetRunID(), "test_get_oci_node", &bcmNode); err != nil {
		t.Fatalf("failed to query workflow: %v", err)
	}

	if bcmNode.Node != node {
		t.Fatalf("expected node to be %s but got %s", node, bcmNode.Node)
	}
	if bcmNode.CompartmentOCID != "" {
		t.Fatalf("expected compartment ID to be empty but got %s", bcmNode.CompartmentOCID)
	}
	if bcmNode.InstanceOCID == "" {
		t.Fatal("expected instance ID to be populated")
	}
	if bcmNode.ComputeGpuMemoryClusterOCID == "" {
		t.Fatal("expected GPU memory cluster ID to be populated")
	}
	if bcmNode.ComputeGpuMemoryFabricOCID == "" {
		t.Fatal("expected GPU memory fabric ID to be populated")
	}
}

func TestBCM_GetNodeForOciInstance(t *testing.T) {
	t.Parallel()

	script := `
def test_get_node_for_oci_instance(instance_id):
	"""This tests getting the BCM node associated with an OCI instance.

	Args:
	  instance_id: string, the instance OCID
	"""

	node = bcm_primary.get_node_for_oci_instance(instance_id)
	testing.assert("node0001", node)

register_workflow(test_get_node_for_oci_instance)
`
	scriptName := "test_get_node_for_oci_instance.star"

	sim, err := bcmsim.NewBCMSimulator(t, "primary")
	if err != nil {
		t.Fatalf("failed to create BCM simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithSimulator("bcm", sim),
		WithModuleConfig("testing", ""),
	)

	node := "node0001"
	instanceID, err := sim.GetInstanceID(node)
	if err != nil {
		t.Fatalf("failed to get instance ID for node %s: %v", node, err)
	}

	wfRun := env.RunWorkflow(scriptName, "test_get_node_for_oci_instance", map[string]any{
		"instance_id": instanceID,
	})

	if err = wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get workflow result: %v", err)
	}
}

func TestBCM_MultipleModules(t *testing.T) {
	t.Parallel()

	sim1, err := bcmsim.NewBCMSimulator(t, "bcm_one")
	if err != nil {
		t.Fatalf("failed to create BCM simulator: %v", err)
	}

	sim2, err := bcmsim.NewBCMSimulator(t, "bcm_two")
	if err != nil {
		t.Fatalf("failed to create BCM simulator: %v", err)
	}

	NewTestEnvironment(t,
		WithSimulator("bcm_one", sim1),
		WithSimulator("bcm_two", sim2),
	)
}

func TestBCM_OnAvailableOciNode(t *testing.T) {
	t.Parallel()

	script := `
def exclude_node_fn(cluster_id, hostname):
	"""This determines whether to exclude a node.

	Args:
		cluster_id: string, the cluster ID
		hostname: string, the hostname to check
	"""

	return False

def test_on_available_oci_node(hostname):
	"""This is used to test the on_available_oci_node entrypoint.

	Args:
		hostname: string, the hostname
	"""

	testing.assert(hostname, "new-node-01")
	testing.assert(cluster_id(), "slurm-cluster-001")

wf = register_workflow(test_on_available_oci_node)
bcm_primary.on_available_oci_node("test", wf, exclude_node_fn=exclude_node_fn)
`

	scriptName := "test_on_available_oci_node.star"

	sim, err := bcmsim.NewBCMSimulator(t, "primary")
	if err != nil {
		t.Fatalf("failed to create BCM simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithSimulator("bcm", sim),
		WithModuleConfig("testing", ""),
	)

	// trigger poller
	scheduleID := fmt.Sprintf("schedule_%s/%s_poller", "bcm_primary", bcm.OnAvailableOciNode)
	if err = temporaltest.TriggerScheduledWorkflowRun(t, t.Context(),
		env.TemporalService.GetClient(), scheduleID).Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to trigger scheduled workflow for %s: %v", scheduleID, err)
	}

	// check the launched workflow
	wfID := bcm.GetOnAvailableOciNodeWorkflowID(scriptName, "test", "new-node-01")
	wfRun := env.TemporalService.GetClient().GetWorkflow(t.Context(), wfID, "")
	if err = wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get on available oci node workflow result: %v", err)
	}
	RequireKeywordSearchAttributes(t, DescribeWorkflowExecution(t, env, wfRun), map[string]string{
		"ScriptWorkflowName": scriptName + "/test_on_available_oci_node",
		"ClusterID":          "slurm-cluster-001",
		"Hostname":           "new-node-01",
	})

	// check that it was the only workflow launched for this entrypoint type
	executions, err := env.TemporalService.GetClient().ListWorkflow(t.Context(), &workflowservice.ListWorkflowExecutionsRequest{
		Query: fmt.Sprintf("WorkflowId STARTS_WITH '%s'", bcm.OnAvailableOciNode),
	})
	if err != nil {
		t.Fatalf("failed to list workflow executions: %v", err)
	}
	if len(executions.Executions) != 1 {
		t.Fatalf("expected 1 workflow execution, got %d", len(executions.Executions))
	}
}

func TestBCM_GetNodeUUID(t *testing.T) {
	t.Parallel()

	script := `
def test_get_node_uuid(node):
	"""This is used to test the get_node_uuid entrypoint.

	Args:
	        node: string, the node

	Returns:
	    string: workflow result.
	"""

	return bcm_primary.get_node_uuid(node)

register_workflow(test_get_node_uuid)
`

	scriptName := "test_get_node_uuid.star"

	sim, err := bcmsim.NewBCMSimulator(t, "primary")
	if err != nil {
		t.Fatalf("failed to create BCM simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithSimulator("bcm", sim),
	)

	n := "node0001"
	ns, err := sim.GetNode(n)
	if err != nil {
		t.Fatalf("failed to get node status: %v", err)
	}

	wfRun := env.RunWorkflow(scriptName, "test_get_node_uuid", map[string]any{
		"node": n,
	})

	if err = wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get workflow result: %v", err)
	}

	// fetching the node uuid from the workflow result
	var id string
	if err = env.QueryWorkflow(wfRun.GetID(), wfRun.GetRunID(), "test_get_node_uuid", &id); err != nil {
		t.Fatalf("failed to query workflow: %v", err)
	}

	if id != ns.UUID {
		t.Fatalf("expected node UUID to be %s but got %s", ns.UUID, id)
	}
}

func TestBCM_GetNodeStatus(t *testing.T) {
	t.Parallel()

	script := `
def test_get_node_status(node):
	"""This is used to test the get_node_status entrypoint.

	Args:
	        node: string, the node

	Returns:
	    any: workflow result.
	"""

	return bcm_primary.get_node_status(node)

register_workflow(test_get_node_status)
`

	scriptName := "test_get_node_status.star"

	sim, err := bcmsim.NewBCMSimulator(t, "primary")
	if err != nil {
		t.Fatalf("failed to create BCM simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithSimulator("bcm", sim),
	)

	n := "node0001"
	ns, err := sim.GetNodeStatus(n)
	if err != nil {
		t.Fatalf("failed to get node status: %v", err)
	}

	wfRun := env.RunWorkflow(scriptName, "test_get_node_status", map[string]any{
		"node": n,
	})

	if err = wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get workflow result: %v", err)
	}

	// fetching the node status from the workflow result
	var s bcm.NodeStatus
	if err = env.QueryWorkflow(wfRun.GetID(), wfRun.GetRunID(), "test_get_node_status", &s); err != nil {
		t.Fatalf("failed to query workflow: %v", err)
	}

	if s.NodeID != ns.NodeID {
		t.Fatalf("expected node ID to be %s but got %s", ns.NodeID, s.NodeID)
	}

	if s.Status != ns.Status.Status {
		t.Fatalf("expected status to be %s but got %s", ns.Status.Status, s.Status)
	}

	if s.Uptime != ns.Uptime {
		t.Fatalf("expected uptime to be %d but got %d", ns.Uptime, s.Uptime)
	}
}

func TestBCM_GetNodes(t *testing.T) {
	t.Parallel()

	script := `
def test_get_nodes():
	"""test_get_nodes gets all BCM nodes

	Returns:
	  dict: dictionary of node UUIDs to node data
	"""
	return bcm_primary.get_nodes()

register_workflow(test_get_nodes)
`
	scriptName := "test_get_nodes.star"

	sim, err := bcmsim.NewBCMSimulator(t, "primary")
	if err != nil {
		t.Fatalf("failed to create BCM simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithSimulator("bcm", sim),
	)

	wfRun := env.RunWorkflow(scriptName, "test_get_nodes", map[string]any{})

	if err = wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get workflow result: %v", err)
	}

	var nodes map[string]map[string]interface{}
	if err = env.QueryWorkflow(wfRun.GetID(), wfRun.GetRunID(), "test_get_nodes", &nodes); err != nil {
		t.Fatalf("failed to query workflow: %v", err)
	}

	// verify we got some nodes back
	if len(nodes) == 0 {
		t.Fatalf("expected at least one node, got 0")
	}

	// check that each node has expected fields populated by the simulator
	for uuid, nodeData := range nodes {
		if uuid == "" {
			t.Fatalf("expected non-empty UUID")
		}

		hostname, ok := nodeData["hostname"]
		if !ok {
			t.Fatalf("expected hostname field in node data for UUID %s", uuid)
		}
		if hostname == "" {
			t.Fatalf("expected non-empty hostname for UUID %s", uuid)
		}

		childType, ok := nodeData["child_type"]
		if !ok {
			t.Fatalf("expected child_type field in node data for UUID %s", uuid)
		}
		if childType == "" {
			t.Fatalf("expected non-empty child_type for UUID %s", uuid)
		}

		categoryUUID, ok := nodeData["category_uuid"]
		if !ok {
			t.Fatalf("expected category_uuid field in node data for UUID %s", uuid)
		}
		if childType == "HeadNode" {
			if categoryUUID != "" {
				t.Fatalf("expected empty category_uuid for HeadNode UUID %s, got %v", uuid, categoryUUID)
			}
		} else {
			if categoryUUID == "" {
				t.Fatalf("expected non-empty category_uuid for UUID %s", uuid)
			}
		}
	}
}

func TestBCM_GetVendorTags(t *testing.T) {
	t.Parallel()

	script := `
def test_get_vendor_tags():
	"""test_get_vendor_tags gets vendor tags for BCM nodes

	Returns:
	  dict: dictionary of node UUIDs to vendor tags
	"""
	# First get all nodes to get their UUIDs
	nodes = bcm_primary.get_nodes()
	uuids = list(nodes.keys())

	# Then get vendor tags for those UUIDs
	return bcm_primary.get_vendor_tags(uuids)

register_workflow(test_get_vendor_tags)
`
	scriptName := "test_get_vendor_tags.star"

	sim, err := bcmsim.NewBCMSimulator(t, "primary")
	if err != nil {
		t.Fatalf("failed to create BCM simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithSimulator("bcm", sim),
	)

	wfRun := env.RunWorkflow(scriptName, "test_get_vendor_tags", map[string]any{})

	if err = wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get workflow result: %v", err)
	}

	var vendorTags map[string]string
	if err = env.QueryWorkflow(wfRun.GetID(), wfRun.GetRunID(), "test_get_vendor_tags", &vendorTags); err != nil {
		t.Fatalf("failed to query workflow: %v", err)
	}

	// verify we got some vendor tags back
	if len(vendorTags) == 0 {
		t.Fatalf("expected at least one vendor tag, got 0")
	}

	// check that each entry has a valid UUID and vendor tag
	for uuid, vendorTag := range vendorTags {
		if uuid == "" {
			t.Fatalf("expected non-empty UUID")
		}

		if vendorTag == "" {
			t.Fatalf("expected non-empty vendor tag for UUID %s", uuid)
		}
	}

	requireWorkflowActivityRoute(t, env, wfRun, "bcm_primary/get_vendor_tags", "bcm_primary/get_sys_info_collectors")
}

func TestBCM_GetSysinfoGPUsHash(t *testing.T) {
	t.Parallel()

	script := `
def test_get_sysinfo_gpus_hash():
	"""Run the workflow.

	Returns:
	    dict: workflow result.
	"""
	nodes = bcm_primary.get_nodes()
	uuids = list(nodes.keys())
	return bcm_primary.get_sysinfo_gpus_hash(uuids)

register_workflow(test_get_sysinfo_gpus_hash)
`
	scriptName := "test_get_sysinfo_gpus_hash.star"

	sim, err := bcmsim.NewBCMSimulator(t, "primary")
	if err != nil {
		t.Fatalf("failed to create BCM simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithSimulator("bcm", sim),
	)

	wfRun := env.RunWorkflow(scriptName, "test_get_sysinfo_gpus_hash", map[string]any{})

	if err = wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get workflow result: %v", err)
	}

	var gpuHashes map[string]string
	if err = env.QueryWorkflow(wfRun.GetID(), wfRun.GetRunID(), "test_get_sysinfo_gpus_hash", &gpuHashes); err != nil {
		t.Fatalf("failed to query workflow: %v", err)
	}
	if len(gpuHashes) == 0 {
		t.Fatalf("expected at least one GPU hash entry, got 0")
	}
	for uuid, gpuHash := range gpuHashes {
		if uuid == "" {
			t.Fatalf("expected non-empty UUID")
		}
		if gpuHash != "" {
			t.Fatalf("expected empty GPU hash for simulator node %s, got %q", uuid, gpuHash)
		}
	}

	requireWorkflowActivityRoute(t, env, wfRun, "bcm_primary/get_sysinfo_gpus_hash", "bcm_primary/get_sys_info_collectors")
}

func TestBCM_GetSysinfo(t *testing.T) {
	t.Parallel()

	script := `
def test_get_sysinfo():
	"""Run the workflow.

	Returns:
	    dict: workflow result.
	"""
	nodes = bcm_primary.get_nodes()
	uuids = list(nodes.keys())
	return bcm_primary.get_sysinfo(uuids)

register_workflow(test_get_sysinfo)
`
	scriptName := "test_get_sysinfo.star"

	sim, err := bcmsim.NewBCMSimulator(t, "primary")
	if err != nil {
		t.Fatalf("failed to create BCM simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithSimulator("bcm", sim),
	)

	wfRun := env.RunWorkflow(scriptName, "test_get_sysinfo", map[string]any{})

	if err = wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get workflow result: %v", err)
	}

	var sysinfo map[string]map[string]string
	if err = env.QueryWorkflow(wfRun.GetID(), wfRun.GetRunID(), "test_get_sysinfo", &sysinfo); err != nil {
		t.Fatalf("failed to query workflow: %v", err)
	}
	if len(sysinfo) == 0 {
		t.Fatalf("expected at least one sysinfo entry, got 0")
	}
	for uuid, values := range sysinfo {
		if uuid == "" {
			t.Fatalf("expected non-empty UUID")
		}
		if values["vendor_tag"] == "" {
			t.Fatalf("expected non-empty vendor_tag for UUID %s", uuid)
		}
	}

	requireWorkflowActivityRoute(t, env, wfRun, "bcm_primary/get_sysinfo", "bcm_primary/get_sys_info_collectors")
}

func TestBCM_Available(t *testing.T) {
	t.Parallel()

	for testName, testCase := range map[string]struct {
		script          string
		workflowArgs    map[string]any
		expectedResult  bool
		simulatorConfig func(*bcmsim.BCMSimulator)
	}{
		"cmgui service available": {
			script: `
def test_available():
	"""test_available checks if cmgui service is available

	Returns:
	    bool: workflow result.
	"""
	return bcm_primary.is_available(service="cmgui")

register_workflow(test_available)
`,
			workflowArgs:   map[string]any{},
			expectedResult: true,
			// Service is available by default, no configuration needed
		},
		"default service (cmdevice) when not specified": {
			script: `
def test_available():
	"""test_available checks default service availability

	Returns:
	    bool: workflow result.
	"""
	return bcm_primary.is_available()

register_workflow(test_available)
`,
			workflowArgs:   map[string]any{},
			expectedResult: true,
			// Service is available by default, no configuration needed
		},
		"service unavailable returns false": {
			script: `
def test_available():
	"""test_available checks if cmdevice service is unavailable

	Returns:
	    bool: workflow result.
	"""
	return bcm_primary.is_available(service="cmdevice")

register_workflow(test_available)
`,
			workflowArgs:   map[string]any{},
			expectedResult: false,
			simulatorConfig: func(sim *bcmsim.BCMSimulator) {
				sim.SetServiceAvailable("cmdevice", false)
			},
		},
	} {
		t.Run(testName, func(t *testing.T) {
			scriptName := "test_available.star"

			sim, err := bcmsim.NewBCMSimulator(t, "primary")
			if err != nil {
				t.Fatalf("failed to create BCM simulator: %v", err)
			}

			if testCase.simulatorConfig != nil {
				testCase.simulatorConfig(sim)
			}

			env := NewTestEnvironment(t,
				WithScript(scriptName, testCase.script),
				WithSimulator("bcm", sim),
			)

			wfRun := env.RunWorkflow(scriptName, "test_available", testCase.workflowArgs)

			if err = wfRun.Get(t.Context(), nil); err != nil {
				t.Fatalf("failed to get workflow result: %v", err)
			}

			// fetching the availability result from the workflow
			var available bool
			if err = env.QueryWorkflow(wfRun.GetID(), wfRun.GetRunID(), "test_available", &available); err != nil {
				t.Fatalf("failed to query workflow: %v", err)
			}

			if available != testCase.expectedResult {
				t.Fatalf("expected available to be %v, got %v", testCase.expectedResult, available)
			}
		})
	}
}

func TestBCM_GetServerStatus(t *testing.T) {
	t.Parallel()

	script := `
def test_get_server_status():
	"""test_get_server_status gets the BCM server status

	Returns:
	  any: the server status information
	"""
	return bcm_primary.get_server_status()

register_workflow(test_get_server_status)
`
	scriptName := "test_get_server_status.star"

	sim, err := bcmsim.NewBCMSimulator(t, "primary")
	if err != nil {
		t.Fatalf("failed to create BCM simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithSimulator("bcm", sim),
	)

	wfRun := env.RunWorkflow(scriptName, "test_get_server_status", map[string]any{})

	if err = wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get workflow result: %v", err)
	}

	// fetching the server status from the workflow result
	var status *bcm.ServerStatus
	if err = env.QueryWorkflow(wfRun.GetID(), wfRun.GetRunID(), "test_get_server_status", &status); err != nil {
		t.Fatalf("failed to query workflow: %v", err)
	}

	if status == nil {
		t.Fatalf("expected non-nil status")
	}

	// Verify the response structure
	if status.BaseType != "CMDaemonStatus" {
		t.Fatalf("expected baseType to be 'CMDaemonStatus', got %s", status.BaseType)
	}

	if status.Version == "" {
		t.Fatalf("expected non-empty version")
	}

	if status.State != "running" {
		t.Fatalf("expected state to be 'running', got %s", status.State)
	}

	if status.Uptime == 0 {
		t.Fatalf("expected non-zero uptime")
	}

	if status.SessionCount == 0 {
		t.Fatalf("expected non-zero sessionCount")
	}

	if status.HttpdNumWorkers == 0 {
		t.Fatalf("expected non-zero httpdNumWorkers")
	}
}

func TestBCM_GetCategories(t *testing.T) {
	t.Parallel()

	script := `
def test_get_categories():
	"""test_get_categories gets all BCM categories

	Returns:
	  dict: dictionary of category UUIDs to names
	"""
	return bcm_primary.get_categories()

register_workflow(test_get_categories)
`
	scriptName := "test_get_categories.star"

	sim, err := bcmsim.NewBCMSimulator(t, "primary")
	if err != nil {
		t.Fatalf("failed to create BCM simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithSimulator("bcm", sim),
	)

	wfRun := env.RunWorkflow(scriptName, "test_get_categories", map[string]any{})

	if err = wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get workflow result: %v", err)
	}

	var categories map[string]string
	if err = env.QueryWorkflow(wfRun.GetID(), wfRun.GetRunID(), "test_get_categories", &categories); err != nil {
		t.Fatalf("failed to query workflow: %v", err)
	}

	expected := sim.GetCategories()
	if len(categories) != len(expected) {
		t.Fatalf("expected %d categories, got %d", len(expected), len(categories))
	}

	for _, cat := range expected {
		name, ok := categories[cat.UUID]
		if !ok {
			t.Fatalf("expected category UUID %s in result", cat.UUID)
		}
		if name != cat.Name {
			t.Fatalf("expected category name %s for UUID %s, got %s", cat.Name, cat.UUID, name)
		}
	}
}

func uint64Ptr(v uint64) *uint64 {
	return &v
}

type workflowRunID interface {
	GetID() string
	GetRunID() string
}

func requireWorkflowActivityRoute(t *testing.T, env *TestEnvironment, wfRun workflowRunID, wantScheduled, wantNotScheduled string) {
	t.Helper()

	historyIter := env.TemporalService.GetClient().GetWorkflowHistory(t.Context(), wfRun.GetID(), wfRun.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	scheduledActivities := make(map[string]bool)
	for historyIter.HasNext() {
		event, err := historyIter.Next()
		if err != nil {
			t.Fatalf("failed to read workflow history: %v", err)
		}
		attrs := event.GetActivityTaskScheduledEventAttributes()
		if attrs == nil {
			continue
		}
		scheduledActivities[attrs.GetActivityType().GetName()] = true
	}

	if !scheduledActivities[wantScheduled] {
		t.Fatalf("expected workflow history to schedule %s; scheduled activities: %v", wantScheduled, scheduledActivities)
	}
	if scheduledActivities[wantNotScheduled] {
		t.Fatalf("expected workflow history not to schedule %s; scheduled activities: %v", wantNotScheduled, scheduledActivities)
	}
}

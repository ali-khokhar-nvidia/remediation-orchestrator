// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	enums "go.temporal.io/api/enums/v1"
	"golang.org/x/sync/errgroup"
	coreV1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metaV1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	kwait "k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/retry"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/kwok"
	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/kubernetes"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

var nodeActionGVR = schema.GroupVersionResource{
	Group:    "workflow.example.com",
	Version:  "v1alpha1",
	Resource: "nodeactions",
}

var externalRemediationGVR = schema.GroupVersionResource{
	Group:    "nvsentinel.dgxc.nvidia.com",
	Version:  "v1",
	Resource: "externalremediationrequests",
}

var maintenanceRequestGVR = schema.GroupVersionResource{
	Group:    "nvsentinel.dgxc.nvidia.com",
	Version:  "v1",
	Resource: "maintenancerequests",
}

func TestKubernetesModule(t *testing.T) {
	t.Parallel()

	script := `
def remove_taint_fn(cluster_name, node_name, taint_key):
    """Removes a taint from a node.

    Args:
        cluster_name: string, cluster name
        node_name: string, node name
        taint_key: string, taint key
    """
    kubernetes.remove_taint(cluster_name, node_name, taint_key)

def uncordon_node_fn(cluster_name, node_name):
    """Uncordons a node.

    Args:
        cluster_name: string, cluster name
        node_name: string, node name
    """
    kubernetes.uncordon(cluster_name, node_name)

def cr_handler_fn(cluster_name, node_name, cr_name, gvr_group, gvr_version, gvr_resource):
    """Handles a CR for a node.

    Args:
        cluster_name: string, cluster name
        node_name: string, node name
        cr_name: string, CR name
        gvr_group: string, GVR group
        gvr_version: string, GVR version
        gvr_resource: string, GVR resource
    """
    print("Handling CR " + cr_name + " for node " + node_name + " in cluster " + cluster_name)
    gvr = kubernetes.gvr(gvr_group, gvr_version, gvr_resource)
    kubernetes.mark_cr_complete(cluster_name, cr_name, gvr)
    print("Marked CR complete: " + cr_name)

def extrr_handler_fn(cluster_name, node_name, cr_name, gvr_group, gvr_version, gvr_resource, health_event):
    """Handles an ExternalRemediationRequest ready for external remediation.

    Args:
        cluster_name: string, cluster name
        node_name: string, node name
        cr_name: string, CR name
        gvr_group: string, GVR group
        gvr_version: string, GVR version
        gvr_resource: string, GVR resource
        health_event: dict[string:any], NVSentinel health event from spec.healthEvent
    """
    print("Handling ExtRR " + cr_name + " for node " + node_name + " in cluster " + cluster_name)
    gvr = kubernetes.gvr(gvr_group, gvr_version, gvr_resource)
    kubernetes.set_cr_condition(cluster_name, cr_name, gvr, "ExternalRemediationComplete", "True", "RepairComplete", "Remediation completed for " + node_name)
    print("Marked ExtRR complete: " + cr_name)

def create_maintenance_request_fn(cluster_name, request_name, node_name, check_name, start_time):
    """Creates an NVSentinel MaintenanceRequest.

    Args:
        cluster_name: string, cluster name
        request_name: string, MaintenanceRequest CR name
        node_name: string, node to take offline
        check_name: string, maintenance reason identifier
        start_time: string, RFC3339 maintenance start time
    """
    health_event = {
        "version": 1,
        "agent": "maestro",
        "componentClass": "node",
        "checkName": check_name,
        "recommendedAction": "CUSTOM",
        "customRecommendedAction": "external-remediation",
        "nodeName": node_name,
    }
    kubernetes.create_maintenance_request(cluster_name, request_name, health_event, start_time)

    request = kubernetes.get_cr(cluster_name, request_name, MAINTENANCE_REQUEST_GVR)
    if request["spec"]["healthEvent"]["nodeName"] != node_name:
        fail("created MaintenanceRequest has the wrong nodeName")
    if request["spec"]["startTime"] != start_time:
        fail("created MaintenanceRequest has the wrong startTime")

def delete_maintenance_request_fn(cluster_name, request_name):
    """Deletes an NVSentinel MaintenanceRequest.

    Args:
        cluster_name: string, cluster name
        request_name: string, MaintenanceRequest CR name
    """
    kubernetes.delete_maintenance_request(cluster_name, request_name)

def update_and_get_cr_status_fn(cluster_name, cr_name):
    """Updates status fields on a CR, then reads them back to verify.

    Args:
        cluster_name: string, cluster name
        cr_name: string, CR name

    Returns:
        dict: workflow result.
    """
    gvr = kubernetes.gvr("workflow.example.com", "v1alpha1", "nodeactions")

    kubernetes.update_cr_status(cluster_name, cr_name, gvr, "phase", "PENDING")
    kubernetes.update_cr_status(cluster_name, cr_name, gvr, "trackingId", "tracking-12345")

    cr = kubernetes.get_cr(cluster_name, cr_name, gvr)
    phase = cr["status"]["phase"]
    tracking_id = cr["status"]["trackingId"]

    return {"phase": phase, "trackingId": tracking_id}

def wait_for_cr_change_fn(cluster_name, cr_name):
    """Waits for a CR's phase to reach a target value.

    Args:
        cluster_name: string, cluster name
        cr_name: string, CR name
    """
    gvr = kubernetes.gvr("workflow.example.com", "v1alpha1", "nodeactions")
    kubernetes.wait_for_cr_change(cluster_name, cr_name, gvr, "phase", "READY", timeout="60s")

def set_cr_condition_fn(cluster_name, cr_name):
    """Sets conditions on a CR and verifies upsert behavior.

    Args:
        cluster_name: string, cluster name
        cr_name: string, CR name
    """
    gvr = kubernetes.gvr("workflow.example.com", "v1alpha1", "nodeactions")
    # Set initial condition as Unknown, then update to True (upsert)
    kubernetes.set_cr_condition(cluster_name, cr_name, gvr, "ActionComplete", "Unknown", "ActionStarted", "Action in progress")
    kubernetes.set_cr_condition(cluster_name, cr_name, gvr, "ActionComplete", "True", "ActionFinished", "Action finished")
    # Set a second condition type
    kubernetes.set_cr_condition(cluster_name, cr_name, gvr, "ActionValidated", "True", "ValidationPassed", "Action validation passed")

def update_cr_metadata_fn(cluster_name, cr_name):
    """Updates metadata on a CR (finalizers, labels, annotations).

    Args:
        cluster_name: string, cluster name
        cr_name: string, CR name
    """
    gvr = kubernetes.gvr("workflow.example.com", "v1alpha1", "nodeactions")
    kubernetes.update_cr_metadata(cluster_name, cr_name, gvr, add_finalizers=["maestro.nvidia.com/test-protection"], labels={"managed-by": "maestro"}, annotations={"maestro.nvidia.com/workflow-id": "test-123"})

def remove_cr_finalizer_fn(cluster_name, cr_name):
    """Removes a finalizer from a CR.

    Args:
        cluster_name: string, cluster name
        cr_name: string, CR name
    """
    gvr = kubernetes.gvr("workflow.example.com", "v1alpha1", "nodeactions")
    kubernetes.update_cr_metadata(cluster_name, cr_name, gvr, remove_finalizers=["maestro.nvidia.com/test-protection"])

def list_nodes_fn(cluster_name):
    """Lists nodes in a cluster and verifies the result.

    Args:
        cluster_name: string, cluster name
    """
    result = kubernetes.list_nodes(cluster_name)
    nodes = result.nodes
    if len(nodes) == 0:
        fail("expected at least one node, got 0")
    for node in nodes:
        if node.name == "":
            fail("expected node name to be non-empty")
        if node.cluster != cluster_name:
            fail("expected cluster " + cluster_name + ", got " + node.cluster)

def list_crs_fn(cluster_name, cr_name):
    """Lists CRs and verifies the result contains the expected CR.

    Args:
        cluster_name: string, cluster name
        cr_name: string, expected CR name
    """
    gvr = kubernetes.gvr("workflow.example.com", "v1alpha1", "nodeactions")
    result = kubernetes.list_crs(cluster_name, gvr)
    crs = result.crs
    if len(crs) == 0:
        fail("expected at least one CR, got 0")
    found = False
    for cr in crs:
        if cr.name == cr_name:
            found = True
            if cr.node_name == "":
                fail("expected node_name to be non-empty for CR " + cr_name)
            if cr.created_at == "":
                fail("expected created_at to be non-empty for CR " + cr_name)
    if not found:
        fail("expected to find CR " + cr_name + " in list")

def get_cr_fn(cluster_name, cr_name):
    """Fetches a full CR and reads fields via dict access.

    Args:
        cluster_name: string, cluster name
        cr_name: string, CR name

    Returns:
        dict: workflow result.
    """
    gvr = kubernetes.gvr("workflow.example.com", "v1alpha1", "nodeactions")
    cr = kubernetes.get_cr(cluster_name, cr_name, gvr)

    return {"action": cr["spec"]["action"], "nodeName": cr["spec"]["nodeName"]}

remove_taint_wf = register_workflow(remove_taint_fn)
uncordon_wf = register_workflow(uncordon_node_fn)
cr_handler_wf = register_workflow(cr_handler_fn)
extrr_handler_wf = register_workflow(extrr_handler_fn)
create_maintenance_request_wf = register_workflow(create_maintenance_request_fn)
delete_maintenance_request_wf = register_workflow(delete_maintenance_request_fn)
update_and_get_cr_status_wf = register_workflow(update_and_get_cr_status_fn)
wait_for_cr_change_wf = register_workflow(wait_for_cr_change_fn)
set_cr_condition_wf = register_workflow(set_cr_condition_fn)
update_cr_metadata_wf = register_workflow(update_cr_metadata_fn)
remove_cr_finalizer_wf = register_workflow(remove_cr_finalizer_fn)
list_nodes_wf = register_workflow(list_nodes_fn)
list_crs_wf = register_workflow(list_crs_fn)
get_cr_wf = register_workflow(get_cr_fn)

NODE_ACTION_GVR = kubernetes.gvr("workflow.example.com", "v1alpha1", "nodeactions")
EXTRR_GVR = kubernetes.external_remediation_gvr
MAINTENANCE_REQUEST_GVR = kubernetes.maintenance_request_gvr
`
	ctx := context.Background()

	scriptName := "uncordon_and_remove_taint.star"

	kwok, err := kwok.NewKwok(t)
	if err != nil {
		t.Fatalf("couldn't create kwok clusters: %v", err)
	}

	nodeActionDefinition := nodeActionCRD()
	externalRemediationCRD := nvsentinelExternalRemediationCRD()
	maintenanceRequestCRD := nvsentinelMaintenanceRequestCRD()

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithSimulator("kwok", kwok),
		WithModuleConfig("signalstore", `disable_cleanup = true`),
	)

	if err := addCRD(env, nodeActionDefinition); err != nil {
		t.Fatalf("failed to apply node action CRD: %v", err)
	}
	if err := addCRD(env, externalRemediationCRD); err != nil {
		t.Fatalf("failed to apply external remediation CRD: %v", err)
	}
	if err := addCRD(env, maintenanceRequestCRD); err != nil {
		t.Fatalf("failed to apply maintenance request CRD: %v", err)
	}

	t.Run("UncordonAndRemoveTaint", func(t *testing.T) {
		testUncordonAndRemoveTaint(t, ctx, env, kwok.KubeConfigPath, scriptName)
	})

	t.Run("Entrypoints", func(t *testing.T) {
		testEntrypoints(t, ctx, env, kwok.KubeConfigPath, script, scriptName)
	})

	t.Run("OnCRCreatedEntrypoint", func(t *testing.T) {
		testOnCRCreatedEntrypoint(t, ctx, env, kwok.KubeConfigPath, script, scriptName)
	})

	t.Run("MultipleCRsMultipleNodes", func(t *testing.T) {
		testMultipleCRsMultipleNodes(t, ctx, env, kwok.KubeConfigPath, script, scriptName)
	})

	t.Run("DuplicateCRWorkflowPrevention", func(t *testing.T) {
		testDuplicateCRWorkflowPrevention(t, ctx, env, kwok.KubeConfigPath, script, scriptName)
	})

	t.Run("OnExternalRemediationEntrypoint", func(t *testing.T) {
		testOnExternalRemediationEntrypoint(t, ctx, env, kwok.KubeConfigPath, script, scriptName)
	})

	t.Run("ExternalRemediationNoTriggerBeforeOwnershipReleased", func(t *testing.T) {
		testExternalRemediationNoTriggerBeforeOwnershipReleased(t, ctx, env, kwok.KubeConfigPath, script, scriptName)
	})

	t.Run("MultipleExtRRsMultipleNodes", func(t *testing.T) {
		testMultipleExtRRsMultipleNodes(t, ctx, env, kwok.KubeConfigPath, script, scriptName)
	})

	t.Run("DuplicateExtRRWorkflowPrevention", func(t *testing.T) {
		testDuplicateExtRRWorkflowPrevention(t, ctx, env, kwok.KubeConfigPath, script, scriptName)
	})

	t.Run("MaintenanceRequestLifecycle", func(t *testing.T) {
		testMaintenanceRequestLifecycle(t, ctx, env, kwok.KubeConfigPath, scriptName)
	})

	t.Run("UpdateAndGetCRStatus", func(t *testing.T) {
		testUpdateAndGetCRStatus(t, ctx, env, kwok.KubeConfigPath, scriptName)
	})

	t.Run("WaitForCRChange", func(t *testing.T) {
		testWaitForCRChange(t, ctx, env, kwok.KubeConfigPath, scriptName)
	})

	t.Run("SetCRCondition", func(t *testing.T) {
		testSetCRCondition(t, ctx, env, kwok.KubeConfigPath, scriptName)
	})

	t.Run("UpdateCRMetadata", func(t *testing.T) {
		testUpdateCRMetadata(t, ctx, env, kwok.KubeConfigPath, scriptName)
	})

	t.Run("ListNodes", func(t *testing.T) {
		testListNodes(t, ctx, env, scriptName)
	})

	t.Run("ListCRs", func(t *testing.T) {
		testListCRs(t, ctx, env, kwok.KubeConfigPath, scriptName)
	})

	t.Run("GetHostnamesInDomain", func(t *testing.T) {
		testGetHostnamesInDomain(t, kwok.KubeConfigPath)
	})

	t.Run("GetCR", func(t *testing.T) {
		testGetCR(t, ctx, env, kwok.KubeConfigPath, scriptName)
	})
}

func TestKubernetes_DynamicOnCordonEntrypoint(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	kwok, err := kwok.NewKwok(t)
	if err != nil {
		t.Fatalf("couldn't create kwok clusters: %v", err)
	}

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithSimulator("kwok", kwok),
		WithModuleConfig("testing", ""),
	)

	tenantID := "dynamic-kubernetes-cordon"
	tenantUUID := env.CreateTestTenant(tenantID)
	scriptName := "dynamic_kubernetes_on_cordon.star"
	callbackName := "dynamic_cordon_callback"
	clusterName := "kwok-cluster-0"
	nodeName := "kwok-node-5"
	taintKey := "dynamic-cordon-taint"

	if err := env.AddScriptWithTenant(scriptName, fmt.Sprintf(`
def test_list_nodes(cluster_name):
    """Lists nodes through dynamically loaded Kubernetes.

    Args:
        cluster_name: string, cluster name
    """
    result = kubernetes.list_nodes(cluster_name)
    testing.assert(True, len(result.nodes) > 0)

def on_cordon_callback(cluster_name, node_name):
    """Handles a dynamically detected cordoned node.

    Args:
        cluster_name: string, cluster name
        node_name: string, node name
    """
    testing.assert(%q, cluster_name)
    testing.assert(%q, node_name)

register_workflow(test_list_nodes)
wf = register_workflow(on_cordon_callback)
kubernetes.on_cordon(%q, wf, %q, args={"cluster_name": %q})
`, clusterName, nodeName, callbackName, clusterName, clusterName), tenantUUID.String()); err != nil {
		t.Fatalf("couldn't add script %q: %v", scriptName, err)
	}

	listNodesRun := env.RunWorkflow(scriptName, "test_list_nodes", map[string]string{
		"cluster_name": clusterName,
	}, WithTenantUUID(tenantUUID.String()))
	if err := listNodesRun.Get(ctx, nil); err != nil {
		t.Fatalf("dynamic Kubernetes list_nodes workflow failed: %v", err)
	}

	syncRes := TriggerBootstrapScheduleSync(t, env, moduleloader.SyncModuleSchedulesScheduleID)
	if len(syncRes.Errors) != 0 {
		t.Fatalf("dynamic module schedule sync returned errors: %v", syncRes.Errors)
	}

	scheduleID := core.TenantScopedScheduleID(tenantUUID.String(), tenantID, kubernetes.SyncNodesScheduleID)
	scheduled := temporaltest.TriggerScheduledWorkflowRun(t, ctx, env.TemporalService.GetClient(), scheduleID)
	var initialResult kubernetes.SyncAllNodesAndTriggerResult
	if err := scheduled.Get(ctx, &initialResult); err != nil {
		t.Fatalf("couldn't get initial dynamic scheduled workflow for %s: %v", scheduleID, err)
	}
	if initialResult.NumNodes != 20 {
		t.Fatalf("expected 20 nodes, got %d", initialResult.NumNodes)
	}
	if initialResult.NumCordonedNodes != 0 {
		t.Fatalf("expected 0 cordoned nodes, got %d", initialResult.NumCordonedNodes)
	}

	cordonAndAddTaint(t, kwok.KubeConfigPath, clusterName, nodeName, taintKey)
	assertCordonedAndHasTaint(t, kwok.KubeConfigPath, clusterName, nodeName, taintKey)

	scheduled = temporaltest.TriggerScheduledWorkflowRun(t, ctx, env.TemporalService.GetClient(), scheduleID)
	var cordonResult kubernetes.SyncAllNodesAndTriggerResult
	if err := scheduled.Get(ctx, &cordonResult); err != nil {
		t.Fatalf("couldn't get dynamic scheduled workflow for %s: %v", scheduleID, err)
	}
	if cordonResult.NumCordonedNodes != 1 {
		t.Fatalf("expected 1 cordoned node, got %d", cordonResult.NumCordonedNodes)
	}

	rawWorkflowID := kubernetes.GetOnCordonWorkflowID(scriptName, callbackName, nodeName, getKwokNodeUID(t, kwok.KubeConfigPath, clusterName, nodeName))
	wfID := tenant.ScopedID(tenantID, tenantUUID.String(), rawWorkflowID)
	wfRun := env.TemporalService.GetClient().GetWorkflow(ctx, wfID, "")
	if err := wfRun.Get(ctx, nil); err != nil {
		t.Fatalf("couldn't get dynamic on_cordon workflow result: %v", err)
	}
}

func TestKubernetes_PerTenantNodeStateAndCallbacksDoNotCollide(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	kwok, err := kwok.NewKwok(t)
	if err != nil {
		t.Fatalf("couldn't create kwok clusters: %v", err)
	}

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithSimulator("kwok", kwok),
		WithModuleConfig("testing", ""),
	)
	if err := addCRD(env, nodeActionCRD()); err != nil {
		t.Fatalf("failed to apply CRD: %v", err)
	}

	tenantAID := "dynamic-kubernetes-tenant-a"
	tenantBID := "dynamic-kubernetes-tenant-b"
	tenantAUUID := env.CreateTestTenant(tenantAID)
	tenantBUUID := env.CreateTestTenant(tenantBID)

	scriptName := "dynamic_kubernetes_tenant_callbacks.star"
	cordonCallbackName := "tenant_cordon_callback"
	crCallbackName := "tenant_cr_callback"
	clusterName := "kwok-cluster-0"
	nodeName := "kwok-node-6"
	taintKey := "tenant-cordon-taint"
	crName := "node-action-tenant-scoped"

	script := fmt.Sprintf(`
def on_cordon_callback(cluster_name, node_name):
    """Handles a tenant-scoped cordoned node callback.

    Args:
        cluster_name: string, cluster name
        node_name: string, node name
    """
    testing.assert(%q, cluster_name)
    testing.assert(%q, node_name)

def on_cr_callback(cluster_name, node_name, cr_name, gvr_group, gvr_version, gvr_resource):
    """Handles a tenant-scoped CR-created callback.

    Args:
        cluster_name: string, cluster name
        node_name: string, node name
        cr_name: string, CR name
        gvr_group: string, GVR group
        gvr_version: string, GVR version
        gvr_resource: string, GVR resource
    """
    testing.assert(%q, cluster_name)
    testing.assert(%q, node_name)
    testing.assert(%q, cr_name)
    testing.assert("workflow.example.com", gvr_group)
    testing.assert("v1alpha1", gvr_version)
    testing.assert("nodeactions", gvr_resource)

cordon_wf = register_workflow(on_cordon_callback)
cr_wf = register_workflow(on_cr_callback)
node_action_gvr = kubernetes.gvr("workflow.example.com", "v1alpha1", "nodeactions")
kubernetes.on_cordon(%q, cordon_wf, %q, args={"cluster_name": %q})
kubernetes.on_cr_created(%q, cr_wf, %q, node_action_gvr)
`, clusterName, nodeName, clusterName, nodeName, crName, cordonCallbackName, clusterName, clusterName, crCallbackName, clusterName)

	if err := env.AddScriptWithTenant(scriptName, script, tenantAUUID.String()); err != nil {
		t.Fatalf("couldn't add tenant A script %q: %v", scriptName, err)
	}
	if err := env.AddScriptWithTenant(scriptName, script, tenantBUUID.String()); err != nil {
		t.Fatalf("couldn't add tenant B script %q: %v", scriptName, err)
	}

	createNodeActionCR(t, kwok.KubeConfigPath, clusterName, crName, nodeName)
	t.Cleanup(func() {
		deleteNodeActionCR(t, kwok.KubeConfigPath, clusterName, crName)
	})
	crUID := getNodeActionCRUID(t, kwok.KubeConfigPath, clusterName, crName)

	cordonAndAddTaint(t, kwok.KubeConfigPath, clusterName, nodeName, taintKey)
	assertCordonedAndHasTaint(t, kwok.KubeConfigPath, clusterName, nodeName, taintKey)

	syncRes := TriggerBootstrapScheduleSync(t, env, moduleloader.SyncModuleSchedulesScheduleID)
	if len(syncRes.Errors) != 0 {
		t.Fatalf("dynamic module schedule sync returned errors: %v", syncRes.Errors)
	}

	for _, tc := range []struct {
		tenantID   string
		tenantUUID string
	}{
		{tenantID: tenantAID, tenantUUID: tenantAUUID.String()},
		{tenantID: tenantBID, tenantUUID: tenantBUUID.String()},
	} {
		t.Run(tc.tenantID, func(t *testing.T) {
			scheduleID := core.TenantScopedScheduleID(tc.tenantUUID, tc.tenantID, kubernetes.SyncNodesScheduleID)
			scheduled := temporaltest.TriggerScheduledWorkflowRun(t, ctx, env.TemporalService.GetClient(), scheduleID)
			var result kubernetes.SyncAllNodesAndTriggerResult
			if err := scheduled.Get(ctx, &result); err != nil {
				t.Fatalf("couldn't get scheduled workflow for %s: %v", scheduleID, err)
			}
			if result.NumCordonedNodes != 1 {
				t.Fatalf("NumCordonedNodes = %d, want 1", result.NumCordonedNodes)
			}
			if result.NumPendingCRs != 1 {
				t.Fatalf("NumPendingCRs = %d, want 1", result.NumPendingCRs)
			}

			rawCordonWorkflowID := kubernetes.GetOnCordonWorkflowID(scriptName, cordonCallbackName, nodeName, getKwokNodeUID(t, kwok.KubeConfigPath, clusterName, nodeName))
			cordonWorkflowID := tenant.ScopedID(tc.tenantID, tc.tenantUUID, rawCordonWorkflowID)
			if err := env.TemporalService.GetClient().GetWorkflow(ctx, cordonWorkflowID, "").Get(ctx, nil); err != nil {
				t.Fatalf("couldn't get tenant-scoped on_cordon workflow %s: %v", cordonWorkflowID, err)
			}

			rawCRWorkflowID := kubernetes.GetOnCRCreatedWorkflowID(scriptName, crCallbackName, clusterName, crName, crUID)
			crWorkflowID := tenant.ScopedID(tc.tenantID, tc.tenantUUID, rawCRWorkflowID)
			if err := env.TemporalService.GetClient().GetWorkflow(ctx, crWorkflowID, "").Get(ctx, nil); err != nil {
				t.Fatalf("couldn't get tenant-scoped on_cr_created workflow %s: %v", crWorkflowID, err)
			}

			var count int
			err := env.Pool.QueryRow(ctx,
				`SELECT COUNT(*) FROM kubernetes_nodes WHERE tenant_uuid = $1 AND cluster_name = $2 AND name = $3`,
				tc.tenantUUID, clusterName, nodeName).Scan(&count)
			if err != nil {
				t.Fatalf("couldn't query tenant kubernetes_nodes: %v", err)
			}
			if count != 1 {
				t.Fatalf("tenant %s kubernetes_nodes count = %d, want 1", tc.tenantID, count)
			}
		})
	}

	var defaultTenantCount int
	if err := env.Pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM kubernetes_nodes WHERE tenant_uuid = $1 AND cluster_name = $2 AND name = $3`,
		tenant.DefaultTenantUUID, clusterName, nodeName).Scan(&defaultTenantCount); err != nil {
		t.Fatalf("couldn't query default tenant kubernetes_nodes: %v", err)
	}
	if defaultTenantCount != 0 {
		t.Fatalf("default tenant kubernetes_nodes count = %d, want 0", defaultTenantCount)
	}

	var totalCount int
	if err := env.Pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM kubernetes_nodes WHERE cluster_name = $1 AND name = $2`,
		clusterName, nodeName).Scan(&totalCount); err != nil {
		t.Fatalf("couldn't query total kubernetes_nodes: %v", err)
	}
	if totalCount != 2 {
		t.Fatalf("total kubernetes_nodes count = %d, want 2", totalCount)
	}
}

func testUncordonAndRemoveTaint(t *testing.T, ctx context.Context, env *TestEnvironment, kubeConfigPath string, scriptName string) {
	taintKey := "some-taint-key"
	nodesToTaint := 3
	clusterCount := 2
	var eg errgroup.Group
	eg.SetLimit(nodesToTaint * clusterCount * 2)

	for i := range nodesToTaint {
		nodeName := fmt.Sprintf("kwok-node-%d", i)

		for c := range clusterCount {
			clusterName := fmt.Sprintf("kwok-cluster-%d", c)
			cordonAndAddTaint(t, kubeConfigPath, clusterName, nodeName, taintKey)
			assertCordonedAndHasTaint(t, kubeConfigPath, clusterName, nodeName, taintKey)

			removeTaintRun := env.RunWorkflow(scriptName, "remove_taint_fn", map[string]string{
				"cluster_name": clusterName,
				"node_name":    nodeName,
				"taint_key":    taintKey,
			})
			eg.Go(func() error {
				return removeTaintRun.Get(ctx, nil)
			})

			uncordonRun := env.RunWorkflow(scriptName, "uncordon_node_fn", map[string]string{
				"cluster_name": clusterName,
				"node_name":    nodeName,
			})
			eg.Go(func() error {
				return uncordonRun.Get(ctx, nil)
			})
		}
	}

	if err := eg.Wait(); err != nil {
		t.Fatal(err)
	}

	for i := range nodesToTaint {
		nodeName := fmt.Sprintf("kwok-node-%d", i)

		for c := range clusterCount {
			clusterName := fmt.Sprintf("kwok-cluster-%d", c)
			assertUncordonedAndNoTaint(t, kubeConfigPath, clusterName, nodeName, taintKey)
		}
	}
}

func assertNodeTaint(t *testing.T, kubeConfigPath string, cluster, nodeName, taintKey, wantValue string, wantEffect coreV1.TaintEffect) {
	ctx := context.Background()
	acts := kubernetes.NewActivities(kubeConfigPath)
	clientset, err := acts.ClientsetForContext(cluster)
	if err != nil {
		t.Fatalf("couldn't get clientset for cluster %q: %v", cluster, err)
	}
	node, err := clientset.CoreV1().Nodes().Get(ctx, nodeName, metaV1.GetOptions{})
	if err != nil {
		t.Fatalf("couldn't get node %q for cluster %q: %v", nodeName, cluster, err)
	}
	matches := make([]coreV1.Taint, 0)
	for _, taint := range node.Spec.Taints {
		if taint.Key == taintKey {
			matches = append(matches, taint)
		}
	}
	if len(matches) != 1 {
		t.Fatalf("taints with key %q on node %q = %+v, want exactly one", taintKey, nodeName, matches)
	}
	if matches[0].Value != wantValue || matches[0].Effect != wantEffect {
		t.Fatalf("taint = %+v, want value %q and effect %q", matches[0], wantValue, wantEffect)
	}
}

func testEntrypoints(t *testing.T, ctx context.Context, env *TestEnvironment, kubeConfigPath string, script, scriptName string) {
	clusterName := "kwok-cluster-0"
	nodeName := "kwok-node-5"
	taintKey := "taint-key-does-not-exist"

	// init db
	triggerKubernetesSync(t, env, 20, 0)
	assertUncordonedAndNoTaint(t, kubeConfigPath, clusterName, nodeName, taintKey)

	// cordon and taint node
	cordonAndAddTaint(t, kubeConfigPath, clusterName, nodeName, taintKey)
	assertCordonedAndHasTaint(t, kubeConfigPath, clusterName, nodeName, taintKey)

	// add on cordon entrypoint to script
	scriptWithEntrypoint := script + fmt.Sprintf(`
kubernetes.on_cordon("instant_uncordon", uncordon_wf, "%s", args={"cluster_name": "%s"})
`, clusterName, clusterName)
	if err := env.AddScript(scriptName, scriptWithEntrypoint); err != nil {
		t.Fatalf("couldn't add script %q: %v", scriptName, err)
	}
	triggerKubernetesSync(t, env, 20, 1)

	// get triggered on cordon entrypoint
	wfID := kubernetes.GetOnCordonWorkflowID(scriptName, "instant_uncordon", nodeName, getKwokNodeUID(t, kubeConfigPath, clusterName, nodeName))
	uncordonRun := env.TemporalService.GetClient().GetWorkflow(ctx, wfID, "")
	if err := uncordonRun.Get(ctx, nil); err != nil {
		t.Fatalf("couldn't get triggered uncordon workflow: %v", err)
	}

	// remove taint with a workflow
	removeTaintRun := env.RunWorkflow(scriptName, "remove_taint_fn", map[string]string{
		"cluster_name": clusterName,
		"node_name":    nodeName,
		"taint_key":    taintKey,
	})
	if err := removeTaintRun.Get(ctx, nil); err != nil {
		t.Fatalf("couldn't remove taint: %v", err)
	}

	assertUncordonedAndNoTaint(t, kubeConfigPath, clusterName, nodeName, taintKey)
}

func testOnCRCreatedEntrypoint(t *testing.T, ctx context.Context, env *TestEnvironment, kubeConfigPath string, script, scriptName string) {
	clusterName := "kwok-cluster-0"
	nodeName := "kwok-node-7"
	crName := "node-action-" + nodeName

	// init db and confirm there are no pending CRs
	triggerKubernetesSyncWithCRAssert(t, env, 0)

	createNodeActionCR(t, kubeConfigPath, clusterName, crName, nodeName)
	t.Cleanup(func() {
		deleteNodeActionCR(t, kubeConfigPath, clusterName, crName)
	})

	scriptWithEntrypoint := script + fmt.Sprintf(`
kubernetes.on_cr_created("instant_cr_handler", cr_handler_wf, "%s", NODE_ACTION_GVR)
`, clusterName)
	if err := env.AddScript(scriptName, scriptWithEntrypoint); err != nil {
		t.Fatalf("couldn't add script %q: %v", scriptName, err)
	}

	// trigger sync - should find 1 pending CR
	triggerKubernetesSyncWithCRAssert(t, env, 1)

	// verify that the workflow was launched (using CR name + UID in workflow ID)
	crUID := getNodeActionCRUID(t, kubeConfigPath, clusterName, crName)
	wfID := kubernetes.GetOnCRCreatedWorkflowID(scriptName, "instant_cr_handler", clusterName, crName, crUID)
	crHandlerRun := env.TemporalService.GetClient().GetWorkflow(ctx, wfID, "")
	if err := crHandlerRun.Get(ctx, nil); err != nil {
		t.Fatalf("couldn't get triggered CR handler workflow: %v", err)
	}

	t.Logf("Successfully verified on_cr_created entrypoint triggered workflow %s", wfID)

	// verify that mark_cr_complete set the completionTime
	assertNodeActionCRCompleted(t, kubeConfigPath, clusterName, crName)

	// trigger another sync and verify NO new workflow is created (completionTime prevents duplicates)
	triggerKubernetesSyncWithCRAssert(t, env, 0)
	t.Logf("Successfully verified no duplicate workflow created after completionTime was set")
}

// testMultipleCRsMultipleNodes verifies that CRs for different nodes each trigger their own workflow.
// This tests that the sync correctly handles multiple pending CRs across different nodes.
func testMultipleCRsMultipleNodes(t *testing.T, ctx context.Context, env *TestEnvironment, kubeConfigPath string, script, scriptName string) {
	clusterName := "kwok-cluster-0"
	nodeName1 := "kwok-node-8"
	nodeName2 := "kwok-node-9"
	crName1 := "node-action-" + nodeName1
	crName2 := "node-action-" + nodeName2

	scriptWithEntrypoint := script + fmt.Sprintf(`
kubernetes.on_cr_created("cr_handler", cr_handler_wf, "%s", NODE_ACTION_GVR)
`, clusterName)
	if err := env.AddScript(scriptName, scriptWithEntrypoint); err != nil {
		t.Fatalf("couldn't add script %q: %v", scriptName, err)
	}

	// create CRs for two different nodes
	createNodeActionCR(t, kubeConfigPath, clusterName, crName1, nodeName1)
	createNodeActionCR(t, kubeConfigPath, clusterName, crName2, nodeName2)
	t.Cleanup(func() {
		deleteNodeActionCR(t, kubeConfigPath, clusterName, crName1)
		deleteNodeActionCR(t, kubeConfigPath, clusterName, crName2)
	})

	// trigger sync - should find 2 pending CRs
	triggerKubernetesSyncWithCRAssert(t, env, 2)

	crUID1 := getNodeActionCRUID(t, kubeConfigPath, clusterName, crName1)
	crUID2 := getNodeActionCRUID(t, kubeConfigPath, clusterName, crName2)
	wfID1 := kubernetes.GetOnCRCreatedWorkflowID(scriptName, "cr_handler", clusterName, crName1, crUID1)
	wfID2 := kubernetes.GetOnCRCreatedWorkflowID(scriptName, "cr_handler", clusterName, crName2, crUID2)

	if wfID1 == wfID2 {
		t.Fatalf("workflow IDs should be different for different CRs, but both are %s", wfID1)
	}

	crHandler1 := env.TemporalService.GetClient().GetWorkflow(ctx, wfID1, "")
	if err := crHandler1.Get(ctx, nil); err != nil {
		t.Fatalf("couldn't get workflow for node %s: %v", nodeName1, err)
	}

	crHandler2 := env.TemporalService.GetClient().GetWorkflow(ctx, wfID2, "")
	if err := crHandler2.Get(ctx, nil); err != nil {
		t.Fatalf("couldn't get workflow for node %s: %v", nodeName2, err)
	}

	t.Logf("Successfully verified CRs for two different nodes created two separate workflows")

	assertNodeActionCRCompleted(t, kubeConfigPath, clusterName, crName1)
	assertNodeActionCRCompleted(t, kubeConfigPath, clusterName, crName2)
}

// testDuplicateCRWorkflowPrevention verifies that the same CR instance (same UID) cannot
// trigger a second workflow. After the first workflow completes, we remove completionTime
// to simulate a timeout scenario, then verify re-sync does not launch a duplicate.
func testDuplicateCRWorkflowPrevention(t *testing.T, ctx context.Context, env *TestEnvironment, kubeConfigPath string, script, scriptName string) {
	clusterName := "kwok-cluster-0"
	nodeName := "kwok-node-dedup"
	crName := "node-action-" + nodeName

	createNodeActionCR(t, kubeConfigPath, clusterName, crName, nodeName)
	t.Cleanup(func() {
		deleteNodeActionCR(t, kubeConfigPath, clusterName, crName)
	})

	scriptWithEntrypoint := script + fmt.Sprintf(`
kubernetes.on_cr_created("dedup_cr_handler", cr_handler_wf, "%s", NODE_ACTION_GVR)
`, clusterName)
	if err := env.AddScript(scriptName, scriptWithEntrypoint); err != nil {
		t.Fatalf("couldn't add script %q: %v", scriptName, err)
	}

	// First sync: launches workflow, which completes and sets completionTime
	triggerKubernetesSyncWithCRAssert(t, env, 1)

	crUID := getNodeActionCRUID(t, kubeConfigPath, clusterName, crName)
	wfID := kubernetes.GetOnCRCreatedWorkflowID(scriptName, "dedup_cr_handler", clusterName, crName, crUID)

	run := env.TemporalService.GetClient().GetWorkflow(ctx, wfID, "")
	if err := run.Get(ctx, nil); err != nil {
		t.Fatalf("first workflow run failed: %v", err)
	}
	originalRunID := run.GetRunID()
	t.Logf("First workflow completed: %s (run %s)", wfID, originalRunID)

	// Remove completionTime to simulate a workflow that timed out before marking complete
	acts := kubernetes.NewActivities(kubeConfigPath)
	dynamicClient, err := acts.DynamicClientForContext(clusterName)
	if err != nil {
		t.Fatalf("couldn't get dynamic client: %v", err)
	}
	cr, err := dynamicClient.Resource(nodeActionGVR).Get(ctx, crName, metaV1.GetOptions{})
	if err != nil {
		t.Fatalf("couldn't get CR: %v", err)
	}
	status, _, _ := unstructured.NestedMap(cr.Object, "status")
	if status == nil {
		t.Fatal("expected CR to have status with completionTime after first workflow, but status is nil")
	}
	delete(status, "completionTime")
	if setErr := unstructured.SetNestedField(cr.Object, status, "status"); setErr != nil {
		t.Fatalf("couldn't remove completionTime: %v", setErr)
	}
	if _, updateErr := dynamicClient.Resource(nodeActionGVR).UpdateStatus(ctx, cr, metaV1.UpdateOptions{}); updateErr != nil {
		t.Fatalf("couldn't update CR status: %v", updateErr)
	}
	t.Log("Removed completionTime from CR to simulate timeout scenario")

	// Second sync: CR appears as pending (no completionTime), but GlobalDedupe
	// prevents launching a duplicate workflow for the same CR UID
	triggerKubernetesSyncWithCRAssert(t, env, 1)

	// Verify the workflow was not re-launched: the run ID should still be the original
	exec, err := env.TemporalService.GetClient().DescribeWorkflowExecution(ctx, wfID, "")
	if err != nil {
		t.Fatalf("couldn't describe workflow: %v", err)
	}
	currentRunID := exec.WorkflowExecutionInfo.Execution.RunId
	if currentRunID != originalRunID {
		t.Fatalf("expected workflow to keep original run ID %s, but got %s (duplicate workflow was launched)", originalRunID, currentRunID)
	}
	t.Logf("Verified no duplicate workflow: run ID unchanged (%s)", originalRunID)
}

func testOnExternalRemediationEntrypoint(t *testing.T, ctx context.Context, env *TestEnvironment, kubeConfigPath string, script, scriptName string) {
	clusterName := "kwok-cluster-0"
	nodeName := "kwok-node-extrr-1"
	crName := "extrr-" + nodeName

	triggerKubernetesSyncWithExtRRAssert(t, env, 0)

	createExternalRemediationCR(t, kubeConfigPath, clusterName, crName, nodeName, true)
	t.Cleanup(func() {
		deleteExternalRemediationCR(t, kubeConfigPath, clusterName, crName)
	})

	scriptWithEntrypoint := script + fmt.Sprintf(`
kubernetes.on_external_remediation("instant_extrr_handler", extrr_handler_wf, "%s", EXTRR_GVR)
`, clusterName)
	if err := env.AddScript(scriptName, scriptWithEntrypoint); err != nil {
		t.Fatalf("couldn't add script %q: %v", scriptName, err)
	}

	triggerKubernetesSyncWithExtRRAssert(t, env, 1)

	crUID := getExternalRemediationCRUID(t, kubeConfigPath, clusterName, crName)
	wfID := kubernetes.GetOnExternalRemediationWorkflowID(scriptName, "instant_extrr_handler", clusterName, crName, crUID)
	extrrRun := env.TemporalService.GetClient().GetWorkflow(ctx, wfID, "")
	if err := extrrRun.Get(ctx, nil); err != nil {
		t.Fatalf("couldn't get triggered ExtRR handler workflow: %v", err)
	}

	assertExternalRemediationComplete(t, kubeConfigPath, clusterName, crName, "True")
	triggerKubernetesSyncWithExtRRAssert(t, env, 0)
}

func testExternalRemediationNoTriggerBeforeOwnershipReleased(t *testing.T, ctx context.Context, env *TestEnvironment, kubeConfigPath string, script, scriptName string) {
	clusterName := "kwok-cluster-0"
	nodeName := "kwok-node-extrr-not-ready"
	crName := "extrr-" + nodeName

	scriptWithEntrypoint := script + fmt.Sprintf(`
kubernetes.on_external_remediation("not_ready_extrr_handler", extrr_handler_wf, "%s", EXTRR_GVR)
`, clusterName)
	if err := env.AddScript(scriptName, scriptWithEntrypoint); err != nil {
		t.Fatalf("couldn't add script %q: %v", scriptName, err)
	}

	createExternalRemediationCR(t, kubeConfigPath, clusterName, crName, nodeName, false)
	t.Cleanup(func() {
		deleteExternalRemediationCR(t, kubeConfigPath, clusterName, crName)
	})

	triggerKubernetesSyncWithExtRRAssert(t, env, 0)

	crUID := getExternalRemediationCRUID(t, kubeConfigPath, clusterName, crName)
	wfID := kubernetes.GetOnExternalRemediationWorkflowID(scriptName, "not_ready_extrr_handler", clusterName, crName, crUID)
	_, err := env.TemporalService.GetClient().DescribeWorkflowExecution(ctx, wfID, "")
	if err == nil {
		t.Fatalf("expected no workflow for ExtRR before ownership release, but workflow %s exists", wfID)
	}
}

func testMultipleExtRRsMultipleNodes(t *testing.T, ctx context.Context, env *TestEnvironment, kubeConfigPath string, script, scriptName string) {
	clusterName := "kwok-cluster-0"
	nodeName1 := "kwok-node-extrr-a"
	nodeName2 := "kwok-node-extrr-b"
	crName1 := "extrr-" + nodeName1
	crName2 := "extrr-" + nodeName2

	scriptWithEntrypoint := script + fmt.Sprintf(`
kubernetes.on_external_remediation("extrr_handler", extrr_handler_wf, "%s", EXTRR_GVR)
`, clusterName)
	if err := env.AddScript(scriptName, scriptWithEntrypoint); err != nil {
		t.Fatalf("couldn't add script %q: %v", scriptName, err)
	}

	createExternalRemediationCR(t, kubeConfigPath, clusterName, crName1, nodeName1, true)
	createExternalRemediationCR(t, kubeConfigPath, clusterName, crName2, nodeName2, true)
	t.Cleanup(func() {
		deleteExternalRemediationCR(t, kubeConfigPath, clusterName, crName1)
		deleteExternalRemediationCR(t, kubeConfigPath, clusterName, crName2)
	})

	triggerKubernetesSyncWithExtRRAssert(t, env, 2)

	crUID1 := getExternalRemediationCRUID(t, kubeConfigPath, clusterName, crName1)
	crUID2 := getExternalRemediationCRUID(t, kubeConfigPath, clusterName, crName2)
	wfID1 := kubernetes.GetOnExternalRemediationWorkflowID(scriptName, "extrr_handler", clusterName, crName1, crUID1)
	wfID2 := kubernetes.GetOnExternalRemediationWorkflowID(scriptName, "extrr_handler", clusterName, crName2, crUID2)

	if wfID1 == wfID2 {
		t.Fatalf("workflow IDs should be different for different ExtRRs, but both are %s", wfID1)
	}

	if err := env.TemporalService.GetClient().GetWorkflow(ctx, wfID1, "").Get(ctx, nil); err != nil {
		t.Fatalf("couldn't get workflow for node %s: %v", nodeName1, err)
	}
	if err := env.TemporalService.GetClient().GetWorkflow(ctx, wfID2, "").Get(ctx, nil); err != nil {
		t.Fatalf("couldn't get workflow for node %s: %v", nodeName2, err)
	}
}

func testDuplicateExtRRWorkflowPrevention(t *testing.T, ctx context.Context, env *TestEnvironment, kubeConfigPath string, script, scriptName string) {
	clusterName := "kwok-cluster-0"
	nodeName := "kwok-node-extrr-dedup"
	crName := "extrr-" + nodeName

	createExternalRemediationCR(t, kubeConfigPath, clusterName, crName, nodeName, true)
	t.Cleanup(func() {
		deleteExternalRemediationCR(t, kubeConfigPath, clusterName, crName)
	})

	scriptWithEntrypoint := script + fmt.Sprintf(`
kubernetes.on_external_remediation("dedup_extrr_handler", extrr_handler_wf, "%s", EXTRR_GVR)
`, clusterName)
	if err := env.AddScript(scriptName, scriptWithEntrypoint); err != nil {
		t.Fatalf("couldn't add script %q: %v", scriptName, err)
	}

	triggerKubernetesSyncWithExtRRAssert(t, env, 1)

	crUID := getExternalRemediationCRUID(t, kubeConfigPath, clusterName, crName)
	wfID := kubernetes.GetOnExternalRemediationWorkflowID(scriptName, "dedup_extrr_handler", clusterName, crName, crUID)

	run := env.TemporalService.GetClient().GetWorkflow(ctx, wfID, "")
	if err := run.Get(ctx, nil); err != nil {
		t.Fatalf("first workflow run failed: %v", err)
	}
	originalRunID := run.GetRunID()

	acts := kubernetes.NewActivities(kubeConfigPath)
	dynamicClient, err := acts.DynamicClientForContext(clusterName)
	if err != nil {
		t.Fatalf("couldn't get dynamic client: %v", err)
	}
	cr, err := dynamicClient.Resource(externalRemediationGVR).Get(ctx, crName, metaV1.GetOptions{})
	if err != nil {
		t.Fatalf("couldn't get ExtRR: %v", err)
	}
	conditions := []any{
		map[string]any{"type": "NVSentinelOwnershipReleased", "status": "True"},
		map[string]any{"type": "ExternalRemediationComplete", "status": "Unknown"},
	}
	if setErr := unstructured.SetNestedSlice(cr.Object, conditions, "status", "conditions"); setErr != nil {
		t.Fatalf("couldn't reset ExtRR completion condition: %v", setErr)
	}
	if _, updateErr := dynamicClient.Resource(externalRemediationGVR).UpdateStatus(ctx, cr, metaV1.UpdateOptions{}); updateErr != nil {
		t.Fatalf("couldn't update ExtRR status: %v", updateErr)
	}

	triggerKubernetesSyncWithExtRRAssert(t, env, 1)

	exec, err := env.TemporalService.GetClient().DescribeWorkflowExecution(ctx, wfID, "")
	if err != nil {
		t.Fatalf("couldn't describe workflow: %v", err)
	}
	if exec.WorkflowExecutionInfo.Execution.RunId != originalRunID {
		t.Fatalf("expected workflow to keep original run ID %s, but got %s", originalRunID, exec.WorkflowExecutionInfo.Execution.RunId)
	}
}

func testMaintenanceRequestLifecycle(t *testing.T, ctx context.Context, env *TestEnvironment, kubeConfigPath, scriptName string) {
	clusterName := "kwok-cluster-0"
	nodeName := "kwok-node-maintenance-1"
	requestName := "maintenance-" + nodeName
	startTime := "2026-10-02T03:00:00Z"

	createArgs := map[string]string{
		"cluster_name": clusterName,
		"request_name": requestName,
		"node_name":    nodeName,
		"check_name":   "planned-maintenance",
		"start_time":   startTime,
	}

	createRun := env.RunWorkflow(scriptName, "create_maintenance_request_fn", createArgs)
	if err := createRun.Get(ctx, nil); err != nil {
		t.Fatalf("create MaintenanceRequest workflow failed: %v", err)
	}

	acts := kubernetes.NewActivities(kubeConfigPath)
	dynamicClient, err := acts.DynamicClientForContext(clusterName)
	if err != nil {
		t.Fatalf("couldn't get dynamic client for cluster %q: %v", clusterName, err)
	}
	requests := dynamicClient.Resource(maintenanceRequestGVR)
	t.Cleanup(func() {
		deleteErr := requests.Delete(context.Background(), requestName, metaV1.DeleteOptions{})
		if deleteErr != nil && !errors.IsNotFound(deleteErr) {
			t.Errorf("couldn't clean up MaintenanceRequest %q: %v", requestName, deleteErr)
		}
	})

	created, err := requests.Get(ctx, requestName, metaV1.GetOptions{})
	if err != nil {
		t.Fatalf("couldn't get MaintenanceRequest %q: %v", requestName, err)
	}
	if got := created.GetAPIVersion(); got != "nvsentinel.dgxc.nvidia.com/v1" {
		t.Fatalf("MaintenanceRequest apiVersion = %q, want nvsentinel.dgxc.nvidia.com/v1", got)
	}
	if got := created.GetKind(); got != "MaintenanceRequest" {
		t.Fatalf("MaintenanceRequest kind = %q, want MaintenanceRequest", got)
	}
	if created.GetUID() == "" {
		t.Fatal("created MaintenanceRequest has an empty UID")
	}
	originalUID := created.GetUID()

	gotStartTime, found, err := unstructured.NestedString(created.Object, "spec", "startTime")
	if err != nil || !found {
		t.Fatalf("couldn't read MaintenanceRequest spec.startTime: found=%v err=%v", found, err)
	}
	if gotStartTime != startTime {
		t.Fatalf("MaintenanceRequest spec.startTime = %q, want %q", gotStartTime, startTime)
	}
	gotNodeName, found, err := unstructured.NestedString(created.Object, "spec", "healthEvent", "nodeName")
	if err != nil || !found {
		t.Fatalf("couldn't read MaintenanceRequest healthEvent.nodeName: found=%v err=%v", found, err)
	}
	if gotNodeName != nodeName {
		t.Fatalf("MaintenanceRequest healthEvent.nodeName = %q, want %q", gotNodeName, nodeName)
	}
	gotCheckName, found, err := unstructured.NestedString(created.Object, "spec", "healthEvent", "checkName")
	if err != nil || !found {
		t.Fatalf("couldn't read MaintenanceRequest healthEvent.checkName: found=%v err=%v", found, err)
	}
	if gotCheckName != "planned-maintenance" {
		t.Fatalf("MaintenanceRequest healthEvent.checkName = %q, want planned-maintenance", gotCheckName)
	}
	gotAction, found, err := unstructured.NestedString(created.Object, "spec", "healthEvent", "recommendedAction")
	if err != nil || !found {
		t.Fatalf("couldn't read MaintenanceRequest healthEvent.recommendedAction: found=%v err=%v", found, err)
	}
	if gotAction != "CUSTOM" {
		t.Fatalf("MaintenanceRequest healthEvent.recommendedAction = %q, want CUSTOM", gotAction)
	}

	secondCreateRun := env.RunWorkflow(scriptName, "create_maintenance_request_fn", createArgs)
	if runErr := secondCreateRun.Get(ctx, nil); runErr != nil {
		t.Fatalf("idempotent create MaintenanceRequest workflow failed: %v", runErr)
	}
	recreated, err := requests.Get(ctx, requestName, metaV1.GetOptions{})
	if err != nil {
		t.Fatalf("couldn't get MaintenanceRequest after idempotent create: %v", err)
	}
	if recreated.GetUID() != originalUID {
		t.Fatalf("idempotent create replaced MaintenanceRequest: UID = %q, want %q", recreated.GetUID(), originalUID)
	}

	deleteArgs := map[string]string{
		"cluster_name": clusterName,
		"request_name": requestName,
	}
	deleteRun := env.RunWorkflow(scriptName, "delete_maintenance_request_fn", deleteArgs)
	if runErr := deleteRun.Get(ctx, nil); runErr != nil {
		t.Fatalf("delete MaintenanceRequest workflow failed: %v", runErr)
	}
	if _, getErr := requests.Get(ctx, requestName, metaV1.GetOptions{}); !errors.IsNotFound(getErr) {
		t.Fatalf("get after deleting MaintenanceRequest error = %v, want not found", getErr)
	}

	secondDeleteRun := env.RunWorkflow(scriptName, "delete_maintenance_request_fn", deleteArgs)
	if runErr := secondDeleteRun.Get(ctx, nil); runErr != nil {
		t.Fatalf("idempotent delete MaintenanceRequest workflow failed: %v", runErr)
	}
}

func testUpdateAndGetCRStatus(t *testing.T, ctx context.Context, env *TestEnvironment, kubeConfigPath string, scriptName string) {
	clusterName := "kwok-cluster-0"
	nodeName := "kwok-node-6"
	crName := "node-action-cr-status-" + nodeName

	createNodeActionCR(t, kubeConfigPath, clusterName, crName, nodeName)
	t.Cleanup(func() {
		deleteNodeActionCR(t, kubeConfigPath, clusterName, crName)
	})

	run := env.RunWorkflow(scriptName, "update_and_get_cr_status_fn", map[string]string{
		"cluster_name": clusterName,
		"cr_name":      crName,
	})
	if err := run.Get(ctx, nil); err != nil {
		t.Fatalf("update_and_get_cr_status workflow failed: %v", err)
	}

	assertCRStatusField(t, kubeConfigPath, clusterName, crName, "phase", "PENDING")
	assertCRStatusField(t, kubeConfigPath, clusterName, crName, "trackingId", "tracking-12345")

	t.Logf("Successfully verified update_cr_status + get_cr roundtrip on CR %s", crName)
}

func testGetCR(t *testing.T, ctx context.Context, env *TestEnvironment, kubeConfigPath string, scriptName string) {
	clusterName := "kwok-cluster-0"
	nodeName := "kwok-node-7"
	crName := "node-action-get-cr-" + nodeName
	action := "validate"

	createNodeActionCRWithAction(t, kubeConfigPath, clusterName, crName, nodeName, action)
	t.Cleanup(func() {
		deleteNodeActionCR(t, kubeConfigPath, clusterName, crName)
	})

	run := env.RunWorkflow(scriptName, "get_cr_fn", map[string]string{
		"cluster_name": clusterName,
		"cr_name":      crName,
	})
	if err := run.Get(ctx, nil); err != nil {
		t.Fatalf("get_cr workflow failed: %v", err)
	}

	var result map[string]interface{}
	if err := env.QueryWorkflow(run.GetID(), run.GetRunID(), "get_cr_fn", &result); err != nil {
		t.Fatalf("failed to query workflow result: %v", err)
	}

	if got, _ := result["action"].(string); got != action {
		t.Fatalf("expected action=%q, got %q", action, got)
	}
	if got, _ := result["nodeName"].(string); got != nodeName {
		t.Fatalf("expected nodeName=%q, got %q", nodeName, got)
	}
}

func testWaitForCRChange(t *testing.T, ctx context.Context, env *TestEnvironment, kubeConfigPath string, scriptName string) {
	clusterName := "kwok-cluster-0"
	nodeName := "kwok-node-3"
	crName := "node-action-wait-" + nodeName

	createNodeActionCR(t, kubeConfigPath, clusterName, crName, nodeName)
	t.Cleanup(func() {
		deleteNodeActionCR(t, kubeConfigPath, clusterName, crName)
	})

	// Start the wait workflow — it will block until phase=READY
	waitRun := env.RunWorkflow(scriptName, "wait_for_cr_change_fn", map[string]string{
		"cluster_name": clusterName,
		"cr_name":      crName,
	})

	// Wait for the workflow to register its signal before updating the CR
	for i := 0; i < 50; i++ {
		count, err := env.SignalStore.Count(ctx)
		if err == nil && count > 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	exec, err := env.TemporalService.GetClient().DescribeWorkflowExecution(ctx, waitRun.GetID(), waitRun.GetRunID())
	if err != nil {
		t.Fatalf("couldn't describe wait_for_cr_change workflow: %v", err)
	}
	if exec.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
		t.Fatalf("expected wait_for_cr_change workflow to be RUNNING, got %s", exec.WorkflowExecutionInfo.Status)
	}

	// Set the target state directly on the CR to trigger the poller wake-up
	acts := kubernetes.NewActivities(kubeConfigPath)
	dynamicClient, err := acts.DynamicClientForContext(clusterName)
	if err != nil {
		t.Fatalf("couldn't get dynamic client: %v", err)
	}
	cr, err := dynamicClient.Resource(nodeActionGVR).Get(ctx, crName, metaV1.GetOptions{})
	if err != nil {
		t.Fatalf("couldn't get CR: %v", err)
	}
	if setErr := unstructured.SetNestedField(cr.Object, "READY", "status", "phase"); setErr != nil {
		t.Fatalf("couldn't set phase: %v", setErr)
	}
	_, err = dynamicClient.Resource(nodeActionGVR).UpdateStatus(ctx, cr, metaV1.UpdateOptions{})
	if err != nil {
		t.Fatalf("couldn't update CR status: %v", err)
	}

	// The wait workflow should complete after the poller detects the change
	err = waitRun.Get(ctx, nil)
	if err != nil {
		t.Fatalf("wait_for_cr_change workflow failed: %v", err)
	}

	exec, err = env.TemporalService.GetClient().DescribeWorkflowExecution(ctx, waitRun.GetID(), waitRun.GetRunID())
	if err != nil {
		t.Fatalf("couldn't describe wait_for_cr_change workflow after completion: %v", err)
	}
	if exec.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		t.Fatalf("expected wait_for_cr_change workflow to be COMPLETED, got %s", exec.WorkflowExecutionInfo.Status)
	}

	t.Logf("Successfully verified wait_for_cr_change woke up when phase reached READY")
}

func testSetCRCondition(t *testing.T, ctx context.Context, env *TestEnvironment, kubeConfigPath string, scriptName string) {
	clusterName := "kwok-cluster-0"
	nodeName := "kwok-node-4"
	crName := "node-action-condition-" + nodeName

	createNodeActionCR(t, kubeConfigPath, clusterName, crName, nodeName)
	t.Cleanup(func() {
		deleteNodeActionCR(t, kubeConfigPath, clusterName, crName)
	})

	run := env.RunWorkflow(scriptName, "set_cr_condition_fn", map[string]string{
		"cluster_name": clusterName,
		"cr_name":      crName,
	})
	if err := run.Get(ctx, nil); err != nil {
		t.Fatalf("set_cr_condition workflow failed: %v", err)
	}

	// Verify the condition was upserted (should be only one with type=ActionComplete)
	acts := kubernetes.NewActivities(kubeConfigPath)
	dynamicClient, err := acts.DynamicClientForContext(clusterName)
	if err != nil {
		t.Fatalf("couldn't get dynamic client: %v", err)
	}

	cr, err := dynamicClient.Resource(nodeActionGVR).Get(ctx, crName, metaV1.GetOptions{})
	if err != nil {
		t.Fatalf("couldn't get CR: %v", err)
	}

	conditions, found, err := unstructured.NestedSlice(cr.Object, "status", "conditions")
	if err != nil {
		t.Fatalf("couldn't read status.conditions: %v", err)
	}
	if !found || len(conditions) != 2 {
		t.Fatalf("expected exactly 2 conditions (upserted ActionComplete + ActionValidated), got %d (found=%v)", len(conditions), found)
	}

	// Build a map of condition type -> condition for easier assertion
	condByType := make(map[string]map[string]interface{})
	for _, c := range conditions {
		condMap, ok := c.(map[string]interface{})
		if !ok {
			t.Fatalf("condition is not a map: %T", c)
		}
		condType, _ := condMap["type"].(string)
		condByType[condType] = condMap
	}

	// Verify ActionComplete was upserted (not duplicated) with final values
	ac, ok := condByType["ActionComplete"]
	if !ok {
		t.Fatalf("ActionComplete condition not found")
	}
	if ac["status"] != "True" {
		t.Fatalf("expected ActionComplete status True, got %v", ac["status"])
	}
	if ac["reason"] != "ActionFinished" {
		t.Fatalf("expected ActionComplete reason ActionFinished, got %v", ac["reason"])
	}
	if ac["message"] != "Action finished" {
		t.Fatalf("expected ActionComplete message 'Action finished', got %v", ac["message"])
	}
	if _, hasTime := ac["lastTransitionTime"].(string); !hasTime {
		t.Fatalf("expected lastTransitionTime to be a string, got %T", ac["lastTransitionTime"])
	}

	// Verify ActionValidated condition exists with correct values
	av, ok := condByType["ActionValidated"]
	if !ok {
		t.Fatalf("ActionValidated condition not found")
	}
	if av["status"] != "True" {
		t.Fatalf("expected ActionValidated status True, got %v", av["status"])
	}
	if av["reason"] != "ValidationPassed" {
		t.Fatalf("expected ActionValidated reason ValidationPassed, got %v", av["reason"])
	}
	if av["message"] != "Action validation passed" {
		t.Fatalf("expected ActionValidated message 'Action validation passed', got %v", av["message"])
	}

	t.Logf("Successfully verified set_cr_condition with multiple condition types on CR %s", crName)
}

func testUpdateCRMetadata(t *testing.T, ctx context.Context, env *TestEnvironment, kubeConfigPath string, scriptName string) {
	clusterName := "kwok-cluster-0"
	nodeName := "kwok-node-2"
	crName := "node-action-metadata-" + nodeName

	createNodeActionCR(t, kubeConfigPath, clusterName, crName, nodeName)
	t.Cleanup(func() {
		deleteNodeActionCR(t, kubeConfigPath, clusterName, crName)
	})

	// Run workflow that adds finalizer, labels, and annotations
	run := env.RunWorkflow(scriptName, "update_cr_metadata_fn", map[string]string{
		"cluster_name": clusterName,
		"cr_name":      crName,
	})
	if err := run.Get(ctx, nil); err != nil {
		t.Fatalf("update_cr_metadata workflow failed: %v", err)
	}

	acts := kubernetes.NewActivities(kubeConfigPath)
	dynamicClient, err := acts.DynamicClientForContext(clusterName)
	if err != nil {
		t.Fatalf("couldn't get dynamic client: %v", err)
	}

	cr, err := dynamicClient.Resource(nodeActionGVR).Get(ctx, crName, metaV1.GetOptions{})
	if err != nil {
		t.Fatalf("couldn't get CR: %v", err)
	}

	// Verify finalizer was added
	finalizers := cr.GetFinalizers()
	if len(finalizers) != 1 || finalizers[0] != "maestro.nvidia.com/test-protection" {
		t.Fatalf("expected finalizer [maestro.nvidia.com/test-protection], got %v", finalizers)
	}

	// Verify label was added
	labels := cr.GetLabels()
	if labels["managed-by"] != "maestro" {
		t.Fatalf("expected label managed-by=maestro, got %v", labels["managed-by"])
	}

	// Verify annotation was added
	annotations := cr.GetAnnotations()
	if annotations["maestro.nvidia.com/workflow-id"] != "test-123" {
		t.Fatalf("expected annotation maestro.nvidia.com/workflow-id=test-123, got %v", annotations["maestro.nvidia.com/workflow-id"])
	}

	t.Logf("Successfully verified update_cr_metadata added finalizer, label, and annotation to CR %s", crName)

	// Run same workflow again to test idempotency (duplicate finalizer should not be added)
	run = env.RunWorkflow(scriptName, "update_cr_metadata_fn", map[string]string{
		"cluster_name": clusterName,
		"cr_name":      crName,
	})
	if err = run.Get(ctx, nil); err != nil {
		t.Fatalf("update_cr_metadata idempotency test failed: %v", err)
	}

	cr, err = dynamicClient.Resource(nodeActionGVR).Get(ctx, crName, metaV1.GetOptions{})
	if err != nil {
		t.Fatalf("couldn't get CR after idempotency test: %v", err)
	}
	finalizers = cr.GetFinalizers()
	if len(finalizers) != 1 {
		t.Fatalf("expected 1 finalizer after idempotent add, got %d: %v", len(finalizers), finalizers)
	}
	labels = cr.GetLabels()
	if labels["managed-by"] != "maestro" {
		t.Fatalf("expected label managed-by=maestro after upsert, got %v", labels["managed-by"])
	}
	t.Logf("Successfully verified idempotent finalizer add and label upsert on CR %s", crName)

	// Run workflow that removes the finalizer
	removeRun := env.RunWorkflow(scriptName, "remove_cr_finalizer_fn", map[string]string{
		"cluster_name": clusterName,
		"cr_name":      crName,
	})
	if err = removeRun.Get(ctx, nil); err != nil {
		t.Fatalf("remove_cr_finalizer workflow failed: %v", err)
	}

	cr, err = dynamicClient.Resource(nodeActionGVR).Get(ctx, crName, metaV1.GetOptions{})
	if err != nil {
		t.Fatalf("couldn't get CR after finalizer removal: %v", err)
	}

	finalizers = cr.GetFinalizers()
	if len(finalizers) != 0 {
		t.Fatalf("expected no finalizers after removal, got %v", finalizers)
	}

	// Labels and annotations should still be present
	labels = cr.GetLabels()
	if labels["managed-by"] != "maestro" {
		t.Fatalf("expected label managed-by=maestro to persist after finalizer removal, got %v", labels["managed-by"])
	}

	t.Logf("Successfully verified update_cr_metadata removed finalizer while preserving labels on CR %s", crName)
}

func testListNodes(t *testing.T, ctx context.Context, env *TestEnvironment, scriptName string) {
	clusterName := "kwok-cluster-0"

	run := env.RunWorkflow(scriptName, "list_nodes_fn", map[string]string{
		"cluster_name": clusterName,
	})
	if err := run.Get(ctx, nil); err != nil {
		t.Fatalf("list_nodes workflow failed: %v", err)
	}
}

// TestKubernetesBulkAddTaint runs on its own single-cluster kwok
// environment: the builtin resolves the cluster implicitly, which refuses to
// guess between the shared environment's two clusters.
func TestKubernetesBulkAddTaint(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	kwok, err := kwok.NewKwokSingleCluster(t)
	if err != nil {
		t.Fatalf("couldn't create kwok cluster: %v", err)
	}

	scriptName := "bulk_add_taint.star"
	script := `
def bulk_add_taint_fn(nodes, taint_key, taint_value, taint_effect, want_failed):
    """Adds one taint to several nodes and verifies the per-node result.

    Args:
        nodes: string, comma separated node names
        taint_key: string, taint key
        taint_value: string, taint value
        taint_effect: string, taint effect
        want_failed: string, comma separated node names expected to fail
    """
    node_list = [node for node in nodes.split(",") if node != ""]
    result = kubernetes.bulk_add_taint(node_list, taint_key, value=taint_value, effect=taint_effect)
    want = [node for node in want_failed.split(",") if node != ""]
    if len(result.failures) != len(want):
        fail("expected " + str(len(want)) + " failures, got " + str(result.failures))
    for node in want:
        if node not in result.failures:
            fail("expected a failure for " + node + ", got " + str(result.failures))

bulk_add_taint_wf = register_workflow(bulk_add_taint_fn)
`

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithSimulator("kwok", kwok),
	)

	clusterName := "kwok-cluster-0"
	taintKey := "screentest.dgxc.nvidia.com/role"
	nodeA := "kwok-node-3"
	nodeB := "kwok-node-4"
	t.Cleanup(func() {
		uncordonAndRemoveTaint(t, kwok.KubeConfigPath, clusterName, nodeA, taintKey)
		uncordonAndRemoveTaint(t, kwok.KubeConfigPath, clusterName, nodeB, taintKey)
	})

	runBulk := func(name string, args map[string]string) {
		t.Run(name, func(t *testing.T) {
			run := env.RunWorkflow(scriptName, "bulk_add_taint_fn", args)
			if err := run.Get(ctx, nil); err != nil {
				t.Fatalf("bulk_add_taint workflow failed: %v", err)
			}
		})
	}
	args := map[string]string{
		"nodes":        nodeA + "," + nodeB + ",missing-node",
		"taint_key":    taintKey,
		"taint_value":  "",
		"taint_effect": "NoSchedule",
		"want_failed":  "missing-node",
	}

	// Fail-forward: the missing node fails alone, the real nodes get the fence.
	runBulk("FailForward", args)
	assertNodeTaint(t, kwok.KubeConfigPath, clusterName, nodeA, taintKey, "", coreV1.TaintEffectNoSchedule)
	assertNodeTaint(t, kwok.KubeConfigPath, clusterName, nodeB, taintKey, "", coreV1.TaintEffectNoSchedule)

	runBulk("IdempotentRerun", args)
	assertNodeTaint(t, kwok.KubeConfigPath, clusterName, nodeA, taintKey, "", coreV1.TaintEffectNoSchedule)
	assertNodeTaint(t, kwok.KubeConfigPath, clusterName, nodeB, taintKey, "", coreV1.TaintEffectNoSchedule)

	// Same key with a new effect replaces the taint instead of stacking a
	// second one; assertNodeTaint requires exactly one taint under the key.
	replaced := map[string]string{}
	for k, v := range args {
		replaced[k] = v
	}
	replaced["taint_effect"] = "NoExecute"
	runBulk("ReplacesSameKey", replaced)
	assertNodeTaint(t, kwok.KubeConfigPath, clusterName, nodeA, taintKey, "", coreV1.TaintEffectNoExecute)
	assertNodeTaint(t, kwok.KubeConfigPath, clusterName, nodeB, taintKey, "", coreV1.TaintEffectNoExecute)
}

func TestKubernetesListNodeDetails(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	kwok, err := kwok.NewKwokSingleCluster(t)
	if err != nil {
		t.Fatalf("couldn't create kwok cluster: %v", err)
	}

	scriptName := "list_node_details.star"
	script := `
def list_node_details_fn(label_keys, label_selector, taint_key, page_size, want_node, want_label_value, want_taint_key, want_count):
    """Lists nodes with the requested label values and verifies the result.

    Args:
        label_keys: string, comma separated label keys to request
        label_selector: string, server side label selector, may be empty
        taint_key: string, taint key filter, may be empty
        page_size: string, page size to pass through, "0" to omit it and take the builtin default
        want_node: string, node expected in the result
        want_label_value: string, value expected for the first key, empty when no labels are expected
        want_taint_key: string, taint key expected on the node
        want_count: string, exact result count, empty to skip the check
    """
    keys = [key for key in label_keys.split(",") if key != ""]
    if page_size == "0":
        result = kubernetes.list_node_details(label_keys=keys, label_selector=label_selector, taint_key=taint_key)
    else:
        result = kubernetes.list_node_details(label_keys=keys, label_selector=label_selector, taint_key=taint_key, page_size=int(page_size))
    if want_count != "" and len(result.nodes) != int(want_count):
        fail("expected " + want_count + " nodes, got " + str([node.name for node in result.nodes]))
    if result.cluster == "":
        fail("expected a resolved cluster name")
    found = False
    for node in result.nodes:
        if node.name != want_node:
            continue
        found = True
        if want_label_value == "":
            if len(node.labels) != 0:
                fail("expected no labels on " + want_node + ", got " + str(node.labels))
        elif node.labels[keys[0]] != want_label_value:
            fail("expected " + keys[0] + "=" + want_label_value + ", got " + str(node.labels))
        taints = {taint.key: taint for taint in node.taints}
        if want_taint_key != "":
            if want_taint_key not in taints:
                fail("expected taint " + want_taint_key + " on " + want_node + ", got " + str(taints.keys()))
            if taints[want_taint_key].effect != "NoSchedule":
                fail("expected NoSchedule effect, got " + taints[want_taint_key].effect)
            if taints[want_taint_key].value != "maestro":
                fail("expected taint value maestro, got " + taints[want_taint_key].value)
        if not node.unschedulable:
            fail("expected " + want_node + " to be cordoned")
        if node.ready != "True":
            fail("expected " + want_node + " to be Ready, got " + node.ready)
        if node.gpu_capacity != 0 or node.gpu_allocatable != 0:
            fail("expected no GPUs on kwok node " + want_node)
    if not found:
        fail("expected node " + want_node + " in " + str([node.name for node in result.nodes]))

list_node_details_wf = register_workflow(list_node_details_fn)
`

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithSimulator("kwok", kwok),
	)

	clusterName := "kwok-cluster-0"
	nodeName := "kwok-node-9"
	labelKey := "screentest.dgxc.nvidia.com/role"
	taintKey := "list-nodes-with-labels-taint"

	setNodeLabel(t, kwok.KubeConfigPath, clusterName, nodeName, labelKey, "screening")
	cordonAndAddTaint(t, kwok.KubeConfigPath, clusterName, nodeName, taintKey)
	t.Cleanup(func() {
		removeNodeLabel(t, kwok.KubeConfigPath, clusterName, nodeName, labelKey)
		uncordonAndRemoveTaint(t, kwok.KubeConfigPath, clusterName, nodeName, taintKey)
	})

	runCase := func(name string, args map[string]string) {
		t.Run(name, func(t *testing.T) {
			run := env.RunWorkflow(scriptName, "list_node_details_fn", args)
			if err := run.Get(ctx, nil); err != nil {
				t.Fatalf("list_node_details workflow failed: %v", err)
			}
		})
	}

	baseArgs := func(overrides map[string]string) map[string]string {
		args := map[string]string{
			"label_keys":       labelKey,
			"label_selector":   "",
			"taint_key":        "",
			"page_size":        "0",
			"want_node":        nodeName,
			"want_label_value": "screening",
			"want_taint_key":   taintKey,
			"want_count":       "",
		}
		maps.Copy(args, overrides)
		return args
	}

	runCase("RequestedLabelReturned", baseArgs(map[string]string{
		"want_count": "10",
	}))
	runCase("UnrequestedLabelsOmitted", baseArgs(map[string]string{
		"label_keys":       "",
		"want_label_value": "",
	}))
	runCase("AbsentKeyOmitted", baseArgs(map[string]string{
		"label_keys":       "no-such-key.example.com/role",
		"want_label_value": "",
	}))
	runCase("LabelSelectorFiltersOnTheServer", baseArgs(map[string]string{
		"label_selector": labelKey + "=screening",
		"want_count":     "1",
	}))
	runCase("TaintKeyFiltersInTheActivity", baseArgs(map[string]string{
		"taint_key":  taintKey,
		"want_count": "1",
	}))
	runCase("FiltersCompose", baseArgs(map[string]string{
		"label_selector": labelKey + "=screening",
		"taint_key":      taintKey,
		"want_count":     "1",
	}))
	// page size 3 over 10 nodes forces several API pages
	runCase("SmallPageSizePaginates", baseArgs(map[string]string{
		"page_size":  "3",
		"want_count": "10",
	}))
}

func testListCRs(t *testing.T, ctx context.Context, env *TestEnvironment, kubeConfigPath string, scriptName string) {
	clusterName := "kwok-cluster-0"
	nodeName := "kwok-node-2"
	crName := "node-action-list-" + nodeName

	createNodeActionCR(t, kubeConfigPath, clusterName, crName, nodeName)
	t.Cleanup(func() {
		deleteNodeActionCR(t, kubeConfigPath, clusterName, crName)
	})

	run := env.RunWorkflow(scriptName, "list_crs_fn", map[string]string{
		"cluster_name": clusterName,
		"cr_name":      crName,
	})
	if err := run.Get(ctx, nil); err != nil {
		t.Fatalf("list_crs workflow failed: %v", err)
	}
}

func triggerKubernetesSync(t *testing.T, env *TestEnvironment, expectedNodes, expectedCordoned int) {
	ctx := context.Background()

	scheduledWorkflow := temporaltest.TriggerScheduledWorkflowRun(t, ctx, env.TemporalService.GetClient(), kubernetes.SyncNodesScheduleID)
	var result kubernetes.SyncAllNodesAndTriggerResult
	if err := scheduledWorkflow.Get(ctx, &result); err != nil {
		t.Fatalf("couldn't get scheduled workflow for %s: %v", kubernetes.SyncNodesScheduleID, err)
	}

	if result.NumNodes != expectedNodes {
		t.Fatalf("expected %d nodes, got %d", expectedNodes, result.NumNodes)
	}
	if result.NumCordonedNodes != expectedCordoned {
		t.Fatalf("expected %d cordoned nodes, got %d", expectedCordoned, result.NumCordonedNodes)
	}
}

func triggerKubernetesSyncWithCRAssert(t *testing.T, env *TestEnvironment, expectedPendingCRs int) {
	ctx := context.Background()

	scheduledWorkflow := temporaltest.TriggerScheduledWorkflowRun(t, ctx, env.TemporalService.GetClient(), kubernetes.SyncNodesScheduleID)
	var result kubernetes.SyncAllNodesAndTriggerResult
	if err := scheduledWorkflow.Get(ctx, &result); err != nil {
		t.Fatalf("couldn't get scheduled workflow for %s: %v", kubernetes.SyncNodesScheduleID, err)
	}

	if result.NumPendingCRs != expectedPendingCRs {
		t.Fatalf("expected %d pending CRs, got %d", expectedPendingCRs, result.NumPendingCRs)
	}
}

func triggerKubernetesSyncWithExtRRAssert(t *testing.T, env *TestEnvironment, expectedPendingExtRRs int) {
	ctx := context.Background()

	scheduledWorkflow := temporaltest.TriggerScheduledWorkflowRun(t, ctx, env.TemporalService.GetClient(), kubernetes.SyncNodesScheduleID)
	var result kubernetes.SyncAllNodesAndTriggerResult
	if err := scheduledWorkflow.Get(ctx, &result); err != nil {
		t.Fatalf("couldn't get scheduled workflow for %s: %v", kubernetes.SyncNodesScheduleID, err)
	}

	if result.NumPendingExtRRs != expectedPendingExtRRs {
		t.Fatalf("expected %d pending ExtRRs, got %d", expectedPendingExtRRs, result.NumPendingExtRRs)
	}
}

func createNodeActionCR(t *testing.T, kubeConfigPath string, cluster, crName, nodeName string) {
	ctx := context.Background()
	acts := kubernetes.NewActivities(kubeConfigPath)
	dynamicClient, err := acts.DynamicClientForContext(cluster)
	if err != nil {
		t.Fatalf("couldn't get dynamic client for cluster %q: %v", cluster, err)
	}

	nodeAction := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "workflow.example.com/v1alpha1",
			"kind":       "NodeAction",
			"metadata": map[string]interface{}{
				"name": crName,
			},
			"spec": map[string]interface{}{
				"nodeName": nodeName,
			},
		},
	}

	_, err = dynamicClient.Resource(nodeActionGVR).Create(ctx, nodeAction, metaV1.CreateOptions{})
	if err != nil {
		t.Fatalf("couldn't create node action CR for node %q in cluster %q: %v", nodeName, cluster, err)
	}
	t.Logf("Created node action CR %s", crName)
}

func createNodeActionCRWithAction(t *testing.T, kubeConfigPath string, cluster, crName, nodeName, action string) {
	ctx := context.Background()
	acts := kubernetes.NewActivities(kubeConfigPath)
	dynamicClient, err := acts.DynamicClientForContext(cluster)
	if err != nil {
		t.Fatalf("couldn't get dynamic client for cluster %q: %v", cluster, err)
	}

	nodeAction := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "workflow.example.com/v1alpha1",
			"kind":       "NodeAction",
			"metadata": map[string]interface{}{
				"name": crName,
			},
			"spec": map[string]interface{}{
				"nodeName": nodeName,
				"action":   action,
			},
		},
	}

	_, err = dynamicClient.Resource(nodeActionGVR).Create(ctx, nodeAction, metaV1.CreateOptions{})
	if err != nil {
		t.Fatalf("couldn't create node action CR for node %q in cluster %q: %v", nodeName, cluster, err)
	}
	t.Logf("Created node action CR %s with action", crName)
}

func getKwokNodeUID(t *testing.T, kubeConfigPath, cluster, nodeName string) string {
	t.Helper()
	ctx := context.Background()
	acts := kubernetes.NewActivities(kubeConfigPath)
	clientset, err := acts.ClientsetForContext(cluster)
	if err != nil {
		t.Fatalf("couldn't get clientset for cluster %q: %v", cluster, err)
	}
	node, err := clientset.CoreV1().Nodes().Get(ctx, nodeName, metaV1.GetOptions{})
	if err != nil {
		t.Fatalf("couldn't get node %q in cluster %q: %v", nodeName, cluster, err)
	}
	return string(node.UID)
}

func getNodeActionCRUID(t *testing.T, kubeConfigPath string, cluster, crName string) string {
	t.Helper()
	ctx := context.Background()
	acts := kubernetes.NewActivities(kubeConfigPath)
	dynamicClient, err := acts.DynamicClientForContext(cluster)
	if err != nil {
		t.Fatalf("couldn't get dynamic client for cluster %q: %v", cluster, err)
	}

	cr, err := dynamicClient.Resource(nodeActionGVR).Get(ctx, crName, metaV1.GetOptions{})
	if err != nil {
		t.Fatalf("couldn't get node action CR %q in cluster %q: %v", crName, cluster, err)
	}
	return string(cr.GetUID())
}

func deleteNodeActionCR(t *testing.T, kubeConfigPath string, cluster, crName string) {
	ctx := context.Background()
	acts := kubernetes.NewActivities(kubeConfigPath)
	dynamicClient, err := acts.DynamicClientForContext(cluster)
	if err != nil {
		t.Fatalf("couldn't get dynamic client for cluster %q: %v", cluster, err)
	}

	err = dynamicClient.Resource(nodeActionGVR).Delete(ctx, crName, metaV1.DeleteOptions{})
	if err != nil && !errors.IsNotFound(err) {
		t.Fatalf("couldn't delete node action CR %q in cluster %q: %v", crName, cluster, err)
	}
	t.Logf("Deleted node action CR %s", crName)
}

func assertNodeActionCRCompleted(t *testing.T, kubeConfigPath string, cluster, crName string) {
	ctx := context.Background()
	acts := kubernetes.NewActivities(kubeConfigPath)
	dynamicClient, err := acts.DynamicClientForContext(cluster)
	if err != nil {
		t.Fatalf("couldn't get dynamic client for cluster %q: %v", cluster, err)
	}

	cr, err := dynamicClient.Resource(nodeActionGVR).Get(ctx, crName, metaV1.GetOptions{})
	if err != nil {
		t.Fatalf("couldn't get node action CR %q in cluster %q: %v", crName, cluster, err)
	}

	completionTime, found, err := unstructured.NestedString(cr.Object, "status", "completionTime")
	if err != nil {
		t.Fatalf("error getting completionTime from CR %q: %v", crName, err)
	}
	if !found || completionTime == "" {
		t.Fatalf("expected completionTime to be set on CR %q, but it was not found", crName)
	}

	t.Logf("Verified node action CR %s has completionTime: %s", crName, completionTime)
}

func assertCRStatusField(t *testing.T, kubeConfigPath string, cluster, crName, field, expectedValue string) {
	t.Helper()
	ctx := context.Background()
	acts := kubernetes.NewActivities(kubeConfigPath)
	dynamicClient, err := acts.DynamicClientForContext(cluster)
	if err != nil {
		t.Fatalf("couldn't get dynamic client for cluster %q: %v", cluster, err)
	}

	cr, err := dynamicClient.Resource(nodeActionGVR).Get(ctx, crName, metaV1.GetOptions{})
	if err != nil {
		t.Fatalf("couldn't get CR %q in cluster %q: %v", crName, cluster, err)
	}

	value, found, err := unstructured.NestedString(cr.Object, "status", field)
	if err != nil {
		t.Fatalf("error getting status.%s from CR %q: %v", field, crName, err)
	}
	if !found {
		t.Fatalf("expected status.%s to be set on CR %q, but it was not found", field, crName)
	}
	if value != expectedValue {
		t.Fatalf("expected status.%s=%q on CR %q, got %q", field, expectedValue, crName, value)
	}
}

func cordonAndAddTaint(t *testing.T, kubeConfigPath string, cluster, nodeName, taintKey string) {
	ctx := context.Background()
	acts := kubernetes.NewActivities(kubeConfigPath)
	clientset, err := acts.ClientsetForContext(cluster)
	if err != nil {
		t.Fatalf("couldn't get clientset for cluster %q: %v", cluster, err)
	}
	nodes := clientset.CoreV1().Nodes()
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		node, getErr := nodes.Get(ctx, nodeName, metaV1.GetOptions{})
		if getErr != nil {
			return fmt.Errorf("couldn't get node %q for cluster %q: %w", nodeName, cluster, getErr)
		}
		node.Spec.Taints = append(node.Spec.Taints, coreV1.Taint{
			Key:       taintKey,
			Value:     "maestro",
			Effect:    coreV1.TaintEffectNoSchedule,
			TimeAdded: &metaV1.Time{Time: time.Now()},
		})
		node.Spec.Unschedulable = true
		_, updateErr := nodes.Update(ctx, node, metaV1.UpdateOptions{})
		return updateErr
	}); err != nil {
		t.Fatalf("couldn't update node: %v", err)
	}
}

func uncordonAndRemoveTaint(t *testing.T, kubeConfigPath string, cluster, nodeName, taintKey string) {
	ctx := context.Background()
	acts := kubernetes.NewActivities(kubeConfigPath)
	clientset, err := acts.ClientsetForContext(cluster)
	if err != nil {
		t.Fatalf("couldn't get clientset for cluster %q: %v", cluster, err)
	}
	nodes := clientset.CoreV1().Nodes()
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		node, getErr := nodes.Get(ctx, nodeName, metaV1.GetOptions{})
		if getErr != nil {
			return fmt.Errorf("couldn't get node %q for cluster %q: %w", nodeName, cluster, getErr)
		}
		remaining := make([]coreV1.Taint, 0, len(node.Spec.Taints))
		for _, taint := range node.Spec.Taints {
			if taint.Key != taintKey {
				remaining = append(remaining, taint)
			}
		}
		node.Spec.Taints = remaining
		node.Spec.Unschedulable = false
		_, updateErr := nodes.Update(ctx, node, metaV1.UpdateOptions{})
		return updateErr
	}); err != nil {
		t.Fatalf("couldn't update node: %v", err)
	}
}

func setNodeLabel(t *testing.T, kubeConfigPath string, cluster, nodeName, key, value string) {
	ctx := context.Background()
	acts := kubernetes.NewActivities(kubeConfigPath)
	clientset, err := acts.ClientsetForContext(cluster)
	if err != nil {
		t.Fatalf("couldn't get clientset for cluster %q: %v", cluster, err)
	}
	nodes := clientset.CoreV1().Nodes()
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		node, getErr := nodes.Get(ctx, nodeName, metaV1.GetOptions{})
		if getErr != nil {
			return fmt.Errorf("couldn't get node %q for cluster %q: %w", nodeName, cluster, getErr)
		}
		if node.Labels == nil {
			node.Labels = map[string]string{}
		}
		node.Labels[key] = value
		_, updateErr := nodes.Update(ctx, node, metaV1.UpdateOptions{})
		return updateErr
	}); err != nil {
		t.Fatalf("couldn't set label on node: %v", err)
	}
}

func removeNodeLabel(t *testing.T, kubeConfigPath string, cluster, nodeName, key string) {
	ctx := context.Background()
	acts := kubernetes.NewActivities(kubeConfigPath)
	clientset, err := acts.ClientsetForContext(cluster)
	if err != nil {
		t.Fatalf("couldn't get clientset for cluster %q: %v", cluster, err)
	}
	nodes := clientset.CoreV1().Nodes()
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		node, getErr := nodes.Get(ctx, nodeName, metaV1.GetOptions{})
		if getErr != nil {
			return fmt.Errorf("couldn't get node %q for cluster %q: %w", nodeName, cluster, getErr)
		}
		delete(node.Labels, key)
		_, updateErr := nodes.Update(ctx, node, metaV1.UpdateOptions{})
		return updateErr
	}); err != nil {
		t.Fatalf("couldn't remove label from node: %v", err)
	}
}

func assertUncordonedAndNoTaint(t *testing.T, kubeConfigPath string, cluster, nodeName, taintKey string) {
	ctx := context.Background()
	acts := kubernetes.NewActivities(kubeConfigPath)
	clientset, err := acts.ClientsetForContext(cluster)
	if err != nil {
		t.Fatalf("couldn't get clientset for cluster %q: %v", cluster, err)
	}
	node, err := clientset.CoreV1().Nodes().Get(ctx, nodeName, metaV1.GetOptions{})
	if err != nil {
		t.Fatalf("couldn't get node %q for cluster %q: %v", nodeName, cluster, err)
	}
	for _, taint := range node.Spec.Taints {
		if taint.Key == taintKey {
			t.Fatalf("found taint %q for node %q in cluster %q", taintKey, nodeName, cluster)
		}
	}
	if node.Spec.Unschedulable {
		t.Fatalf("node %q in cluster %q is cordoned", nodeName, cluster)
	}
}

func assertCordonedAndHasTaint(t *testing.T, kubeConfigPath string, cluster, nodeName, taintKey string) {
	ctx := context.Background()
	acts := kubernetes.NewActivities(kubeConfigPath)
	clientset, err := acts.ClientsetForContext(cluster)
	if err != nil {
		t.Fatalf("couldn't get clientset for cluster %q: %v", cluster, err)
	}
	node, err := clientset.CoreV1().Nodes().Get(ctx, nodeName, metaV1.GetOptions{})
	if err != nil {
		t.Fatalf("couldn't get node %q for cluster %q: %v", nodeName, cluster, err)
	}
	hasTaint := false
	for _, taint := range node.Spec.Taints {
		if taint.Key == taintKey {
			hasTaint = true
			break
		}
	}
	if !hasTaint {
		t.Fatalf("did not find taint %q for node %q in cluster %q", taintKey, nodeName, cluster)
	}
	if !node.Spec.Unschedulable {
		t.Fatalf("node %q in cluster %q is not cordoned", nodeName, cluster)
	}
}

func nvsentinelMaintenanceRequestCRD() *apiextensionsv1.CustomResourceDefinition {
	return &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metaV1.ObjectMeta{
			Name: "maintenancerequests.nvsentinel.dgxc.nvidia.com",
		},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: "nvsentinel.dgxc.nvidia.com",
			Scope: apiextensionsv1.ClusterScoped,
			Names: apiextensionsv1.CustomResourceDefinitionNames{
				Plural:     "maintenancerequests",
				Singular:   "maintenancerequest",
				Kind:       "MaintenanceRequest",
				ShortNames: []string{"mr"},
			},
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{
				{
					Name:    "v1",
					Served:  true,
					Storage: true,
					Schema: &apiextensionsv1.CustomResourceValidation{
						OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
							Type:     "object",
							Required: []string{"spec"},
							Properties: map[string]apiextensionsv1.JSONSchemaProps{
								"spec": {
									Type:     "object",
									Required: []string{"healthEvent", "startTime"},
									Properties: map[string]apiextensionsv1.JSONSchemaProps{
										"healthEvent": {
											Type:     "object",
											Required: []string{"nodeName"},
											Properties: map[string]apiextensionsv1.JSONSchemaProps{
												"version":                 {Type: "integer", Format: "int32"},
												"agent":                   {Type: "string"},
												"componentClass":          {Type: "string"},
												"checkName":               {Type: "string"},
												"recommendedAction":       {Type: "string"},
												"customRecommendedAction": {Type: "string"},
												"nodeName":                {Type: "string"},
											},
										},
										"startTime": {Type: "string", Format: "date-time"},
									},
								},
							},
						},
					},
				},
			},
		},
	}
}

func nvsentinelExternalRemediationCRD() *apiextensionsv1.CustomResourceDefinition {
	return &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metaV1.ObjectMeta{
			Name: "externalremediationrequests.nvsentinel.dgxc.nvidia.com",
		},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: "nvsentinel.dgxc.nvidia.com",
			Scope: apiextensionsv1.ClusterScoped,
			Names: apiextensionsv1.CustomResourceDefinitionNames{
				Plural:     "externalremediationrequests",
				Singular:   "externalremediationrequest",
				Kind:       "ExternalRemediationRequest",
				ShortNames: []string{"extrr"},
			},
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{
				{
					Name:    "v1",
					Served:  true,
					Storage: true,
					Schema: &apiextensionsv1.CustomResourceValidation{
						OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
							Type:     "object",
							Required: []string{"spec"},
							Properties: map[string]apiextensionsv1.JSONSchemaProps{
								"spec": {
									Type: "object",
									Properties: map[string]apiextensionsv1.JSONSchemaProps{
										"healthEvent": {
											Type: "object",
											Properties: map[string]apiextensionsv1.JSONSchemaProps{
												"nodeName":  {Type: "string"},
												"checkName": {Type: "string"},
											},
										},
									},
								},
								"status": {
									Type: "object",
									Properties: map[string]apiextensionsv1.JSONSchemaProps{
										"conditions": {
											Type: "array",
											Items: &apiextensionsv1.JSONSchemaPropsOrArray{
												Schema: &apiextensionsv1.JSONSchemaProps{
													Type:     "object",
													Required: []string{"type", "status"},
													Properties: map[string]apiextensionsv1.JSONSchemaProps{
														"type":               {Type: "string"},
														"status":             {Type: "string"},
														"reason":             {Type: "string"},
														"message":            {Type: "string"},
														"lastTransitionTime": {Type: "string", Format: "date-time"},
													},
												},
											},
										},
									},
								},
							},
						},
					},
					Subresources: &apiextensionsv1.CustomResourceSubresources{
						Status: &apiextensionsv1.CustomResourceSubresourceStatus{},
					},
				},
			},
		},
	}
}

func createExternalRemediationCR(t *testing.T, kubeConfigPath string, cluster, crName, nodeName string, ownershipReleased bool) {
	ctx := context.Background()
	acts := kubernetes.NewActivities(kubeConfigPath)
	dynamicClient, err := acts.DynamicClientForContext(cluster)
	if err != nil {
		t.Fatalf("couldn't get dynamic client for cluster %q: %v", cluster, err)
	}

	ownershipStatus := "Unknown"
	if ownershipReleased {
		ownershipStatus = "True"
	}

	extrr := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "nvsentinel.dgxc.nvidia.com/v1",
			"kind":       "ExternalRemediationRequest",
			"metadata": map[string]interface{}{
				"name": crName,
			},
			"spec": map[string]interface{}{
				"healthEvent": map[string]interface{}{
					"nodeName":  nodeName,
					"checkName": "test-check",
				},
			},
		},
	}

	created, err := dynamicClient.Resource(externalRemediationGVR).Create(ctx, extrr, metaV1.CreateOptions{})
	if err != nil {
		t.Fatalf("couldn't create ExtRR %q for node %q in cluster %q: %v", crName, nodeName, cluster, err)
	}

	conditions := []interface{}{
		map[string]interface{}{
			"type":   "NVSentinelOwnershipReleased",
			"status": ownershipStatus,
		},
		map[string]interface{}{
			"type":   "ExternalRemediationComplete",
			"status": "Unknown",
		},
	}
	if setErr := unstructured.SetNestedSlice(created.Object, conditions, "status", "conditions"); setErr != nil {
		t.Fatalf("couldn't set ExtRR conditions: %v", setErr)
	}
	if _, err = dynamicClient.Resource(externalRemediationGVR).UpdateStatus(ctx, created, metaV1.UpdateOptions{}); err != nil {
		t.Fatalf("couldn't update ExtRR %q status in cluster %q: %v", crName, cluster, err)
	}
	t.Logf("Created ExtRR %s (ownershipReleased=%v)", crName, ownershipReleased)
}

func getExternalRemediationCRUID(t *testing.T, kubeConfigPath string, cluster, crName string) string {
	t.Helper()
	ctx := context.Background()
	acts := kubernetes.NewActivities(kubeConfigPath)
	dynamicClient, err := acts.DynamicClientForContext(cluster)
	if err != nil {
		t.Fatalf("couldn't get dynamic client for cluster %q: %v", cluster, err)
	}

	cr, err := dynamicClient.Resource(externalRemediationGVR).Get(ctx, crName, metaV1.GetOptions{})
	if err != nil {
		t.Fatalf("couldn't get ExtRR %q in cluster %q: %v", crName, cluster, err)
	}
	return string(cr.GetUID())
}

func deleteExternalRemediationCR(t *testing.T, kubeConfigPath string, cluster, crName string) {
	ctx := context.Background()
	acts := kubernetes.NewActivities(kubeConfigPath)
	dynamicClient, err := acts.DynamicClientForContext(cluster)
	if err != nil {
		t.Fatalf("couldn't get dynamic client for cluster %q: %v", cluster, err)
	}

	err = dynamicClient.Resource(externalRemediationGVR).Delete(ctx, crName, metaV1.DeleteOptions{})
	if err != nil && !errors.IsNotFound(err) {
		t.Fatalf("couldn't delete ExtRR %q in cluster %q: %v", crName, cluster, err)
	}
}

func assertExternalRemediationComplete(t *testing.T, kubeConfigPath string, cluster, crName, wantStatus string) {
	t.Helper()
	ctx := context.Background()
	acts := kubernetes.NewActivities(kubeConfigPath)
	dynamicClient, err := acts.DynamicClientForContext(cluster)
	if err != nil {
		t.Fatalf("couldn't get dynamic client for cluster %q: %v", cluster, err)
	}

	cr, err := dynamicClient.Resource(externalRemediationGVR).Get(ctx, crName, metaV1.GetOptions{})
	if err != nil {
		t.Fatalf("couldn't get ExtRR %q in cluster %q: %v", crName, cluster, err)
	}

	conditions, found, err := unstructured.NestedSlice(cr.Object, "status", "conditions")
	if err != nil || !found {
		t.Fatalf("couldn't read ExtRR conditions: found=%v err=%v", found, err)
	}

	for _, c := range conditions {
		condMap, ok := c.(map[string]interface{})
		if !ok {
			continue
		}
		if condMap["type"] != "ExternalRemediationComplete" {
			continue
		}
		if condMap["status"] != wantStatus {
			t.Fatalf("ExternalRemediationComplete status = %v, want %v", condMap["status"], wantStatus)
		}
		return
	}
	t.Fatal("ExternalRemediationComplete condition not found")
}

func nodeActionCRD() *apiextensionsv1.CustomResourceDefinition {
	return &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metaV1.ObjectMeta{
			Name: "nodeactions.workflow.example.com",
		},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: "workflow.example.com",
			Scope: apiextensionsv1.ClusterScoped,
			Names: apiextensionsv1.CustomResourceDefinitionNames{
				Plural:   "nodeactions",
				Singular: "nodeaction",
				Kind:     "NodeAction",
			},
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{
				{
					Name:    "v1alpha1",
					Served:  true,
					Storage: true,
					Schema: &apiextensionsv1.CustomResourceValidation{
						OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
							Type:     "object",
							Required: []string{"spec"},
							Properties: map[string]apiextensionsv1.JSONSchemaProps{
								"spec": {
									Type:     "object",
									Required: []string{"nodeName"},
									Properties: map[string]apiextensionsv1.JSONSchemaProps{
										"nodeName": {Type: "string"},
										"action":   {Type: "string"},
									},
								},
								"status": {
									Type: "object",
									Properties: map[string]apiextensionsv1.JSONSchemaProps{
										"completionTime": {
											Type:   "string",
											Format: "date-time",
										},
										"phase": {
											Type: "string",
										},
										"trackingId": {
											Type: "string",
										},
										"conditions": {
											Type: "array",
											Items: &apiextensionsv1.JSONSchemaPropsOrArray{
												Schema: &apiextensionsv1.JSONSchemaProps{
													Type:     "object",
													Required: []string{"type", "status"},
													Properties: map[string]apiextensionsv1.JSONSchemaProps{
														"type":               {Type: "string"},
														"status":             {Type: "string"},
														"reason":             {Type: "string"},
														"message":            {Type: "string"},
														"lastTransitionTime": {Type: "string", Format: "date-time"},
													},
												},
											},
										},
									},
								},
							},
						},
					},
					Subresources: &apiextensionsv1.CustomResourceSubresources{
						Status: &apiextensionsv1.CustomResourceSubresourceStatus{},
					},
				},
			},
		},
	}
}

func addCRD(env *TestEnvironment, crd *apiextensionsv1.CustomResourceDefinition) error {
	simulator, ok := env.Simulators["kwok"]
	if !ok {
		return fmt.Errorf("kwok simulator not found in test environment")
	}

	kwokController, ok := simulator.(*kwok.Kwok)
	if !ok {
		return fmt.Errorf("simulator 'kwok' is not of the expected type (*kwok.Kwok), but %T", simulator)
	}

	restCfg, err := clientcmd.RESTConfigFromKubeConfig(kwokController.KubeConfig)
	if err != nil {
		return fmt.Errorf("failed to get rest client config: %w", err)
	}
	dynamicClient, err := dynamic.NewForConfig(restCfg)
	if err != nil {
		return fmt.Errorf("failed to create dynamic client: %w", err)
	}

	crdGVR := schema.GroupVersionResource{
		Group:    "apiextensions.k8s.io",
		Version:  "v1",
		Resource: "customresourcedefinitions",
	}

	unstructuredCRD, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&crd)
	if err != nil {
		return fmt.Errorf("failed to convert CRD %s to unstructured: %w", crd.Name, err)
	}

	_, err = dynamicClient.Resource(crdGVR).Create(env.ctx, &unstructured.Unstructured{Object: unstructuredCRD}, metaV1.CreateOptions{})
	if err != nil {
		return fmt.Errorf("failed to create CRD %s: %w", crd.Name, err)
	}

	err = kwait.PollUntilContextTimeout(env.ctx, 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		createdCRD, getErr := dynamicClient.Resource(crdGVR).Get(ctx, crd.Name, metaV1.GetOptions{})
		if getErr != nil {
			if errors.IsNotFound(getErr) {
				return false, nil
			}
			return false, getErr
		}
		conditionsValue, found, conditionsErr := unstructured.NestedFieldNoCopy(createdCRD.Object, "status", "conditions")
		if conditionsErr != nil {
			return false, conditionsErr
		}
		if !found || conditionsValue == nil {
			return false, nil
		}
		conditions, ok := conditionsValue.([]interface{})
		if !ok {
			return false, fmt.Errorf("CRD status.conditions has type %T, want []interface{}", conditionsValue)
		}
		for _, rawCondition := range conditions {
			condition, ok := rawCondition.(map[string]interface{})
			if ok && condition["type"] == "Established" && condition["status"] == "True" {
				return true, nil
			}
		}
		return false, nil
	})
	if err != nil {
		return fmt.Errorf("failed waiting for CRD %s to become established: %w", crd.Name, err)
	}

	return nil
}

func testGetHostnamesInDomain(t *testing.T, kubeConfigPath string) {
	ctx := context.Background()
	clusterName := "kwok-cluster-0"
	domainLabelKey := "nvidia.com/test-domain"

	acts := kubernetes.NewActivities(kubeConfigPath)
	acts.SetDomainLabelKey(domainLabelKey)

	clientset, err := acts.ClientsetForContext(clusterName)
	if err != nil {
		t.Fatalf("couldn't get clientset: %v", err)
	}

	// Label two nodes with the same domain, one with a different domain
	for _, tc := range []struct {
		node   string
		domain string
	}{
		{"kwok-node-0", "domain-A"},
		{"kwok-node-1", "domain-A"},
		{"kwok-node-2", "domain-B"},
	} {
		nodes := clientset.CoreV1().Nodes()
		if updateErr := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			n, getErr := nodes.Get(ctx, tc.node, metaV1.GetOptions{})
			if getErr != nil {
				return fmt.Errorf("couldn't get node %s: %w", tc.node, getErr)
			}
			if n.Labels == nil {
				n.Labels = map[string]string{}
			}
			n.Labels[domainLabelKey] = tc.domain
			_, updateErr := nodes.Update(ctx, n, metaV1.UpdateOptions{})
			return updateErr
		}); updateErr != nil {
			t.Fatalf("couldn't label node %s: %v", tc.node, updateErr)
		}
	}

	// Look up domain for kwok-node-0 (domain-A)
	hostnames, err := acts.GetHostnamesInDomain(ctx, clusterName, "kwok-node-0")
	if err != nil {
		t.Fatalf("GetHostnamesInDomain failed: %v", err)
	}

	if len(hostnames) != 2 {
		t.Fatalf("expected 2 hostnames in domain-A, got %d: %v", len(hostnames), hostnames)
	}
	t.Logf("domain-A hostnames: %v", hostnames)

	// Look up domain for kwok-node-2 (domain-B, only one node)
	hostnames, err = acts.GetHostnamesInDomain(ctx, clusterName, "kwok-node-2")
	if err != nil {
		t.Fatalf("GetHostnamesInDomain failed: %v", err)
	}

	if len(hostnames) != 1 || hostnames[0] != "kwok-node-2" {
		t.Fatalf("expected [kwok-node-2] in domain-B, got %v", hostnames)
	}
	t.Logf("domain-B hostnames: %v", hostnames)

	// Node without the label should error
	_, err = acts.GetHostnamesInDomain(ctx, clusterName, "kwok-node-3")
	if err == nil {
		t.Fatal("expected error for node without domain label, got nil")
	}
	t.Logf("correctly got error for unlabeled node: %v", err)
}

// TestKubernetesBulkRemoveTaint runs on its own single-cluster kwok
// environment: the builtin resolves the cluster implicitly, which refuses to
// guess between the shared environment's two clusters.
func TestKubernetesBulkRemoveTaint(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	kwokCluster, err := kwok.NewKwokSingleCluster(t)
	if err != nil {
		t.Fatalf("couldn't create kwok cluster: %v", err)
	}

	scriptName := "bulk_remove_taint.star"
	script := `
def bulk_remove_taint_fn(nodes, taint_key, want_missing):
    """Bulk removes a taint and verifies the per-node failure map.

    Args:
        nodes: string, comma separated node names
        taint_key: string, taint key to remove
        want_missing: string, node expected to fail, empty when none should
    """
    node_list = [node for node in nodes.split(",") if node != ""]
    result = kubernetes.bulk_remove_taint(node_list, taint_key)
    failures = result.failures
    if want_missing == "":
        if len(failures) != 0:
            fail("expected no failures, got " + str(failures))
    elif len(failures) != 1 or want_missing not in failures:
        fail("expected a failure only for " + want_missing + ", got " + str(failures))

bulk_remove_taint_wf = register_workflow(bulk_remove_taint_fn)
`

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithSimulator("kwok", kwokCluster),
	)

	clusterName := "kwok-cluster-0"
	taintKey := "screentest.dgxc.nvidia.com/role"
	otherTaintKey := "bulk-remove-taint-unrelated"
	// Every kwok node carries this built-in taint; it doubles as proof that
	// unrelated taints survive the bulk removal.
	kwokTaintKey := "kwok.x-k8s.io/node"

	addNodeTaint(t, kwokCluster.KubeConfigPath, clusterName, "kwok-node-1", taintKey)
	addNodeTaint(t, kwokCluster.KubeConfigPath, clusterName, "kwok-node-1", otherTaintKey)
	addNodeTaint(t, kwokCluster.KubeConfigPath, clusterName, "kwok-node-2", taintKey)

	run := env.RunWorkflow(scriptName, "bulk_remove_taint_fn", map[string]string{
		"nodes":        "kwok-node-1,kwok-node-2,no-such-node",
		"taint_key":    taintKey,
		"want_missing": "no-such-node",
	})
	if err := run.Get(ctx, nil); err != nil {
		t.Fatalf("bulk remove taint workflow error: %v", err)
	}

	assertTaintAbsentOthersPresent(t, kwokCluster.KubeConfigPath, clusterName, "kwok-node-1", taintKey, []string{otherTaintKey, kwokTaintKey})
	assertTaintAbsentOthersPresent(t, kwokCluster.KubeConfigPath, clusterName, "kwok-node-2", taintKey, []string{kwokTaintKey})

	// Idempotent: the taint is already gone, so the same call succeeds with
	// no per-node failures.
	rerun := env.RunWorkflow(scriptName, "bulk_remove_taint_fn", map[string]string{
		"nodes":        "kwok-node-1,kwok-node-2",
		"taint_key":    taintKey,
		"want_missing": "",
	})
	if err := rerun.Get(ctx, nil); err != nil {
		t.Fatalf("idempotent bulk remove taint workflow error: %v", err)
	}
	assertTaintAbsentOthersPresent(t, kwokCluster.KubeConfigPath, clusterName, "kwok-node-1", taintKey, []string{otherTaintKey, kwokTaintKey})
}

func addNodeTaint(t *testing.T, kubeConfigPath string, cluster, nodeName, taintKey string) {
	ctx := context.Background()
	acts := kubernetes.NewActivities(kubeConfigPath)
	clientset, err := acts.ClientsetForContext(cluster)
	if err != nil {
		t.Fatalf("couldn't get clientset for cluster %q: %v", cluster, err)
	}
	nodes := clientset.CoreV1().Nodes()
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		node, getErr := nodes.Get(ctx, nodeName, metaV1.GetOptions{})
		if getErr != nil {
			return fmt.Errorf("couldn't get node %q for cluster %q: %w", nodeName, cluster, getErr)
		}
		node.Spec.Taints = append(node.Spec.Taints, coreV1.Taint{
			Key:    taintKey,
			Effect: coreV1.TaintEffectNoSchedule,
		})
		_, updateErr := nodes.Update(ctx, node, metaV1.UpdateOptions{})
		return updateErr
	}); err != nil {
		t.Fatalf("couldn't taint node: %v", err)
	}
}

// assertTaintAbsentOthersPresent checks presence per key rather than the
// exact taint set: kwok nodes carry transient lifecycle taints (e.g.
// node.kubernetes.io/not-ready) that would make an exact match flaky.
func assertTaintAbsentOthersPresent(t *testing.T, kubeConfigPath string, cluster, nodeName, absentKey string, presentKeys []string) {
	ctx := context.Background()
	acts := kubernetes.NewActivities(kubeConfigPath)
	clientset, err := acts.ClientsetForContext(cluster)
	if err != nil {
		t.Fatalf("couldn't get clientset for cluster %q: %v", cluster, err)
	}
	node, err := clientset.CoreV1().Nodes().Get(ctx, nodeName, metaV1.GetOptions{})
	if err != nil {
		t.Fatalf("couldn't get node %q for cluster %q: %v", nodeName, cluster, err)
	}
	gotKeys := make([]string, 0, len(node.Spec.Taints))
	for _, taint := range node.Spec.Taints {
		gotKeys = append(gotKeys, taint.Key)
	}
	if slices.Contains(gotKeys, absentKey) {
		t.Fatalf("taint %q still on node %q: %v", absentKey, nodeName, gotKeys)
	}
	for _, key := range presentKeys {
		if !slices.Contains(gotKeys, key) {
			t.Fatalf("taint %q missing from node %q: %v", key, nodeName, gotKeys)
		}
	}
}

// TestKubernetesBulkRemoveNodeLabels runs on its own single-cluster kwok
// environment: the builtin resolves the cluster implicitly, which refuses to
// guess between the shared environment's two clusters.
func TestKubernetesBulkRemoveNodeLabels(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	kwokCluster, err := kwok.NewKwokSingleCluster(t)
	if err != nil {
		t.Fatalf("couldn't create kwok cluster: %v", err)
	}

	scriptName := "bulk_remove_node_labels.star"
	script := `
def bulk_remove_node_labels_fn(nodes, keys, want_failures):
    """Removes label keys from several nodes and verifies the per-node result.

    Args:
        nodes: string, comma separated node names
        keys: string, comma separated label keys
        want_failures: string, comma separated node names expected to fail
    """
    node_list = [n for n in nodes.split(",") if n != ""]
    key_list = [k for k in keys.split(",") if k != ""]
    result = kubernetes.bulk_remove_node_labels(node_list, key_list)
    want = [n for n in want_failures.split(",") if n != ""]
    if len(result.failures) != len(want):
        fail("failures = " + str(result.failures) + ", want entries for " + str(want))
    for n in want:
        if n not in result.failures:
            fail("expected a failure for " + n + ", got " + str(result.failures))

bulk_remove_node_labels_wf = register_workflow(bulk_remove_node_labels_fn)
`

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithSimulator("kwok", kwokCluster),
	)

	clusterName := "kwok-cluster-0"
	roleKey := "screentest.dgxc.nvidia.com/role"
	optOutKey := "nvsentinel.dgxc.nvidia.com/managed"
	nodeA := "kwok-node-6"
	nodeB := "kwok-node-7"

	for _, nodeName := range []string{nodeA, nodeB} {
		setNodeLabel(t, kwokCluster.KubeConfigPath, clusterName, nodeName, roleKey, "screening")
		setNodeLabel(t, kwokCluster.KubeConfigPath, clusterName, nodeName, optOutKey, "false")
	}

	// The cases are order-dependent, so they run inline rather than as subtests
	runCase := func(args map[string]string) {
		t.Helper()
		run := env.RunWorkflow(scriptName, "bulk_remove_node_labels_fn", args)
		if err := run.Get(ctx, nil); err != nil {
			t.Fatalf("bulk_remove_node_labels workflow failed: %v", err)
		}
	}

	runCase(map[string]string{
		"nodes":         nodeA + "," + nodeB,
		"keys":          roleKey + "," + optOutKey,
		"want_failures": "",
	})
	for _, nodeName := range []string{nodeA, nodeB} {
		assertNodeLabelsAbsent(t, kwokCluster.KubeConfigPath, clusterName, nodeName, []string{roleKey, optOutKey})
	}

	// A second pass over already-clean nodes succeeds without an update
	runCase(map[string]string{
		"nodes":         nodeA + "," + nodeB,
		"keys":          roleKey + "," + optOutKey,
		"want_failures": "",
	})

	// A missing node fails forward in the result without failing the others
	setNodeLabel(t, kwokCluster.KubeConfigPath, clusterName, nodeA, roleKey, "screening")
	runCase(map[string]string{
		"nodes":         nodeA + ",no-such-node",
		"keys":          roleKey,
		"want_failures": "no-such-node",
	})
	assertNodeLabelsAbsent(t, kwokCluster.KubeConfigPath, clusterName, nodeA, []string{roleKey})
}

func assertNodeLabelsAbsent(t *testing.T, kubeConfigPath string, cluster, nodeName string, keys []string) {
	t.Helper()
	ctx := context.Background()
	acts := kubernetes.NewActivities(kubeConfigPath)
	clientset, err := acts.ClientsetForContext(cluster)
	if err != nil {
		t.Fatalf("couldn't get clientset for cluster %q: %v", cluster, err)
	}
	node, err := clientset.CoreV1().Nodes().Get(ctx, nodeName, metaV1.GetOptions{})
	if err != nil {
		t.Fatalf("couldn't get node %q for cluster %q: %v", nodeName, cluster, err)
	}
	for _, key := range keys {
		if value, ok := node.Labels[key]; ok {
			t.Fatalf("node %q still carries label %s=%s", nodeName, key, value)
		}
	}
}

// TestKubernetesBulkSetNodeLabels runs on its own single-cluster kwok
// environment: the builtin resolves the cluster implicitly, which refuses to
// guess between the shared environment's two clusters.
func TestKubernetesBulkSetNodeLabels(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	kwok, err := kwok.NewKwokSingleCluster(t)
	if err != nil {
		t.Fatalf("couldn't create kwok cluster: %v", err)
	}

	scriptName := "bulk_set_node_labels.star"
	script := `
def bulk_set_node_labels_fn(nodes, label_key, label_value, want_failed):
    """Sets one label on several nodes and verifies the per-node result.

    Args:
        nodes: string, comma separated node names
        label_key: string, label key
        label_value: string, label value
        want_failed: string, comma separated node names expected to fail
    """
    node_list = [node for node in nodes.split(",") if node != ""]
    result = kubernetes.bulk_set_node_labels(node_list, {label_key: label_value})
    want = [node for node in want_failed.split(",") if node != ""]
    if len(result.failures) != len(want):
        fail("expected " + str(len(want)) + " failures, got " + str(result.failures))
    for node in want:
        if node not in result.failures:
            fail("expected a failure for " + node + ", got " + str(result.failures))

bulk_set_node_labels_wf = register_workflow(bulk_set_node_labels_fn)
`

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithSimulator("kwok", kwok),
	)

	clusterName := "kwok-cluster-0"
	labelKey := "screentest.dgxc.nvidia.com/role"
	nodeA := "kwok-node-0"
	nodeB := "kwok-node-1"
	t.Cleanup(func() {
		removeNodeLabel(t, kwok.KubeConfigPath, clusterName, nodeA, labelKey)
		removeNodeLabel(t, kwok.KubeConfigPath, clusterName, nodeB, labelKey)
	})

	runBulk := func(name string, args map[string]string) {
		t.Run(name, func(t *testing.T) {
			run := env.RunWorkflow(scriptName, "bulk_set_node_labels_fn", args)
			if err := run.Get(ctx, nil); err != nil {
				t.Fatalf("bulk_set_node_labels workflow failed: %v", err)
			}
		})
	}
	args := map[string]string{
		"nodes":       nodeA + "," + nodeB + ",missing-node",
		"label_key":   labelKey,
		"label_value": "screening",
		"want_failed": "missing-node",
	}

	// Fail-forward: the missing node fails alone, the real nodes get the label.
	runBulk("FailForward", args)
	assertNodeLabelValue(t, kwok.KubeConfigPath, clusterName, nodeA, labelKey, "screening")
	assertNodeLabelValue(t, kwok.KubeConfigPath, clusterName, nodeB, labelKey, "screening")

	runBulk("IdempotentRerun", args)
	assertNodeLabelValue(t, kwok.KubeConfigPath, clusterName, nodeA, labelKey, "screening")
	assertNodeLabelValue(t, kwok.KubeConfigPath, clusterName, nodeB, labelKey, "screening")

	// A role move rewrites only the label's value.
	moved := map[string]string{}
	for k, v := range args {
		moved[k] = v
	}
	moved["label_value"] = "multirack"
	runBulk("RewritesValue", moved)
	assertNodeLabelValue(t, kwok.KubeConfigPath, clusterName, nodeA, labelKey, "multirack")
	assertNodeLabelValue(t, kwok.KubeConfigPath, clusterName, nodeB, labelKey, "multirack")
}

func assertNodeLabelValue(t *testing.T, kubeConfigPath string, cluster, nodeName, key, want string) {
	t.Helper()
	acts := kubernetes.NewActivities(kubeConfigPath)
	clientset, err := acts.ClientsetForContext(cluster)
	if err != nil {
		t.Fatalf("couldn't get clientset for cluster %q: %v", cluster, err)
	}
	node, err := clientset.CoreV1().Nodes().Get(context.Background(), nodeName, metaV1.GetOptions{})
	if err != nil {
		t.Fatalf("couldn't get node %q for cluster %q: %v", nodeName, cluster, err)
	}
	if got := node.Labels[key]; got != want {
		t.Fatalf("node %q label %s = %q, want %q", nodeName, key, got, want)
	}
}

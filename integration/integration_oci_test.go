// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/oracle/oci-go-sdk/v65/cims"
	"github.com/oracle/oci-go-sdk/v65/common"
	"github.com/oracle/oci-go-sdk/v65/core"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/bcmsim"
	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/oci/ocicomputesim"
	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/oci/ocisrsim"
	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/oci/ocicompute"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/oci/ocisr"
	maestro "github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

type dynamicChannelModuleConfig struct{}

func (dynamicChannelModuleConfig) Validate() error {
	return nil
}

func dynamicChannelModuleSpec(ch chan string, timeout time.Duration) moduleloader.ModuleSpecConstructor {
	return moduleloader.NewModuleSpec("channel", func(cfg *dynamicChannelModuleConfig, parsed *moduleloader.ParsedTOMLConfig, infra moduleloader.ModuleInfra, l *modules.Loader, w worker.Worker) (scriptrt.Module, error) {
		return NewChannelModule(w, ch, timeout), nil
	})
}

const ociComputeWaitForAvailableComputeHostV2Script = `
def test_wait_for_available_compute_host_v2(compute_gpu_memory_fabric_ocid):
	"""This tests waiting for a healthy and unoccupied compute host to be available.

	Args:
		compute_gpu_memory_fabric_ocid: string, the OCID of the compute GPU memory fabric.
	"""
	ocicompute.wait_for_available_compute_host_v2(compute_gpu_memory_fabric_ocid)

register_workflow(test_wait_for_available_compute_host_v2)
`

func TestOCICompute_MarkInstancesAsUnhealthyAndWaitForHealthyComputeHost(t *testing.T) {
	t.Parallel()

	script := `
def test_mark_instances_as_unhealthy(instance_ocids):
	"""This tests marking instances as unhealthy.

	Args:
		instance_ocids: list[string], the OCIDs of the instances to mark as unhealthy.
	"""
	for instance_ocid in instance_ocids:
		ocicompute.mark_instance_as_unhealthy(instance_ocid)

def test_wait_for_available_compute_host(compartment_ocid, compute_gpu_memory_fabric_ocid):
	"""This tests waiting for a healthy and unoccupied compute host to be available.

	Args:
		compartment_ocid: string, the OCID of the compartment.
		compute_gpu_memory_fabric_ocid: string, the OCID of the compute GPU memory fabric.
	"""
	ocicompute.wait_for_available_compute_host(compartment_ocid, compute_gpu_memory_fabric_ocid)

def test_wait_for_available_compute_host_v2(compute_gpu_memory_fabric_ocid):
	"""This tests waiting for a healthy and unoccupied compute host to be available.

	Args:
		compute_gpu_memory_fabric_ocid: string, the OCID of the compute GPU memory fabric.
	"""
	ocicompute.wait_for_available_compute_host_v2(compute_gpu_memory_fabric_ocid)

register_workflow(test_mark_instances_as_unhealthy)
register_workflow(test_wait_for_available_compute_host)
register_workflow(test_wait_for_available_compute_host_v2)
`

	scriptName := "test_mark_instances_as_unhealthy_and_wait_for_healthy_compute_host.star"

	sim, err := ocicomputesim.NewOCIComputeSimulator(t)
	if err != nil {
		t.Fatalf("failed to create OCI compute simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithModuleConfig("signalstore", ""),
		WithSimulator("ocicompute", sim),
	)

	computeHost, err := sim.GetComputeHostForInstance("instance-0")
	if err != nil {
		t.Fatalf("failed to get compute host for instance from sim: %v", err)
	}
	compartmentOCID := *computeHost.CompartmentId
	computeGpuMemoryFabricOCID := *computeHost.GpuMemoryFabricId

	computeHost1, err := sim.GetComputeHostForInstance("instance-1")
	if err != nil {
		t.Fatalf("failed to get compute host for instance from sim: %v", err)
	}
	computeHost1.CompartmentId = &ocicomputesim.TenancyID
	if err = sim.UpdateComputeHost(computeHost1); err != nil {
		t.Fatalf("failed to update compute host in sim: %v", err)
	}

	// mark some instances as unhealthy
	wfRun := env.RunWorkflow(scriptName, "test_mark_instances_as_unhealthy", map[string]any{
		"instance_ocids": []string{"instance-0", "instance-1"},
	})
	if err = wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get workflow result: %v", err)
	}

	// wait for a healthy and unoccupied compute host to be available
	wfRun = env.RunWorkflow(scriptName, "test_wait_for_available_compute_host", map[string]any{
		"compartment_ocid":               compartmentOCID,
		"compute_gpu_memory_fabric_ocid": computeGpuMemoryFabricOCID,
	})

	// check that the workflow is waiting for a compute host to be available
	if err = temporaltest.WaitForTimerStarted(t.Context(), env.TemporalService.GetClient(), wfRun); err != nil {
		t.Fatalf("failed to wait for compute host timer to start: %v", err)
	}

	// mark the compute host as available
	if err = sim.MarkComputeHostAsAvailable(*computeHost.Id); err != nil {
		t.Fatalf("failed to mark compute host as available from sim: %v", err)
	}

	// trigger compute host poller
	scheduleID := fmt.Sprintf("schedule_%s/%s_poller", ocicompute.LegacyTemporalModuleName, ocicompute.ComputeHostSignalKind)
	if err = temporaltest.TriggerScheduledWorkflowRun(t, t.Context(), env.TemporalService.GetClient(), scheduleID).Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to trigger poller: %v", err)
	}

	// now check after a compute host was made available
	if err = wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow did not complete successfully: %v", err)
	}

	// wait for a healthy and available compute host (without specifying compartment id) to be available
	wfRun = env.RunWorkflow(scriptName, "test_wait_for_available_compute_host_v2", map[string]any{
		"compute_gpu_memory_fabric_ocid": computeGpuMemoryFabricOCID,
	})

	// check that the workflow is waiting for a compute host to be available
	if err = temporaltest.WaitForTimerStarted(t.Context(), env.TemporalService.GetClient(), wfRun); err != nil {
		t.Fatalf("failed to wait for compute host timer to start: %v", err)
	}

	// mark the compute host as available
	if err = sim.MarkComputeHostAsAvailable(*computeHost1.Id); err != nil {
		t.Fatalf("failed to mark compute host as available from sim: %v", err)
	}

	// trigger compute host poller
	if err = temporaltest.TriggerScheduledWorkflowRun(t, t.Context(), env.TemporalService.GetClient(), scheduleID).Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to trigger poller: %v", err)
	}

	// now check after a compute host was made available
	if err = wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow did not complete successfully: %v", err)
	}
}

func TestOCICompute_DynamicWaitForAvailableComputeHost(t *testing.T) {
	t.Parallel()

	sim, err := ocicomputesim.NewOCIComputeSimulator(t)
	if err != nil {
		t.Fatalf("failed to create OCI compute simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("signalstore", ""),
		WithSimulator("ocicompute", sim),
	)

	tenantID := "dynamic-oci-compute"
	tenantUUID := env.CreateTestTenant(tenantID)
	scriptName := "test_dynamic_oci_compute.star"
	err = env.AddScriptWithTenant(scriptName, ociComputeWaitForAvailableComputeHostV2Script, tenantUUID.String())
	if err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	syncRes := TriggerBootstrapScheduleSync(t, env, moduleloader.SyncModuleSchedulesScheduleID)
	if len(syncRes.Errors) != 0 {
		t.Fatalf("dynamic module schedule sync returned errors: %v", syncRes.Errors)
	}

	computeHost, err := sim.GetComputeHostForInstance("instance-1")
	if err != nil {
		t.Fatalf("failed to get compute host for instance from sim: %v", err)
	}
	computeHost.CompartmentId = &ocicomputesim.TenancyID
	if err = sim.UpdateComputeHost(computeHost); err != nil {
		t.Fatalf("failed to update compute host in sim: %v", err)
	}

	workflowRun := env.RunWorkflow(scriptName, "test_wait_for_available_compute_host_v2", map[string]any{
		"compute_gpu_memory_fabric_ocid": *computeHost.GpuMemoryFabricId,
	}, WithTenantUUID(tenantUUID.String()))
	if err = temporaltest.WaitForTimerStarted(t.Context(), env.TemporalService.GetClient(), workflowRun); err != nil {
		t.Fatalf("failed to wait for compute host timer to start: %v", err)
	}

	if err = sim.MarkComputeHostAsAvailable(*computeHost.Id); err != nil {
		t.Fatalf("failed to mark compute host as available from sim: %v", err)
	}

	baseScheduleID := fmt.Sprintf("schedule_%s/%s_poller", ocicompute.ModuleName, ocicompute.ComputeHostSignalKind)
	scheduleID := maestro.TenantScopedScheduleID(tenantUUID.String(), tenantID, baseScheduleID)
	if err = temporaltest.TriggerScheduledWorkflowRun(t, t.Context(), env.TemporalService.GetClient(), scheduleID).Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to trigger dynamic compute host poller: %v", err)
	}

	if err = workflowRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow did not complete successfully: %v", err)
	}
}

func TestOCICompute_DynamicWaitForAvailableComputeHostTenantIsolation(t *testing.T) {
	t.Parallel()

	sim, err := ocicomputesim.NewOCIComputeSimulator(t)
	if err != nil {
		t.Fatalf("failed to create OCI compute simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("signalstore", ""),
		WithSimulator("ocicompute", sim),
	)

	tenantAID := "dynamic-oci-compute-a"
	tenantAUUID := env.CreateTestTenant(tenantAID)
	tenantBID := "dynamic-oci-compute-b"
	tenantBUUID := env.CreateTestTenant(tenantBID)
	scriptName := "test_dynamic_oci_compute_tenant_isolation.star"
	if err = env.AddScriptWithTenant(scriptName, ociComputeWaitForAvailableComputeHostV2Script, tenantAUUID.String()); err != nil {
		t.Fatalf("failed to add script for tenant A: %v", err)
	}
	if err = env.AddScriptWithTenant(scriptName, ociComputeWaitForAvailableComputeHostV2Script, tenantBUUID.String()); err != nil {
		t.Fatalf("failed to add script for tenant B: %v", err)
	}

	syncRes := TriggerBootstrapScheduleSync(t, env, moduleloader.SyncModuleSchedulesScheduleID)
	if len(syncRes.Errors) != 0 {
		t.Fatalf("dynamic module schedule sync returned errors: %v", syncRes.Errors)
	}

	var computeHost *core.ComputeHost
	for _, instanceID := range []string{"instance-1", "instance-2"} {
		computeHost, err = sim.GetComputeHostForInstance(instanceID)
		if err != nil {
			t.Fatalf("failed to get compute host for instance %s from sim: %v", instanceID, err)
		}
		computeHost.CompartmentId = &ocicomputesim.TenancyID
		if err = sim.UpdateComputeHost(computeHost); err != nil {
			t.Fatalf("failed to update compute host in sim: %v", err)
		}
		if err = sim.MarkComputeHostAsAvailable(*computeHost.Id); err != nil {
			t.Fatalf("failed to mark compute host %s as available from sim: %v", *computeHost.Id, err)
		}
	}

	computeHost, err = sim.GetComputeHostForInstance("instance-1")
	if err != nil {
		t.Fatalf("failed to get compute host for instance from sim: %v", err)
	}
	workflowA := env.RunWorkflow(scriptName, "test_wait_for_available_compute_host_v2", map[string]any{
		"compute_gpu_memory_fabric_ocid": *computeHost.GpuMemoryFabricId,
	}, WithTenantUUID(tenantAUUID.String()))
	if err = temporaltest.WaitForTimerStarted(t.Context(), env.TemporalService.GetClient(), workflowA); err != nil {
		t.Fatalf("failed to wait for tenant A compute host timer to start: %v", err)
	}
	workflowB := env.RunWorkflow(scriptName, "test_wait_for_available_compute_host_v2", map[string]any{
		"compute_gpu_memory_fabric_ocid": *computeHost.GpuMemoryFabricId,
	}, WithTenantUUID(tenantBUUID.String()))
	if err = temporaltest.WaitForTimerStarted(t.Context(), env.TemporalService.GetClient(), workflowB); err != nil {
		t.Fatalf("failed to wait for tenant B compute host timer to start: %v", err)
	}

	baseScheduleID := fmt.Sprintf("schedule_%s/%s_poller", ocicompute.ModuleName, ocicompute.ComputeHostSignalKind)
	scheduleAID := maestro.TenantScopedScheduleID(tenantAUUID.String(), tenantAID, baseScheduleID)
	if err = temporaltest.TriggerScheduledWorkflowRun(t, t.Context(), env.TemporalService.GetClient(), scheduleAID).Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to trigger tenant A dynamic compute host poller: %v", err)
	}
	if err = workflowA.Get(t.Context(), nil); err != nil {
		t.Fatalf("tenant A workflow did not complete successfully: %v", err)
	}
	execution, err := env.TemporalService.GetClient().DescribeWorkflowExecution(t.Context(), workflowB.GetID(), workflowB.GetRunID())
	if err != nil {
		t.Fatalf("failed to describe tenant B workflow: %v", err)
	}
	if execution.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
		t.Fatalf("tenant B workflow status = %s, want running", execution.WorkflowExecutionInfo.Status)
	}

	scheduleBID := maestro.TenantScopedScheduleID(tenantBUUID.String(), tenantBID, baseScheduleID)
	if err = temporaltest.TriggerScheduledWorkflowRun(t, t.Context(), env.TemporalService.GetClient(), scheduleBID).Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to trigger tenant B dynamic compute host poller: %v", err)
	}
	if err = workflowB.Get(t.Context(), nil); err != nil {
		t.Fatalf("tenant B workflow did not complete successfully: %v", err)
	}
}

func TestOCICompute_DynamicInstanceCompartmentOCIDsTenantConfig(t *testing.T) {
	t.Parallel()

	script := `
def test_instance_compartment_ocids(expected):
	"""This tests per-tenant OCI compute module config.

	Args:
		expected: list[string], expected compartment OCIDs.
	"""
	got = ocicompute.instance_compartment_ocids()
	if got != expected:
		fail("expected instance_compartment_ocids %s, got %s" % (expected, got))

register_workflow(test_instance_compartment_ocids)
`

	sim, err := ocicomputesim.NewOCIComputeSimulator(t)
	if err != nil {
		t.Fatalf("failed to create OCI compute simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("signalstore", ""),
		WithSimulator("ocicompute", sim),
	)

	tenantAID := "dynamic-oci-compute-config-a"
	tenantAUUID := uuid.New()
	tenantACompartments := []string{"tenant-a-compartment"}
	RegisterTestTenantWithConfig(t, env, tenantAUUID, tenantAID, `
[modules.ocicompute]
instance_compartment_ocids = ["tenant-a-compartment"]
`)

	tenantBID := "dynamic-oci-compute-config-b"
	tenantBUUID := uuid.New()
	tenantBCompartments := []string{"tenant-b-compartment-0", "tenant-b-compartment-1"}
	RegisterTestTenantWithConfig(t, env, tenantBUUID, tenantBID, `
[modules.ocicompute]
instance_compartment_ocids = ["tenant-b-compartment-0", "tenant-b-compartment-1"]
`)

	scriptName := "test_dynamic_oci_compute_config.star"
	if err = env.AddScriptWithTenant(scriptName, script, tenantAUUID.String()); err != nil {
		t.Fatalf("failed to add script for tenant A: %v", err)
	}
	if err = env.AddScriptWithTenant(scriptName, script, tenantBUUID.String()); err != nil {
		t.Fatalf("failed to add script for tenant B: %v", err)
	}

	workflowA := env.RunWorkflow(scriptName, "test_instance_compartment_ocids", map[string]any{
		"expected": tenantACompartments,
	}, WithTenantUUID(tenantAUUID.String()))
	if err = workflowA.Get(t.Context(), nil); err != nil {
		t.Fatalf("tenant A workflow did not complete successfully: %v", err)
	}
	workflowB := env.RunWorkflow(scriptName, "test_instance_compartment_ocids", map[string]any{
		"expected": tenantBCompartments,
	}, WithTenantUUID(tenantBUUID.String()))
	if err = workflowB.Get(t.Context(), nil); err != nil {
		t.Fatalf("tenant B workflow did not complete successfully: %v", err)
	}
}

func TestOCICompute_MarkClusterAsUnhealthy(t *testing.T) {
	t.Parallel()

	script := `
def test_mark_cluster_as_unhealthy(compute_gpu_memory_cluster_ocid):
	"""This tests marking a cluster as unhealthy.

	Args:
		compute_gpu_memory_cluster_ocid: string, the OCID of the compute GPU memory cluster.
	"""
	ocicompute.mark_cluster_as_unhealthy(compute_gpu_memory_cluster_ocid)

register_workflow(test_mark_cluster_as_unhealthy)
	`

	scriptName := "test_mark_cluster_as_unhealthy.star"

	sim, err := ocicomputesim.NewOCIComputeSimulator(t)
	if err != nil {
		t.Fatalf("failed to create OCI compute simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithModuleConfig("signalstore", ""),
		WithSimulator("ocicompute", sim),
	)

	// mark cluster as unhealthy
	wfRun := env.RunWorkflow(scriptName, "test_mark_cluster_as_unhealthy", map[string]any{
		"compute_gpu_memory_cluster_ocid": "gmc-0",
	})
	if err = wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get workflow result: %v", err)
	}

	gmc, err := sim.GetComputeGpuMemoryCluster("gmc-0")
	if err != nil {
		t.Fatalf("failed to get compute gpu memory cluster from sim: %v", err)
	}
	instanceHostActions, ok := gmc.DefinedTags[ocicompute.InstanceTagComputeInstanceHostActionsKey]
	if !ok {
		t.Fatalf("expected instance host actions to be present, got %v", gmc.DefinedTags)
	}
	gmcStatus, ok := instanceHostActions[ocicompute.InstanceTagCustomerReportedGmcStatusKey]
	if !ok || gmcStatus != ocicompute.InstanceTagCustomerReportedStatusUnhealthyValue {
		t.Fatalf("expected gmc status to be set to unhealthy, got %v", instanceHostActions)
	}
}

func TestOCICompute_TerminateInstance(t *testing.T) {
	t.Parallel()

	script := `
def test_terminate_instance(instance_ocid):
	"""This tests terminating an instance.

	Args:
		instance_ocid: string, the OCID of the instance to terminate.
	"""
	ocicompute.terminate_instance(instance_ocid)

register_workflow(test_terminate_instance)
	`

	scriptName := "test_terminate_instance.star"

	sim, err := ocicomputesim.NewOCIComputeSimulator(t)
	if err != nil {
		t.Fatalf("failed to create OCI compute simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithModuleConfig("signalstore", ""),
		WithSimulator("ocicompute", sim),
	)

	wfRun := env.RunWorkflow(scriptName, "test_terminate_instance", map[string]any{
		"instance_ocid": "instance-0",
	})
	if err = wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get workflow result: %v", err)
	}

	requests := sim.TerminateRequests()
	if len(requests) != 1 {
		t.Fatalf("expected 1 terminate request, got %d", len(requests))
	}

	req := requests[0]
	if req.InstanceOCID != "instance-0" {
		t.Errorf("expected terminate request for instance-0, got %q", req.InstanceOCID)
	}
	// A node handed back for physical repair must not leave billed storage behind, and
	// preserveDataVolumesCreatedAtLaunch defaults to true, so both flags must be sent.
	if req.PreserveBootVolume == nil {
		t.Error("expected preserveBootVolume=false, got no value")
	} else if *req.PreserveBootVolume {
		t.Error("expected preserveBootVolume=false, got true")
	}
	if req.PreserveDataVolumesCreatedAtLaunch == nil {
		t.Error("expected preserveDataVolumesCreatedAtLaunch=false, got no value")
	} else if *req.PreserveDataVolumesCreatedAtLaunch {
		t.Error("expected preserveDataVolumesCreatedAtLaunch=false, got true")
	}

	instance, err := sim.GetInstance("instance-0")
	if err != nil {
		t.Fatalf("failed to get instance from sim: %v", err)
	}
	if instance.LifecycleState != core.InstanceLifecycleStateTerminated {
		t.Errorf("expected instance to be TERMINATED, got %q", instance.LifecycleState)
	}
}

func TestOCICompute_WaitForHealthyGMF(t *testing.T) {
	t.Parallel()

	script := `
def test_wait_for_healthy_gmf(compute_gpu_memory_fabric_ocid):
	"""This tests waiting for a healthy GPU memory fabric to be available.

	Args:
		compute_gpu_memory_fabric_ocid: string, the OCID of the compute GPU memory fabric.
	"""
	ocicompute.wait_for_healthy_gpu_memory_fabric(compute_gpu_memory_fabric_ocid)

register_workflow(test_wait_for_healthy_gmf)
`

	scriptName := "test_wait_for_healthy_gmf.star"

	sim, err := ocicomputesim.NewOCIComputeSimulator(t)
	if err != nil {
		t.Fatalf("failed to create OCI compute simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithModuleConfig("signalstore", ""),
		WithSimulator("ocicompute", sim),
	)

	computeHost, err := sim.GetComputeHostForInstance("instance-0")
	if err != nil {
		t.Fatalf("failed to get compute host for instance from sim: %v", err)
	}
	computeGpuMemoryFabricOCID := *computeHost.GpuMemoryFabricId

	// take down the GMF
	if err = sim.TakeDownGMF(computeGpuMemoryFabricOCID); err != nil {
		t.Fatalf("failed to take down GMF from sim: %v", err)
	}

	// wait for the GMF to be available
	wfRun := env.RunWorkflow(scriptName, "test_wait_for_healthy_gmf", map[string]any{
		"compute_gpu_memory_fabric_ocid": computeGpuMemoryFabricOCID,
	})

	// check that the workflow is waiting for the GMF to be available
	if err = temporaltest.WaitForAnyActivityRetry(t.Context(), env.TemporalService.GetClient(), wfRun); err != nil {
		t.Fatalf("failed to wait for GMF retry: %v", err)
	}

	// mark the GMF as available
	if err = sim.MarkGMFAsAvailable(computeGpuMemoryFabricOCID); err != nil {
		t.Fatalf("failed to mark GMF as available from sim: %v", err)
	}

	// now check after the GMF was made available
	if err = wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow did not complete successfully: %v", err)
	}
}

func TestOCICompute_OnMaintenance(t *testing.T) {
	t.Parallel()

	script := `
def exclude_event_fn(maintenance_event):
	"""This function determines when maintenance events should not be triggered for the workflow below.

	Args:
		maintenance_event: ocicompute.MaintenanceEvent, the maintenance event.
	"""
	node = bcm_primary.get_node_for_oci_instance(maintenance_event.instance_id)
	print("Node: %s" % node)
	return maintenance_event.maintenance_category == "OPTIONAL"

def test_on_maintenance(maintenance_event):
	"""This tests the on_maintenance entrypoint.

	Args:
		maintenance_event: ocicompute.MaintenanceEvent, the maintenance event.
	"""
	print("ID: %s" % maintenance_event.id)
	print("Instance ID: %s" % maintenance_event.instance_id)
	print("Compartment ID: %s" % maintenance_event.compartment_id)
	print("Maintenance Category: %s" % maintenance_event.maintenance_category)
	print("Maintenance Reason: %s" % maintenance_event.maintenance_reason)
	print("Instance Action: %s" % maintenance_event.instance_action)
	print("Time Window Start: %s" % maintenance_event.time_window_start)
	print("Can Reschedule: %s" % maintenance_event.can_reschedule)
	print("Description: %s" % maintenance_event.description)

wf = register_workflow(test_on_maintenance)
ocicompute.on_maintenance("on_maintenance_event_test", wf, exclude_event_fn=exclude_event_fn)
`

	scriptName := "test_on_maintenance.star"

	sim, err := ocicomputesim.NewOCIComputeSimulator(t)
	if err != nil {
		t.Fatalf("failed to create OCI compute simulator: %v", err)
	}

	bcm, err := bcmsim.NewBCMSimulator(t, "primary")
	if err != nil {
		t.Fatalf("failed to create BCM simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithModuleConfig("signalstore", ""),
		WithSimulator("ocicompute", sim),
		WithSimulator("bcm", bcm),
	)

	// trigger workflows schedule
	scheduleID := fmt.Sprintf("schedule_%s/%s_poller", ocicompute.LegacyTemporalModuleName, scriptrt.EntrypointTypeOnOCIMaintenance)
	scheduled := temporaltest.TriggerScheduledWorkflowRun(t, t.Context(), env.TemporalService.GetClient(), scheduleID)
	if err = scheduled.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get scheduled workflow for %s: %v", scheduleID, err)
	}

	// check the launched workflow
	wfID := ocicompute.GetOnMaintenanceWorkflowID(scriptName, "on_maintenance_event_test", "maintenance-event-0")
	wfRun := env.TemporalService.GetClient().GetWorkflow(t.Context(), wfID, "")
	if err = wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get on maintenance workflow result: %v", err)
	}

	// check that no workflow was launched for excluded event
	excludedWfID := ocicompute.GetOnMaintenanceWorkflowID(scriptName, "on_maintenance_event_test", "maintenance-event-1")
	excludedWfRun := env.TemporalService.GetClient().GetWorkflow(t.Context(), excludedWfID, "")
	if err = excludedWfRun.Get(t.Context(), nil); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("expected workflow not found error for %s, got %v", excludedWfID, err)
	}

	// trigger workflows schedule again
	scheduled = temporaltest.TriggerScheduledWorkflowRun(t, t.Context(), env.TemporalService.GetClient(), scheduleID)
	if err = scheduled.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get scheduled workflow for %s: %v", scheduleID, err)
	}

	// check that the workflow was not launched again
	executions, err := env.TemporalService.GetClient().ListWorkflow(t.Context(), &workflowservice.ListWorkflowExecutionsRequest{
		Query: fmt.Sprintf("WorkflowId = '%s'", wfID),
	})
	if err != nil {
		t.Fatalf("failed to list workflow executions: %v", err)
	}
	if len(executions.Executions) != 1 {
		t.Fatalf("expected 1 workflow execution, got %d", len(executions.Executions))
	}
}

func TestOCICompute_DynamicOnMaintenance(t *testing.T) {
	t.Parallel()

	script := `
def test_on_maintenance(maintenance_event):
	"""This tests the on_maintenance entrypoint.

	Args:
		maintenance_event: ocicompute.MaintenanceEvent, the maintenance event.
	"""
	print("ID: %s" % maintenance_event.id)
	print("Instance ID: %s" % maintenance_event.instance_id)
	print("Compartment ID: %s" % maintenance_event.compartment_id)
	print("Maintenance Category: %s" % maintenance_event.maintenance_category)
	print("Maintenance Reason: %s" % maintenance_event.maintenance_reason)
	print("Instance Action: %s" % maintenance_event.instance_action)
	print("Time Window Start: %s" % maintenance_event.time_window_start)
	print("Can Reschedule: %s" % maintenance_event.can_reschedule)
	print("Description: %s" % maintenance_event.description)

def exclude_event_fn(maintenance_event):
	"""This function determines when maintenance events should not trigger the workflow.

	Args:
		maintenance_event: ocicompute.MaintenanceEvent, the maintenance event.
	"""
	return maintenance_event.maintenance_category == "OPTIONAL"

wf = register_workflow(test_on_maintenance)
ocicompute.on_maintenance("on_maintenance_event_test", wf, exclude_event_fn=exclude_event_fn)
`

	sim, err := ocicomputesim.NewOCIComputeSimulator(t)
	if err != nil {
		t.Fatalf("failed to create OCI compute simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("signalstore", ""),
		WithSimulator("ocicompute", sim),
	)

	tenantID := "dynamic-oci-maintenance"
	tenantUUID := env.CreateTestTenant(tenantID)
	scriptName := "test_dynamic_oci_maintenance.star"
	err = env.AddScriptWithTenant(scriptName, script, tenantUUID.String())
	if err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	syncRes := TriggerBootstrapScheduleSync(t, env, moduleloader.SyncModuleSchedulesScheduleID)
	if len(syncRes.Errors) != 0 {
		t.Fatalf("dynamic module schedule sync returned errors: %v", syncRes.Errors)
	}

	baseScheduleID := fmt.Sprintf("schedule_%s/%s_poller", ocicompute.ModuleName, scriptrt.EntrypointTypeOnOCIMaintenance)
	scheduleID := maestro.TenantScopedScheduleID(tenantUUID.String(), tenantID, baseScheduleID)
	scheduled := temporaltest.TriggerScheduledWorkflowRun(t, t.Context(), env.TemporalService.GetClient(), scheduleID)
	if err = scheduled.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get scheduled workflow for %s: %v", scheduleID, err)
	}

	wfID := maestro.TenantScopedScheduleID(
		tenantUUID.String(),
		tenantID,
		ocicompute.GetOnMaintenanceWorkflowID(scriptName, "on_maintenance_event_test", "maintenance-event-0"),
	)
	wfRun := env.TemporalService.GetClient().GetWorkflow(t.Context(), wfID, "")
	if err = wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get dynamic on maintenance workflow result: %v", err)
	}

	excludedWfID := maestro.TenantScopedScheduleID(
		tenantUUID.String(),
		tenantID,
		ocicompute.GetOnMaintenanceWorkflowID(scriptName, "on_maintenance_event_test", "maintenance-event-1"),
	)
	if _, err = env.TemporalService.GetClient().DescribeWorkflowExecution(t.Context(), excludedWfID, ""); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("expected workflow not found error for %s, got %v", excludedWfID, err)
	}
}

func TestOCICompute_DynamicOnMaintenanceTenantWorkflowIDs(t *testing.T) {
	t.Parallel()

	script := `
def test_on_maintenance(maintenance_event):
	"""This tests the on_maintenance entrypoint.

	Args:
		maintenance_event: ocicompute.MaintenanceEvent, the maintenance event.
	"""
	print("ID: %s" % maintenance_event.id)

wf = register_workflow(test_on_maintenance)
ocicompute.on_maintenance("on_maintenance_event_test", wf, category="MANDATORY")
`

	sim, err := ocicomputesim.NewOCIComputeSimulator(t)
	if err != nil {
		t.Fatalf("failed to create OCI compute simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ""),
		WithModuleConfig("signalstore", ""),
		WithSimulator("ocicompute", sim),
	)

	tenantAID := "dynamic-oci-maintenance-a"
	tenantAUUID := env.CreateTestTenant(tenantAID)
	tenantBID := "dynamic-oci-maintenance-b"
	tenantBUUID := env.CreateTestTenant(tenantBID)
	scriptName := "test_dynamic_oci_maintenance_tenant_workflow_ids.star"
	if err = env.AddScriptWithTenant(scriptName, script, tenantAUUID.String()); err != nil {
		t.Fatalf("failed to add script for tenant A: %v", err)
	}
	if err = env.AddScriptWithTenant(scriptName, script, tenantBUUID.String()); err != nil {
		t.Fatalf("failed to add script for tenant B: %v", err)
	}

	syncRes := TriggerBootstrapScheduleSync(t, env, moduleloader.SyncModuleSchedulesScheduleID)
	if len(syncRes.Errors) != 0 {
		t.Fatalf("dynamic module schedule sync returned errors: %v", syncRes.Errors)
	}

	baseScheduleID := fmt.Sprintf("schedule_%s/%s_poller", ocicompute.ModuleName, scriptrt.EntrypointTypeOnOCIMaintenance)
	scheduleAID := maestro.TenantScopedScheduleID(tenantAUUID.String(), tenantAID, baseScheduleID)
	scheduled := temporaltest.TriggerScheduledWorkflowRun(t, t.Context(), env.TemporalService.GetClient(), scheduleAID)
	if err = scheduled.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get scheduled workflow for %s: %v", scheduleAID, err)
	}
	wfAID := maestro.TenantScopedScheduleID(
		tenantAUUID.String(),
		tenantAID,
		ocicompute.GetOnMaintenanceWorkflowID(scriptName, "on_maintenance_event_test", "maintenance-event-0"),
	)
	wfRunA := env.TemporalService.GetClient().GetWorkflow(t.Context(), wfAID, "")
	if err = wfRunA.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get tenant A on maintenance workflow result: %v", err)
	}

	scheduleBID := maestro.TenantScopedScheduleID(tenantBUUID.String(), tenantBID, baseScheduleID)
	scheduled = temporaltest.TriggerScheduledWorkflowRun(t, t.Context(), env.TemporalService.GetClient(), scheduleBID)
	if err = scheduled.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get scheduled workflow for %s: %v", scheduleBID, err)
	}
	wfBID := maestro.TenantScopedScheduleID(
		tenantBUUID.String(),
		tenantBID,
		ocicompute.GetOnMaintenanceWorkflowID(scriptName, "on_maintenance_event_test", "maintenance-event-0"),
	)
	wfRunB := env.TemporalService.GetClient().GetWorkflow(t.Context(), wfBID, "")
	if err = wfRunB.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get tenant B on maintenance workflow result: %v", err)
	}
}

const ocisrCreateSubscribeAndCloseIncidentScript = `
def on_incident_event_fn(previous_state, current_state):
	"""This function is called when an incident event is received.

	Args:
		previous_state: ocisr.IncidentState, the previous state of the incident.
		current_state: ocisr.IncidentState, the current state of the incident.
	"""
	print("Previous lifecycle state: %s, lifecycle details: %s" % (previous_state.lifecycle_state, previous_state.lifecycle_details))
	print("Current lifecycle state: %s, lifecycle details: %s" % (current_state.lifecycle_state, current_state.lifecycle_details))

def test_file_and_close_incident(title, description, severity):
	"""test_file_and_close_incident files a Service Request with OCI and then closes it

	Args:
		title: string, title of the service request
		description: string, description of the service request
		severity: string, severity level of the service request

	Returns:
	    string: the key of the service request
	"""
	sr1 = ocisr.create_request(title, description, severity)
	sr1.subscribe_to_incident_events(on_incident_event_fn)

	# signal to test that the workflow is ready to receive incident events
	channel.send(sr1.key)

	# wait for test to signal that the poller has run
	print(channel.receive())

	sr1.close()
	return sr1.key

register_workflow(test_file_and_close_incident)
`

func TestOCISR_CreateSubscribeAndCloseIncident(t *testing.T) {
	t.Parallel()

	scriptName := "test_file_and_close_incident.star"

	sim, err := ocisrsim.NewOCIServiceRequestSimulator(t)
	if err != nil {
		t.Fatalf("failed to create OCI compute simulator: %v", err)
	}

	env := NewTestEnvironment(t,
		WithSimulator("ocisr", sim),
		WithModuleConfig("signalstore", ""),
	)

	// add channel module
	chTimeout := 30 * time.Second
	ch := make(chan string, 1)
	defer close(ch)
	if err = env.AddModule("channel", NewChannelModule(env.TemporalWorker, ch, chTimeout)); err != nil {
		t.Fatal(err)
	}

	if err = env.AddScript(scriptName, ocisrCreateSubscribeAndCloseIncidentScript); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	scheduleID := fmt.Sprintf("schedule_%s/%s_poller", ocisr.ModuleName, ocisr.SignalOciSrIncident)
	runOCISRCreateSubscribeAndCloseIncident(t, env, sim, ch, chTimeout, scriptName, scheduleID)
}

func TestOCISR_DynamicCreateSubscribeAndCloseIncident(t *testing.T) {
	t.Parallel()

	sim, err := ocisrsim.NewOCIServiceRequestSimulator(t)
	if err != nil {
		t.Fatalf("failed to create OCI service request simulator: %v", err)
	}

	chTimeout := 30 * time.Second
	ch := make(chan string, 1)
	defer close(ch)

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithAdditionalDynamicModuleSpec(dynamicChannelModuleSpec(ch, chTimeout)),
		WithSimulator("ocisr", sim),
		WithModuleConfig("channel", ""),
		WithModuleConfig("signalstore", ""),
	)

	tenantID := "dynamic-oci-sr"
	tenantUUID := env.CreateTestTenant(tenantID)
	scriptName := "test_dynamic_file_and_close_incident.star"
	if err = env.AddScriptWithTenant(scriptName, ocisrCreateSubscribeAndCloseIncidentScript, tenantUUID.String()); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	syncRes := TriggerBootstrapScheduleSync(t, env, moduleloader.SyncModuleSchedulesScheduleID)
	if len(syncRes.Errors) != 0 {
		t.Fatalf("dynamic module schedule sync returned errors: %v", syncRes.Errors)
	}

	scheduleID := fmt.Sprintf("%s:%s:schedule_%s/%s_poller", tenantID, tenantUUID.String(), ocisr.ModuleName, ocisr.SignalOciSrIncident)
	runOCISRCreateSubscribeAndCloseIncident(t, env, sim, ch, chTimeout, scriptName, scheduleID, WithTenantUUID(tenantUUID.String()))
}

func TestOCISR_DynamicCreateSubscribeAndCloseIncidentTenantRows(t *testing.T) {
	t.Parallel()

	sim, err := ocisrsim.NewOCIServiceRequestSimulator(t)
	if err != nil {
		t.Fatalf("failed to create OCI service request simulator: %v", err)
	}

	chTimeout := 30 * time.Second
	ch := make(chan string, 1)
	defer close(ch)

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithAdditionalDynamicModuleSpec(dynamicChannelModuleSpec(ch, chTimeout)),
		WithSimulator("ocisr", sim),
		WithModuleConfig("channel", ""),
		WithModuleConfig("signalstore", ""),
	)

	tenantAID := "dynamic-oci-sr-tenant-a"
	tenantAUUID := env.CreateTestTenant(tenantAID)
	tenantBID := "dynamic-oci-sr-tenant-b"
	tenantBUUID := env.CreateTestTenant(tenantBID)
	scriptName := "test_dynamic_file_and_close_incident_tenant_rows.star"
	if err = env.AddScriptWithTenant(scriptName, ocisrCreateSubscribeAndCloseIncidentScript, tenantAUUID.String()); err != nil {
		t.Fatalf("failed to add script for tenant A: %v", err)
	}
	if err = env.AddScriptWithTenant(scriptName, ocisrCreateSubscribeAndCloseIncidentScript, tenantBUUID.String()); err != nil {
		t.Fatalf("failed to add script for tenant B: %v", err)
	}

	syncRes := TriggerBootstrapScheduleSync(t, env, moduleloader.SyncModuleSchedulesScheduleID)
	if len(syncRes.Errors) != 0 {
		t.Fatalf("dynamic module schedule sync returned errors: %v", syncRes.Errors)
	}

	scheduleAID := fmt.Sprintf("%s:%s:schedule_%s/%s_poller", tenantAID, tenantAUUID.String(), ocisr.ModuleName, ocisr.SignalOciSrIncident)
	keyA := runOCISRCreateSubscribeAndCloseIncident(t, env, sim, ch, chTimeout, scriptName, scheduleAID, WithTenantUUID(tenantAUUID.String()))
	assertOCISRRowTenantUUID(t, env, keyA, tenantAUUID)

	scheduleBID := fmt.Sprintf("%s:%s:schedule_%s/%s_poller", tenantBID, tenantBUUID.String(), ocisr.ModuleName, ocisr.SignalOciSrIncident)
	keyB := runOCISRCreateSubscribeAndCloseIncident(t, env, sim, ch, chTimeout, scriptName, scheduleBID, WithTenantUUID(tenantBUUID.String()))
	assertOCISRRowTenantUUID(t, env, keyB, tenantBUUID)
}

func runOCISRCreateSubscribeAndCloseIncident(
	t *testing.T,
	env *TestEnvironment,
	sim *ocisrsim.OCIServiceRequestSimulator,
	ch chan string,
	chTimeout time.Duration,
	scriptName, scheduleID string,
	opts ...RunWorkflowOption,
) string {
	t.Helper()

	wfRun := env.RunWorkflow(scriptName, "test_file_and_close_incident", map[string]any{
		"title":       "test title",
		"description": "test description",
		"severity":    "MEDIUM",
	}, opts...)

	var key string
	select {
	case key = <-ch:
		t.Logf("received incident key from workflow: %s", key)
	case <-time.After(chTimeout):
		t.Fatalf("timeout waiting for incident key from workflow")
	}

	if err := sim.UpdateIncident(key, cims.LifecycleStateActive, cims.LifecycleDetailsPendingWithOracle); err != nil {
		t.Fatalf("failed to update incident in sim: %v", err)
	}

	if err := temporaltest.TriggerScheduledWorkflowRun(t, t.Context(), env.TemporalService.GetClient(), scheduleID).Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to trigger OCI SR poller: %v", err)
	}
	ch <- "poller ran successfully"

	if err := wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get workflow result: %v", err)
	}

	var incidentKey string
	if err := env.QueryWorkflow(wfRun.GetID(), wfRun.GetRunID(), "test_file_and_close_incident", &incidentKey); err != nil {
		t.Fatalf("failed to query workflow: %v", err)
	}
	if incidentKey == "" {
		t.Fatalf("incident key should not be empty but it is")
	}

	incident, err := sim.GetIncident(incidentKey)
	if err != nil {
		t.Fatalf("failed to get incident from sim: %v", err)
	}
	if incident.Ticket.LifecycleDetails != cims.LifecycleDetailsCloseRequested {
		t.Fatalf("expected incident to be in close requested state but it's in %s", incident.Ticket.LifecycleDetails)
	}

	return incidentKey
}

func assertOCISRRowTenantUUID(t *testing.T, env *TestEnvironment, srKey string, tenantUUID uuid.UUID) {
	t.Helper()

	var got uuid.UUID
	err := env.Pool.QueryRow(t.Context(), `
		SELECT tenant_uuid
		FROM oci_sr
		WHERE tenant_uuid = @tenant_uuid AND sr_key = @sr_key
	`, pgx.NamedArgs{
		"tenant_uuid": tenantUUID,
		"sr_key":      srKey,
	}).Scan(&got)
	if err != nil {
		t.Fatalf("failed to query oci_sr tenant row for %s: %v", srKey, err)
	}
	if got != tenantUUID {
		t.Fatalf("oci_sr tenant_uuid = %s, want %s", got, tenantUUID)
	}
}

func TestOCIObjectStorage_DynamicTenantConfigIsolation(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("ociobjectstorage", `
user_ocid = "user"
tenancy_ocid = "tenancy"
region = "us-ashburn-1"
fingerprint = "fingerprint"
namespace = "namespace"
`),
	)

	keyDir := t.TempDir()
	tenantAKeyPath := filepath.Join(keyDir, "tenant-a.pem")
	tenantBKeyPath := filepath.Join(keyDir, "tenant-b.pem")
	tenantAUUID := uuid.New()
	tenantBUUID := uuid.New()

	RegisterTestTenantWithConfig(t, env, tenantAUUID, "ociobjectstorage-tenant-a", fmt.Sprintf(`
[modules.ociobjectstorage]
private_key_file_path = %q
`, tenantAKeyPath))
	RegisterTestTenantWithConfig(t, env, tenantBUUID, "ociobjectstorage-tenant-b", fmt.Sprintf(`
[modules.ociobjectstorage]
private_key_file_path = %q
`, tenantBKeyPath))

	scriptName := "test_dynamic_ociobjectstorage_tenant_config.star"
	script := `
def test_create_preauthenticated_request_url():
    ociobjectstorage.create_preauthenticated_request_url(
        "tenant-par",
        "maestro-bucket",
        "tenant/path",
        "AnyObjectRead",
    )

register_workflow(test_create_preauthenticated_request_url)
`
	if err := env.AddScriptWithTenant(scriptName, script, tenantAUUID.String()); err != nil {
		t.Fatalf("failed to add script for tenant A: %v", err)
	}
	if err := env.AddScriptWithTenant(scriptName, script, tenantBUUID.String()); err != nil {
		t.Fatalf("failed to add script for tenant B: %v", err)
	}

	runA := env.RunWorkflow(scriptName, "test_create_preauthenticated_request_url", nil, WithTenantUUID(tenantAUUID.String()))
	errA := runA.Get(t.Context(), nil)
	runB := env.RunWorkflow(scriptName, "test_create_preauthenticated_request_url", nil, WithTenantUUID(tenantBUUID.String()))
	errB := runB.Get(t.Context(), nil)

	assertTenantKeyPath := func(tenantName string, err error, wantPath, otherPath string) {
		t.Helper()
		if err == nil {
			t.Fatalf("expected %s workflow to fail on missing tenant-specific private key", tenantName)
		}
		errText := err.Error()
		if !strings.Contains(errText, wantPath) {
			t.Fatalf("%s error %q does not contain key path %q", tenantName, errText, wantPath)
		}
		if strings.Contains(errText, otherPath) {
			t.Fatalf("%s error %q contains other tenant key path %q", tenantName, errText, otherPath)
		}
	}

	assertTenantKeyPath("tenant A", errA, tenantAKeyPath, tenantBKeyPath)
	assertTenantKeyPath("tenant B", errB, tenantBKeyPath, tenantAKeyPath)
}

func TestOCICompute_ListGpuMemoryFabrics(t *testing.T) {
	t.Parallel()

	script := `
def test_list_gpu_memory_fabrics():
	"""This tests listing GPU memory fabrics across two compartments with two fabrics each."""
	fabrics = ocicompute.list_gpu_memory_fabrics()
	if len(fabrics) != 4:
		fail("expected 4 fabrics, got %d" % len(fabrics))

	fabric_ids = [f.fabric_id for f in fabrics]
	expected_ids = ["gmf-c1-1", "gmf-c1-2", "gmf-c2-1", "gmf-c2-2"]
	for expected in expected_ids:
		if expected not in fabric_ids:
			fail("expected fabric %s not found in %s" % (expected, fabric_ids))

	for fabric in fabrics:
		if fabric.lifecycle_state == "":
			fail("expected lifecycle_state to be set for %s" % fabric.fabric_id)
		if fabric.fabric_health == "":
			fail("expected fabric_health to be set for %s" % fabric.fabric_id)

register_workflow(test_list_gpu_memory_fabrics)
`

	scriptName := "test_list_gpu_memory_fabrics.star"

	sim, err := ocicomputesim.NewOCIComputeSimulator(t)
	if err != nil {
		t.Fatalf("failed to create OCI compute simulator: %v", err)
	}

	compartment1 := "ocid1.compartment.c1"
	compartment2 := "ocid1.compartment.c2"

	sim.AddGpuMemoryFabric(&core.ComputeGpuMemoryFabric{
		Id: common.String("gmf-c1-1"), CompartmentId: common.String(compartment1),
		LifecycleState: core.ComputeGpuMemoryFabricLifecycleStateAvailable,
		FabricHealth:   core.ComputeGpuMemoryFabricFabricHealthHealthy,
	})
	sim.AddGpuMemoryFabric(&core.ComputeGpuMemoryFabric{
		Id: common.String("gmf-c1-2"), CompartmentId: common.String(compartment1),
		LifecycleState: core.ComputeGpuMemoryFabricLifecycleStateOccupied,
		FabricHealth:   core.ComputeGpuMemoryFabricFabricHealthHealthy,
	})
	sim.AddGpuMemoryFabric(&core.ComputeGpuMemoryFabric{
		Id: common.String("gmf-c2-1"), CompartmentId: common.String(compartment2),
		LifecycleState: core.ComputeGpuMemoryFabricLifecycleStateDegraded,
		FabricHealth:   core.ComputeGpuMemoryFabricFabricHealthUnhealthy,
	})
	sim.AddGpuMemoryFabric(&core.ComputeGpuMemoryFabric{
		Id: common.String("gmf-c2-2"), CompartmentId: common.String(compartment2),
		LifecycleState: core.ComputeGpuMemoryFabricLifecycleStateAvailable,
		FabricHealth:   core.ComputeGpuMemoryFabricFabricHealthHealthy,
	})

	// Replace default compartment with our two test compartments
	sim.SetCompartmentOCIDs([]string{compartment1, compartment2})

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithModuleConfig("signalstore", ""),
		WithSimulator("ocicompute", sim),
	)

	wfRun := env.RunWorkflow(scriptName, "test_list_gpu_memory_fabrics", map[string]any{})
	if err = wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow did not complete successfully: %v", err)
	}
}

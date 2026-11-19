// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"fmt"
	"strings"
	"testing"

	"cloud.google.com/go/compute/apiv1/computepb"
	"github.com/neilotoole/slogt"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/bcmsim"
	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/gcpsim"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
)

func TestGCP_ResetInstance(t *testing.T) {
	t.Parallel()

	log := slogt.New(t)

	sim := gcpsim.NewGCPSimulator(log, []*gcpsim.GCPSimulatorInstance{
		gcpsim.NewGCPSimulatorInstance("test-instance", "n1-standard-1", []computepb.Instance_Status{
			computepb.Instance_RUNNING,
		}, nil),
	})
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithSimulator("gcp", sim),
		WithModuleConfig("testing", ``),
		WithScript("gcp_test_reset_instance.star", `
def test_gcp_operations():
	"""Test both describe and reset operations on a GCP instance"""
	instance_name = "test-instance"

	# Test describe operation
	instance = gcp.describe_instance(instance_name)
	testing.assert("test-instance", instance.name)
	testing.assert("RUNNING", instance.status)

	# Test reset operation
	gcp.reset_instance(instance_name)

	# Verify instance is still running after reset, pass zone as optional arg
	instance_after = gcp.describe_instance(instance_name, zone="test-zone")
	testing.assert("RUNNING", instance_after.status)
	testing.assert("test-instance", instance_after.name)

register_workflow(test_gcp_operations)`),
	)

	// Run the workflow
	workflowRun := env.RunWorkflow("gcp_test_reset_instance.star", "test_gcp_operations", nil)
	err := workflowRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatalf("Failed to get workflow result: %v", err)
	}
}

func TestGCP_DynamicModuleDescribeInstance(t *testing.T) {
	t.Parallel()

	log := slogt.New(t)

	sim := gcpsim.NewGCPSimulator(log, []*gcpsim.GCPSimulatorInstance{
		gcpsim.NewGCPSimulatorInstance("test-instance", "n1-standard-1", []computepb.Instance_Status{
			computepb.Instance_RUNNING,
		}, nil),
	})
	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithSimulator("gcp", sim),
		WithModuleConfig("testing", ``),
	)

	tenantUUID := env.CreateTestTenant("gcp-dynamic-test").String()
	const scriptName = "gcp_dynamic_describe_instance.star"
	if err := env.AddScriptWithTenant(scriptName, `
def test_dynamic_gcp_describe_instance():
	instance = gcp.describe_instance("test-instance")
	testing.assert("test-instance", instance.name)
	testing.assert("RUNNING", instance.status)

register_workflow(test_dynamic_gcp_describe_instance)
`, tenantUUID); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	workflowRun := env.RunWorkflow(scriptName, "test_dynamic_gcp_describe_instance", nil, WithTenantUUID(tenantUUID))
	if err := workflowRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

func TestGCP_WaitUntilRunning(t *testing.T) {
	t.Parallel()

	log := slogt.New(t)

	sim := gcpsim.NewGCPSimulator(log, []*gcpsim.GCPSimulatorInstance{
		gcpsim.NewGCPSimulatorInstance("test-instance", "n1-standard-1", []computepb.Instance_Status{
			computepb.Instance_RUNNING,
		}, nil),
	})
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithSimulator("gcp", sim),
		WithModuleConfig("testing", ``),
		WithScript("gcp_test_instance_not_found.star", `
def test_gcp_operations():
	"""Test waiting for an instance"""

	# case 1: instance not found
	instance_name = "not-found"
	result = gcp.wait_until_instance_running(instance_name, fail_on_missing = True, maestro={"use_result": True})
	testing.assert(True, result.is_err())
	testing.assert(True, "INSTANCE_NOT_FOUND" in result.error)

	# case 2: instance found
	instance_name = "test-instance"
	result = gcp.wait_until_instance_running(instance_name, maestro={"use_result": True})
	testing.assert(True, result.is_ok())
register_workflow(test_gcp_operations)
	`),
	)

	// Run the workflow
	workflowRun := env.RunWorkflow("gcp_test_instance_not_found.star", "test_gcp_operations", nil)
	err := workflowRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatalf("Failed to get workflow result: %v", err)
	}
}

func TestGCP_RepairFaultyHost(t *testing.T) {
	t.Parallel()

	log := slogt.New(t)

	sim := gcpsim.NewGCPSimulator(log, []*gcpsim.GCPSimulatorInstance{
		gcpsim.NewGCPSimulatorInstance("test-instance", "n1-standard-1", []computepb.Instance_Status{
			computepb.Instance_RUNNING,
			computepb.Instance_RUNNING,
			computepb.Instance_REPAIRING,
			computepb.Instance_REPAIRING,
			computepb.Instance_RUNNING,
		}, nil),
	})
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithSimulator("gcp", sim),
		WithModuleConfig("testing", ``),
		WithScript("gcp_test.star", `
def test_gcp_operations():
	"""Test both describe and reset operations on a GCP instance"""
	instance_name = "test-instance"

	# Test describe operation
	instance = gcp.describe_instance(instance_name)
	testing.assert("test-instance", instance.name)
	testing.assert("RUNNING", instance.status)

	# Test report host as faulty operation
	gcp.repair_faulty_host(
		instance_name,
		gcp.FAULTY_BEHAVIOR_BEHAVIOR_UNSPECIFIED,
		"lots of issues here",
	)

	# Verify instance is still running after reset, pass zone as optional arg
	instance_after = gcp.describe_instance(instance_name, zone="test-zone")
	testing.assert("RUNNING", instance_after.status)
	testing.assert("test-instance", instance_after.name)

register_workflow(test_gcp_operations)`),
	)

	// Run the workflow
	workflowRun := env.RunWorkflow("gcp_test.star", "test_gcp_operations", nil)
	err := workflowRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatalf("Failed to get workflow result: %v", err)
	}
}

func TestGCP_RepairFaultyHostWithMultipleReasons(t *testing.T) {
	t.Parallel()

	log := slogt.New(t)
	sim := gcpsim.NewGCPSimulator(log, []*gcpsim.GCPSimulatorInstance{
		gcpsim.NewGCPSimulatorInstance("test-instance", "n1-standard-1", []computepb.Instance_Status{
			computepb.Instance_RUNNING,
			computepb.Instance_RUNNING,
			computepb.Instance_REPAIRING,
			computepb.Instance_REPAIRING,
			computepb.Instance_RUNNING,
		}, nil),
	})
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithSimulator("gcp", sim),
		WithModuleConfig("testing", ``),
		WithScript("gcp_test_multiple_reasons.star", `
def test_gcp_multiple_reasons():
	result = gcp.repair_faulty_host_with_reasons(
		"test-instance",
		[
			{
				"behavior": gcp.FAULTY_BEHAVIOR_UNRECOVERABLE_GPU_ERROR,
				"description": "log_path:gs://test-bucket/provider-repair/run/node/first/report.log.gz\nsignature: first",
			},
			{
				"behavior": gcp.FAULTY_BEHAVIOR_PERFORMANCE,
				"description": "log_path:gs://test-bucket/provider-repair/run/node/second/report.log.gz\nsignature: second",
			},
		],
	)
	testing.assert(True, result.submitted)
	testing.assert(True, result.operation_name.startswith("operation-"))
	testing.assert(True, len(result.request_id) > 0)

register_workflow(test_gcp_multiple_reasons)`),
	)

	workflowRun := env.RunWorkflow("gcp_test_multiple_reasons.star", "test_gcp_multiple_reasons", nil)
	if err := workflowRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get workflow result: %v", err)
	}

	request, requestID := sim.LastReportHostAsFaultyRequest()
	if requestID == "" {
		t.Fatal("report-host-as-faulty request ID is empty")
	}
	if request == nil || len(request.GetFaultReasons()) != 2 {
		t.Fatalf("fault reasons = %#v, want 2", request.GetFaultReasons())
	}
	if got := strings.Split(request.GetFaultReasons()[0].GetDescription(), "\n")[0]; got != "log_path:gs://test-bucket/provider-repair/run/node/first/report.log.gz" {
		t.Errorf("first description line = %q", got)
	}
	if got := strings.Split(request.GetFaultReasons()[1].GetDescription(), "\n")[0]; got != "log_path:gs://test-bucket/provider-repair/run/node/second/report.log.gz" {
		t.Errorf("second description line = %q", got)
	}
}

func TestGCP_RepairFaultyHost_HostAlreadyRepairing(t *testing.T) {
	t.Parallel()

	log := slogt.New(t)

	sim := gcpsim.NewGCPSimulator(log, []*gcpsim.GCPSimulatorInstance{
		gcpsim.NewGCPSimulatorInstance("test-instance", "n1-standard-1", []computepb.Instance_Status{
			computepb.Instance_REPAIRING,
			computepb.Instance_REPAIRING,
			computepb.Instance_REPAIRING,
			computepb.Instance_RUNNING,
		}, nil),
	})
	scriptName := "gcp_test_repair_faulty_host_host_already_repairing.star"
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithSimulator("gcp", sim),
		WithModuleConfig("testing", ``),
		WithScript(scriptName, `
def test_gcp_operations():
	"""Test both describe and reset operations on a GCP instance"""
	instance_name = "test-instance"

	# Test describe operation
	instance = gcp.describe_instance(instance_name)
	testing.assert("test-instance", instance.name)
	testing.assert("REPAIRING", instance.status)

	# Test report host as faulty operation
	gcp.repair_faulty_host(
		instance_name,
		gcp.FAULTY_BEHAVIOR_BEHAVIOR_UNSPECIFIED,
		"lots of issues here",
	)

	# Verify instance is still running after reset, pass zone as optional arg
	instance_after = gcp.describe_instance(instance_name, zone="test-zone")
	testing.assert("RUNNING", instance_after.status)
	testing.assert("test-instance", instance_after.name)

register_workflow(test_gcp_operations)`),
	)

	// Run the workflow
	workflowRun := env.RunWorkflow(scriptName, "test_gcp_operations", nil)
	err := workflowRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatalf("Failed to get workflow result: %v", err)
	}
}

func TestGCP_SubBlockOperations(t *testing.T) {
	t.Parallel()

	log := slogt.New(t)

	sim := gcpsim.NewGCPSimulator(log, nil)
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithSimulator("gcp", sim),
		WithModuleConfig("testing", ``),
		WithScript("gcp_test_subblock_operations.star", `
def test_gcp_subblock_operations():
	"""Test describe_subblock and perform_maintenance_on_domain"""
	subblock = gcp.describe_subblock(
		"reservation-1",
		"subblock-0001",
		"block-0001",
		reservation_project = "test-project",
		zone = "test-zone",
	)
	testing.assert("subblock-0001", subblock.name)
	testing.assert(18, subblock.count)
	testing.assert(18, subblock.in_use_count)
	testing.assert(18, subblock.in_use_host_count)
	testing.assert(-1, subblock.available)
	testing.assert(1, subblock.degraded_host_count)
	testing.assert(0, subblock.degraded_infra_count)
	testing.assert("DEGRADED", subblock.health_status)
	testing.assert(17, subblock.healthy_host_count)
	testing.assert(1, subblock.healthy_infra_count)
	testing.assert(1, subblock.instance_maintenance_ongoing_count)
	testing.assert(0, subblock.instance_maintenance_pending_count)
	testing.assert(1, subblock.maintenance_ongoing_count)
	testing.assert(0, subblock.maintenance_pending_count)
	testing.assert(0, subblock.subblock_infra_maintenance_ongoing_count)
	testing.assert(0, subblock.subblock_infra_maintenance_pending_count)

	maintenance_event = gcp.get_subblock_maintenance_event(
		"reservation-1",
		"subblock-0001",
		"block-0001",
		reservation_project = "test-project",
		zone = "test-zone",
	)
	testing.assert("SCHEDULED", maintenance_event.type)
	testing.assert(False, maintenance_event.can_reschedule)
	testing.assert("ONGOING", maintenance_event.maintenance_status)
	testing.assert("2025-11-11T08:00:00Z", maintenance_event.latest_window_start_time)
	testing.assert("2025-11-11T12:00:00Z", maintenance_event.window_end_time)
	testing.assert("2025-11-11T10:00:00Z", maintenance_event.window_start_time)

	gcp.perform_maintenance_on_domain(
		"reservation-1",
		"subblock-0001",
		"block-0001",
		reservation_project = "test-project",
		zone = "test-zone",
	)

register_workflow(test_gcp_subblock_operations)`),
	)

	workflowRun := env.RunWorkflow("gcp_test_subblock_operations.star", "test_gcp_subblock_operations", nil)
	err := workflowRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatalf("Failed to get workflow result: %v", err)
	}
}

func TestGCP_PerformMaintenance(t *testing.T) {
	t.Parallel()

	log := slogt.New(t)

	sim := gcpsim.NewGCPSimulator(log, []*gcpsim.GCPSimulatorInstance{
		gcpsim.NewGCPSimulatorInstance("test-instance", "n1-standard-1", []computepb.Instance_Status{
			computepb.Instance_RUNNING,
		}, []*computepb.UpcomingMaintenance{
			{
				MaintenanceStatus: proto.String(computepb.UpcomingMaintenance_PENDING.String()),
				Type:              proto.String(computepb.UpcomingMaintenance_UNSCHEDULED.String()),
			},
			{
				MaintenanceStatus: proto.String(computepb.UpcomingMaintenance_PENDING.String()),
				Type:              proto.String(computepb.UpcomingMaintenance_UNSCHEDULED.String()),
			},
			{
				MaintenanceStatus: proto.String(computepb.UpcomingMaintenance_ONGOING.String()),
				Type:              proto.String(computepb.UpcomingMaintenance_UNSCHEDULED.String()),
			},
			{
				MaintenanceStatus: proto.String(computepb.UpcomingMaintenance_ONGOING.String()),
				Type:              proto.String(computepb.UpcomingMaintenance_UNSCHEDULED.String()),
			},
			nil,
			nil,
		}),
	})

	script := `
def test_perform_maintenance():
	"""Test the perform_maintenance_on_instance function"""
	instance_name = "test-instance"

	# Test describe operation
	maintenance_event = gcp.get_instance_maintenance_event(instance_name)
	testing.assert("UNSCHEDULED", maintenance_event.type)
	testing.assert("PENDING", maintenance_event.maintenance_status)

	# Test perform maintenance operation
	gcp.perform_maintenance_on_instance(instance_name)

	# Verify no maintenance event after maintenance, pass zone as optional arg
	maintenance_event_after = gcp.get_instance_maintenance_event(instance_name)
	testing.assert(None, maintenance_event_after)

register_workflow(test_perform_maintenance)
`

	scriptName := "test_perform_maintenance.star"

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithModuleConfig("testing", ""),
		WithSimulator("gcp", sim),
	)

	// Run the workflow
	workflowRun := env.RunWorkflow(scriptName, "test_perform_maintenance", nil)
	err := workflowRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatalf("Failed to get workflow result: %v", err)
	}
}

func TestGCP_OnMaintenanceEvent(t *testing.T) {
	t.Parallel()

	script := `
def test_on_maintenance_event(instance, maintenance_event):
	"""This tests the on_maintenance_event entrypoint.

	Args:
		instance: gcp.Instance, the instance with pending maintenance.
		maintenance_event: gcp.MaintenanceEvent, the maintenance event details.
	"""
	print("Instance ID: %s" % instance.id)
	print("Instance Name: %s" % instance.name)
	print("Instance Status: %s" % instance.status)
	print("Instance Zone: %s" % instance.zone)
	print("Machine Type: %s" % instance.machine_type)

	print("Maintenance Event Type: %s" % maintenance_event.type)
	print("Can Reschedule: %s" % maintenance_event.can_reschedule)
	print("Maintenance Event Status: %s" % maintenance_event.maintenance_status)
	print("Latest Window Start Time: %s" % maintenance_event.latest_window_start_time)
	print("Window End Time: %s" % maintenance_event.window_end_time)
	print("Window Start Time: %s" % maintenance_event.window_start_time)

wf = register_workflow(test_on_maintenance_event)
gcp.on_maintenance_event("on_maintenance_event_test", wf, "machineType=A4X")
`

	scriptName := "test_on_maintenance_event.star"

	log := slogt.New(t)
	sim := gcpsim.NewGCPSimulator(log, []*gcpsim.GCPSimulatorInstance{})

	env := NewTestEnvironment(t,
		WithScript(scriptName, script),
		WithModuleConfig("signalstore", ""),
		WithSimulator("gcp", sim),
	)

	// trigger maintenance event poller schedule
	scheduleID := fmt.Sprintf("schedule_%s/%s_poller", "gcp", scriptrt.EntrypointTypeOnGCPMaintenance)
	scheduled := temporaltest.TriggerScheduledWorkflowRun(t, t.Context(), env.TemporalService.GetClient(), scheduleID)
	if err := scheduled.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get scheduled workflow for %s: %v", scheduleID, err)
	}

	// check the launched workflow for the maintenance instance
	wfID := "gcp-maintenance-on_maintenance_event_test-maintenance-instance"
	wfRun := env.TemporalService.GetClient().GetWorkflow(t.Context(), wfID, "")
	if err := wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get on maintenance workflow result: %v", err)
	}
	RequireKeywordSearchAttributes(t, DescribeWorkflowExecution(t, env, wfRun), map[string]string{
		"Hostname": "maintenance-instance",
	})

	// verify that no workflow was launched for the regular instance (test-instance)
	// since it doesn't have pending maintenance
	regularWfID := "gcp-maintenance-on_maintenance_event_test-test-instance"
	regularWfRun := env.TemporalService.GetClient().GetWorkflow(t.Context(), regularWfID, "")
	if err := regularWfRun.Get(t.Context(), nil); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("expected workflow not found error for %s, got %v", regularWfID, err)
	}

	// verify that no workflow was launched for the other maintenance instance
	// since it has pending maintenance but wrong machine type (n1-standard-4 instead of A4X)
	otherMaintenanceWfID := "gcp-maintenance-on_maintenance_event_test-other-maintenance-instance"
	otherMaintenanceWfRun := env.TemporalService.GetClient().GetWorkflow(t.Context(), otherMaintenanceWfID, "")
	if err := otherMaintenanceWfRun.Get(t.Context(), nil); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("expected workflow not found error for %s, got %v", otherMaintenanceWfID, err)
	}

	// trigger the poller schedule again to verify workflow can be triggered again after exiting - we only want one concurrent
	// exeuction per node, but after that exits, we shouldn't block future maintenance
	scheduled = temporaltest.TriggerScheduledWorkflowRun(t, t.Context(), env.TemporalService.GetClient(), scheduleID)
	if err := scheduled.Get(t.Context(), nil); err != nil {
		t.Fatalf("failed to get scheduled workflow for %s: %v", scheduleID, err)
	}

	// check that the workflow was launched again (should have exactly 2 executions)
	executions, err := env.TemporalService.GetClient().ListWorkflow(t.Context(), &workflowservice.ListWorkflowExecutionsRequest{
		Query: fmt.Sprintf("WorkflowId = '%s'", wfID),
	})
	if err != nil {
		t.Fatalf("failed to list workflow executions: %v", err)
	}
	if len(executions.Executions) != 2 {
		t.Fatalf("expected 2 workflow execution, got %d", len(executions.Executions))
	}
}

func TestGCP_ListReservationSubBlocks(t *testing.T) {
	t.Parallel()

	log := slogt.New(t)

	sim := gcpsim.NewGCPSimulator(log, []*gcpsim.GCPSimulatorInstance{})

	sim.AddReservation("test-project", "test-zone", &computepb.Reservation{
		Name: proto.String("reservation-1"),
	})
	sim.AddReservation("test-project", "test-zone", &computepb.Reservation{
		Name: proto.String("reservation-2"),
	})

	sim.AddBlock("test-project", "test-zone", "reservation-1", &computepb.ReservationBlock{
		Name: proto.String("block-0001"),
	})
	sim.AddBlock("test-project", "test-zone", "reservation-2", &computepb.ReservationBlock{
		Name: proto.String("block-0002"),
	})

	sim.AddSubBlock("test-project", "test-zone", "reservation-1", "block-0001", "subblock-0001", &computepb.ReservationSubBlock{
		Name:       proto.String("subblock-0001"),
		Count:      proto.Int32(18),
		InUseCount: proto.Int32(16),
		HealthInfo: &computepb.ReservationSubBlockHealthInfo{
			HealthStatus: proto.String("HEALTHY"),
		},
		ReservationSubBlockMaintenance: &computepb.GroupMaintenanceInfo{
			SchedulingType: proto.String("GROUPED"),
		},
	})
	sim.AddSubBlock("test-project", "test-zone", "reservation-1", "block-0001", "subblock-0002", &computepb.ReservationSubBlock{
		Name:       proto.String("subblock-0002"),
		Count:      proto.Int32(18),
		InUseCount: proto.Int32(18),
		HealthInfo: &computepb.ReservationSubBlockHealthInfo{
			HealthStatus: proto.String("DEGRADED"),
		},
		ReservationSubBlockMaintenance: &computepb.GroupMaintenanceInfo{
			SchedulingType: proto.String("GROUPED"),
		},
	})
	sim.AddSubBlock("test-project", "test-zone", "reservation-2", "block-0002", "subblock-0003", &computepb.ReservationSubBlock{
		Name:       proto.String("subblock-0003"),
		Count:      proto.Int32(9),
		InUseCount: proto.Int32(0),
		HealthInfo: &computepb.ReservationSubBlockHealthInfo{
			HealthStatus: proto.String("HEALTHY"),
		},
		ReservationSubBlockMaintenance: &computepb.GroupMaintenanceInfo{
			SchedulingType: proto.String("UNSCHEDULED"),
		},
	})

	// Add a reservation in the owner project (different from the configured test-project)
	sim.AddReservation("owner-project", "test-zone", &computepb.Reservation{
		Name: proto.String("reservation-3"),
	})
	sim.AddBlock("owner-project", "test-zone", "reservation-3", &computepb.ReservationBlock{
		Name: proto.String("block-0003"),
	})
	sim.AddSubBlock("owner-project", "test-zone", "reservation-3", "block-0003", "subblock-0004", &computepb.ReservationSubBlock{
		Name:       proto.String("subblock-0004"),
		Count:      proto.Int32(8),
		InUseCount: proto.Int32(4),
		HealthInfo: &computepb.ReservationSubBlockHealthInfo{
			HealthStatus: proto.String("HEALTHY"),
		},
		ReservationSubBlockMaintenance: &computepb.GroupMaintenanceInfo{
			SchedulingType: proto.String("GROUPED"),
		},
	})

	scriptName := "gcp_test_list_reservation_subblocks.star"
	env := NewTestEnvironment(t,
		WithMockDB(),
		WithSimulator("gcp", sim),
		WithModuleConfig("testing", ``),
		WithScript(scriptName, `
def test_list_reservation_subblocks():
	"""Test list_reservation_subblocks returns all sub-blocks for the configured project"""
	details = gcp.list_reservation_subblocks(project="test-project")
	testing.assert(3, len(details))

	# Build a lookup by subblock name for order-independent assertions
	by_name = {}
	for d in details:
		by_name[d.name] = d

	sb1 = by_name["subblock-0001"]
	testing.assert("reservation-1", sb1.reservation)
	testing.assert("block-0001", sb1.block)
	testing.assert(18, sb1.count)
	testing.assert(16, sb1.in_use_count)
	testing.assert("HEALTHY", sb1.health_status)

	sb2 = by_name["subblock-0002"]
	testing.assert("reservation-1", sb2.reservation)
	testing.assert("block-0001", sb2.block)
	testing.assert(18, sb2.count)
	testing.assert(18, sb2.in_use_count)
	testing.assert("DEGRADED", sb2.health_status)

	sb3 = by_name["subblock-0003"]
	testing.assert("reservation-2", sb3.reservation)
	testing.assert("block-0002", sb3.block)
	testing.assert(9, sb3.count)
	testing.assert(0, sb3.in_use_count)
	testing.assert("HEALTHY", sb3.health_status)

def test_list_reservation_subblocks_owner_project():
	"""Test list_reservation_subblocks with an explicit owner project"""
	details = gcp.list_reservation_subblocks(project="owner-project")
	testing.assert(1, len(details))

	sb = details[0]
	testing.assert("subblock-0004", sb.name)
	testing.assert("reservation-3", sb.reservation)
	testing.assert("block-0003", sb.block)
	testing.assert(8, sb.count)
	testing.assert(4, sb.in_use_count)
	testing.assert("HEALTHY", sb.health_status)

register_workflow(test_list_reservation_subblocks)
register_workflow(test_list_reservation_subblocks_owner_project)`),
	)

	workflowRun := env.RunWorkflow(scriptName, "test_list_reservation_subblocks", nil)
	err := workflowRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatalf("Failed to get workflow result: %v", err)
	}

	workflowRun = env.RunWorkflow(scriptName, "test_list_reservation_subblocks_owner_project", nil)
	err = workflowRun.Get(t.Context(), nil)
	if err != nil {
		t.Fatalf("Failed to get workflow result for owner project test: %v", err)
	}
}

func TestGCP_ListOrphanInstances(t *testing.T) {
	t.Parallel()

	log := slogt.New(t)

	// Three GCP instances; IDs are assigned 1, 2, 3 in order by the simulator.
	gcpSim := gcpsim.NewGCPSimulator(log, []*gcpsim.GCPSimulatorInstance{
		gcpsim.NewGCPSimulatorInstance("instance-known-1", "A4X", []computepb.Instance_Status{computepb.Instance_RUNNING}, nil),
		gcpsim.NewGCPSimulatorInstance("instance-known-2", "A4X", []computepb.Instance_Status{computepb.Instance_RUNNING}, nil),
		gcpsim.NewGCPSimulatorInstance("instance-orphan", "A4X", []computepb.Instance_Status{computepb.Instance_RUNNING}, nil),
	})

	bcmSim, err := bcmsim.NewBCMSimulator(t, "primary")
	if err != nil {
		t.Fatalf("failed to create BCM simulator: %v", err)
	}

	// Point BCM nodes at the first two GCP instances so "instance-orphan" (id=3) is unrecognised.
	// GCP simulator assigns IDs 1, 2, 3 in order of the instances slice above.
	const gcpSelfLinkFmt = "projects/test-project/zones/test-zone/instances/%d"
	if err := bcmSim.UpdateInstanceID("node0000", fmt.Sprintf(gcpSelfLinkFmt, 1)); err != nil {
		t.Fatalf("failed to update instance ID: %v", err)
	}
	if err := bcmSim.UpdateInstanceID("node0001", fmt.Sprintf(gcpSelfLinkFmt, 2)); err != nil {
		t.Fatalf("failed to update instance ID: %v", err)
	}

	scriptName := "test_list_orphan_instances.star"
	script := `
def test_list_orphan_instances():
	orphans = gcp.list_orphan_instances()
	testing.assert(1, len(orphans))
	testing.assert("instance-orphan", orphans[0].name)

register_workflow(test_list_orphan_instances)
`

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithSimulator("gcp", gcpSim),
		WithSimulator("bcm", bcmSim),
		WithModuleConfig("testing", ""),
		// Wire the BCM module into the GCP module by name.
		WithAdditionalConfig("gcp", `bcm_module_name = "bcm_primary"`),
		WithScript(scriptName, script),
	)

	workflowRun := env.RunWorkflow(scriptName, "test_list_orphan_instances", nil)
	if err := workflowRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

func TestGCP_ListOrphanInstances_WithFilter(t *testing.T) {
	t.Parallel()

	log := slogt.New(t)

	// Four instances: two known (A4X), one orphan (A4X), one orphan (NVL72).
	// IDs are assigned 1, 2, 3, 4 in order by the simulator.
	gcpSim := gcpsim.NewGCPSimulator(log, []*gcpsim.GCPSimulatorInstance{
		gcpsim.NewGCPSimulatorInstance("instance-known-1", "A4X", []computepb.Instance_Status{computepb.Instance_RUNNING}, nil),
		gcpsim.NewGCPSimulatorInstance("instance-known-2", "A4X", []computepb.Instance_Status{computepb.Instance_RUNNING}, nil),
		gcpsim.NewGCPSimulatorInstance("instance-orphan-a4x", "A4X", []computepb.Instance_Status{computepb.Instance_RUNNING}, nil),
		gcpsim.NewGCPSimulatorInstance("instance-orphan-nvl72", "NVL72", []computepb.Instance_Status{computepb.Instance_RUNNING}, nil),
	})

	bcmSim, err := bcmsim.NewBCMSimulator(t, "primary")
	if err != nil {
		t.Fatalf("failed to create BCM simulator: %v", err)
	}

	const gcpSelfLinkFmt = "projects/test-project/zones/test-zone/instances/%d"
	if err := bcmSim.UpdateInstanceID("node0000", fmt.Sprintf(gcpSelfLinkFmt, 1)); err != nil {
		t.Fatalf("failed to update instance ID: %v", err)
	}
	if err := bcmSim.UpdateInstanceID("node0001", fmt.Sprintf(gcpSelfLinkFmt, 2)); err != nil {
		t.Fatalf("failed to update instance ID: %v", err)
	}

	scriptName := "test_list_orphan_instances_with_filter.star"
	// GCP filter syntax reference: computepb.ListInstancesRequest documents two modes:
	//   AIP-160:    field = value  (exact equality, no wildcards)
	//   Regex mode: field eq "re2pattern"  (GoogleRE2, must match the entire field value)
	// For prefix matching use a trailing `.*`, e.g. `name eq "example-dc-cs-001-v1-nvl72.*"`.
	// For suffix matching use a leading `.*`, e.g. `name eq ".*nvl72"`.
	// The machineType field value is a full resource URL, so regex mode is required:
	//   `machineType eq ".*NVL72"`  matches the URL segment ending in "NVL72".
	script := `
def test_list_orphan_instances_with_filter():
	# No filter: both orphans returned.
	all_orphans = gcp.list_orphan_instances()
	testing.assert(2, len(all_orphans))

	# Regex filter on machineType URL suffix — only the NVL72 orphan is returned.
	nvl72_orphans = gcp.list_orphan_instances(instance_filter="machineType eq \".*NVL72\"")
	testing.assert(1, len(nvl72_orphans))
	testing.assert("instance-orphan-nvl72", nvl72_orphans[0].name)

	# Regex prefix filter on name — matches "instance-orphan-nvl72" and nothing else.
	# In production this pattern would be e.g. "example-dc-cs-001-v1-nvl72.*"
	nvl72_by_name = gcp.list_orphan_instances(instance_filter="name eq \"instance-orphan-nvl72.*\"")
	testing.assert(1, len(nvl72_by_name))
	testing.assert("instance-orphan-nvl72", nvl72_by_name[0].name)

	# Regex suffix filter on name — matches any name ending in "-nvl72".
	nvl72_suffix = gcp.list_orphan_instances(instance_filter="name eq \".*-nvl72\"")
	testing.assert(1, len(nvl72_suffix))
	testing.assert("instance-orphan-nvl72", nvl72_suffix[0].name)

register_workflow(test_list_orphan_instances_with_filter)
`

	env := NewTestEnvironment(t,
		WithMockDB(),
		WithSimulator("gcp", gcpSim),
		WithSimulator("bcm", bcmSim),
		WithModuleConfig("testing", ""),
		WithAdditionalConfig("gcp", `bcm_module_name = "bcm_primary"`),
		WithScript(scriptName, script),
	)

	workflowRun := env.RunWorkflow(scriptName, "test_list_orphan_instances_with_filter", nil)
	if err := workflowRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

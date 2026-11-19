// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"fmt"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/nautobotsim"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nautobot"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
)

func TestNautobotIntegration(t *testing.T) {
	t.Parallel()

	script := `
def test_nautobot():
    # Test dcim_get
    device = nautobot.dcim_get("device-1")
    testing.assert("device-1", device.id)
    testing.assert("test-device-1", device.name)
    testing.assert("Active", device.status)

    # Test dcim_search
    devices = nautobot.dcim_search("")
    testing.assert(len(devices), 1)
    testing.assert("device-1", devices[0].id)

    # Test get_nvlink_domains
    domain = nautobot.get_nvlink_domain("domain-1")
    testing.assert("test-domain", domain.name)
    testing.assert(len(domain.members), 1)
    testing.assert("device-1", domain.members[0].id)

    # Test update_status, add_tag, remove_tag
    device.update_status("offline")
    device.add_tag("new-tag")
    device.remove_tag("test-tag")
    device = nautobot.dcim_get("device-1")
    testing.assert("Offline", device.status)
    testing.assert(len(device.tags), 1)
    testing.assert("new-tag", device.tags[0])
    
    # Test to_filterable
    filterable = device.to_filterable()
    testing.assert("device-1", filterable.id)
    testing.assert("test-device-1", filterable.name)
    testing.assert("Offline", filterable.status)

    # Test NVLink domain update_status, add_tag, remove_tag
    domain.update_status("offline")
    domain.add_tag("new-tag")
    domain.remove_tag("test-tag")
    domain = nautobot.get_nvlink_domain("domain-1")
    testing.assert("Offline", domain.status)
    testing.assert(len(domain.tags), 1)
    testing.assert("new-tag", domain.tags[0])

    # Test to_filterable
    filterable = domain.to_filterable()
    testing.assert("domain-1", filterable.id)
    testing.assert("test-domain", filterable.name)
    testing.assert("Offline", filterable.status)

def test_trigger(target):
    """This function is used to trigger the workflow below.

    Args:
        target: string, target id to be triggered
    Returns:
        string: Target device ID
    """
    testing.assert("device-1", target)
    return target

def test_trigger_filter(target):
    """This function is used to filter the target to be triggered.

    Args:
        target: nautobot.Filterable, target to be filtered

    Returns:
        bool: True if the target is eligible for validation, False otherwise
    """
    if target.object_type == "DeviceType":
        testing.assert("device-1", target.id)
        testing.assert("test-device-1", target.name)
        testing.assert("Offline", target.status)
        testing.assert(len(target.tags), 1)
        testing.assert("new-tag", target.tags[0])
        testing.assert("test-role", target.role)
    elif target.object_type == "NVLinkDomainType":
        testing.assert("test-domain", target.name)
        testing.assert("Offline", target.status)
        testing.assert(len(target.tags), 1)
        testing.assert("new-tag", target.tags[0])
        testing.assert("test-role", target.role)
    return True

test_nautobot_wf = register_workflow(test_nautobot)
test_trigger_wf = register_workflow(test_trigger)
nautobot.on_target("test_trigger", test_trigger_wf, test_trigger_filter)

`

	sim := nautobotsim.NewNautobotSimulator(t)
	env := NewTestEnvironment(t,
		WithSimulator("nautobot", sim),
		WithModuleConfig("testing", ""),
		WithScript("test_nautobot.star", script),
	)

	wfRun := env.RunWorkflow("test_nautobot.star", "test_nautobot", nil)
	if err := wfRun.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
	scheduled := temporaltest.TriggerScheduledWorkflowRun(t, t.Context(), env.TemporalService.GetClient(), nautobot.ProcessCallbacksSchedule)
	var result map[string]interface{}
	if err := scheduled.Get(t.Context(), &result); err != nil {
		t.Fatalf("failed to get scheduled workflow for %s: %v", nautobot.ProcessCallbacksSchedule, err)
	}
	fmt.Println(result)
	scheduledRun := env.TemporalService.GetClient().GetWorkflow(t.Context(), scheduled.GetID(), scheduled.GetRunID())
	var scheduledResult map[string]interface{}
	if err := scheduledRun.Get(t.Context(), &scheduledResult); err != nil {
		t.Fatalf("failed to get scheduled workflow for %s: %v", nautobot.ProcessCallbacksSchedule, err)
	}
	wfId := fmt.Sprintf("%s_%s_%s-%s", "on_target", "test_nautobot.star", "test_trigger", "device-1")
	triggeredRun := env.TemporalService.GetClient().GetWorkflow(t.Context(), wfId, "")
	var triggeredResult map[string]interface{}
	if err := triggeredRun.Get(t.Context(), &triggeredResult); err != nil {
		t.Fatalf("failed to get triggered workflow for %s: %v", wfId, err)
	}
	fmt.Println(triggeredResult)
}

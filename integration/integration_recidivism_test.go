// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"fmt"
	"testing"
	"time"

	"go.temporal.io/api/enums/v1"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
)

func TestRecidivismModule(t *testing.T) {
	t.Parallel()

	// Create a test environment with shared Temporal
	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("noderegistry", ``),
		WithModuleConfig("recidivism", `
time_window = "48h"
repeat_failures = 3
stable_id_field = ""
`),
		WithScript("recidivism_test.star", `
def test_not_recidivist():
	"""Test that a node with only 2 failures is not considered a recidivist."""
	status = recidivism.is_recidivist("test-node-1")
	testing.assert(status.is_recidivist, False)
	testing.assert(status.recidivist_id_field, "hostname")
	testing.assert(status.recidivist_id, "test-node-1")
	testing.assert(status.time_window_duration, 48 * 60 * 60 * 1000000000)
	testing.assert(status.repeat_count_threshold, 3)
	testing.assert(len(status.failure_history), 2)

def test_is_recidivist():
	"""Test that a node with 3+ failures is considered a recidivist."""
	status = recidivism.is_recidivist("test-node-2")
	testing.assert(status.is_recidivist, True)
	testing.assert(status.recidivist_id_field, "hostname")
	testing.assert(status.recidivist_id, "test-node-2")
	testing.assert(status.time_window_duration, 48 * 60 * 60 * 1000000000)
	testing.assert(status.repeat_count_threshold, 3)
	testing.assert(len(status.failure_history), 4)

def test_stable_id_recidivist():
	"""Test recidivism detection using stable ID field."""
	status = recidivism.is_recidivist("test-node-3", stable_id_field="serial_number")
	testing.assert(status.is_recidivist, True)
	testing.assert(status.recidivist_id_field, "serial_number")
	testing.assert(status.recidivist_id, "SN-test-node-3")
	testing.assert(len(status.failure_history), 3)

def test_stable_id_not_recidivist():
	"""Test that a node with stable ID but insufficient failures is not recidivist."""
	status = recidivism.is_recidivist("test-node-4", stable_id_field="serial_number")
	testing.assert(status.is_recidivist, False)
	testing.assert(status.recidivist_id_field, "serial_number")
	testing.assert(status.recidivist_id, "SN-test-node-4")
	testing.assert(len(status.failure_history), 2)

def test_outside_time_window():
	"""Test that old failures outside the time window are not counted."""
	status = recidivism.is_recidivist("test-node-5")
	testing.assert(status.is_recidivist, False)
	testing.assert(len(status.failure_history), 1)

def test_custom_stable_id_field():
	"""Test recidivism detection with a custom stable ID field."""
	status = recidivism.is_recidivist("test-node-6", stable_id_field="asset_tag")
	testing.assert(status.is_recidivist, True)
	testing.assert(status.recidivist_id_field, "asset_tag")
	testing.assert(status.recidivist_id, "AT-test-node-6")
	testing.assert(len(status.failure_history), 3)

register_workflow(test_not_recidivist)
register_workflow(test_is_recidivist)
register_workflow(test_stable_id_recidivist)
register_workflow(test_stable_id_not_recidivist)
register_workflow(test_outside_time_window)
register_workflow(test_custom_stable_id_field)
`),
	)

	// Insert test data into the history table
	baseTime := time.Now().UTC()
	err := insertRecidivismTestData(t, env, baseTime)
	if err != nil {
		t.Fatalf("Failed to insert test data: %v", err)
	}

	// Test cases
	testCases := []struct {
		name     string
		workflow string
	}{
		{"not_recidivist", "test_not_recidivist"},
		{"is_recidivist", "test_is_recidivist"},
		{"stable_id_recidivist", "test_stable_id_recidivist"},
		{"stable_id_not_recidivist", "test_stable_id_not_recidivist"},
		{"outside_time_window", "test_outside_time_window"},
		{"custom_stable_id_field", "test_custom_stable_id_field"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			workflowRun := env.RunWorkflow("recidivism_test.star", tc.workflow, nil, WithClusterID("test-cluster"))
			err := workflowRun.Get(t.Context(), nil)
			if err != nil {
				t.Fatalf("Failed to get workflow result: %v", err)
			}

			// Verify workflow completed successfully
			workflowExec, err := env.TemporalService.GetClient().DescribeWorkflowExecution(
				t.Context(), workflowRun.GetID(), workflowRun.GetRunID())
			if err != nil {
				t.Fatalf("Failed to describe workflow execution: %v", err)
			}
			if workflowExec.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_COMPLETED {
				t.Fatalf("Workflow did not complete successfully (status: %s)", workflowExec.WorkflowExecutionInfo.Status)
			}
		})
	}
}

func TestRecidivismModuleDynamicLoading(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("testing", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("noderegistry", ``),
		WithModuleConfig("recidivism", `
time_window = "48h"
repeat_failures = 3
`),
	)

	tenantUUID := env.CreateTestTenant("recidivism-dynamic-test").String()
	const scriptName = "recidivism_dynamic_test.star"
	if err := env.AddScriptWithTenant(scriptName, `
def test_dynamic_recidivism():
	status = recidivism.is_recidivist("test-node")
	testing.assert(status.is_recidivist, False)
	testing.assert(status.recidivist_id, "test-node")

	domain_status = recidivism.is_domain_recidivist("test-domain-T01", 1)
	testing.assert(domain_status.is_recidivist, False)
	testing.assert(domain_status.domain_id, "test")

register_workflow(test_dynamic_recidivism)
`, tenantUUID); err != nil {
		t.Fatalf("failed to add script: %v", err)
	}

	run := env.RunWorkflow(scriptName, "test_dynamic_recidivism", nil, WithTenantUUID(tenantUUID))
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}

func TestRecidivismModuleWithDifferentConfigs(t *testing.T) {
	t.Parallel()

	// Test with different configuration settings
	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("noderegistry", ``),
		WithModuleConfig("recidivism", `
time_window = "24h"
repeat_failures = 2
stable_id_field = "serial_number"
`),
		WithScript("recidivism_config_test.star", `
def test_stricter_config():
	"""Test recidivism detection with stricter configuration (24h window, 2 failures)."""
	status = recidivism.is_recidivist("test-node-1")
	testing.assert(status.is_recidivist, True)  # Now recidivist with stricter config
	testing.assert(status.time_window_duration, 24 * 60 * 60 * 1000000000)
	testing.assert(status.repeat_count_threshold, 2)
	testing.assert(len(status.failure_history), 2)

def test_stable_id_with_stricter_config():
	"""Test stable ID detection with stricter configuration."""
	status = recidivism.is_recidivist("test-node-3", stable_id_field="serial_number")
	testing.assert(status.is_recidivist, True)
	testing.assert(status.recidivist_id_field, "serial_number")
	testing.assert(status.recidivist_id, "SN-test-node-3")
	testing.assert(len(status.failure_history), 2)

register_workflow(test_stricter_config)
register_workflow(test_stable_id_with_stricter_config)
`),
	)

	// Insert test data
	baseTime := time.Now().UTC()
	err := insertRecidivismTestData(t, env, baseTime)
	if err != nil {
		t.Fatalf("Failed to insert test data: %v", err)
	}

	// Test cases
	testCases := []struct {
		name     string
		workflow string
	}{
		{"stricter_config", "test_stricter_config"},
		{"stable_id_with_stricter_config", "test_stable_id_with_stricter_config"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			workflowRun := env.RunWorkflow("recidivism_config_test.star", tc.workflow, nil, WithClusterID("test-cluster"))
			err := workflowRun.Get(t.Context(), nil)
			if err != nil {
				t.Fatalf("Failed to get workflow result: %v", err)
			}
		})
	}
}

func TestRecidivismModuleEdgeCases(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("noderegistry", ``),
		WithModuleConfig("recidivism", `
time_window = "48h"
repeat_failures = 3
stable_id_field = ""
`),
		WithScript("recidivism_edge_test.star", `
def test_no_history():
	"""Test recidivism detection for a node with no history."""
	status = recidivism.is_recidivist("nonexistent-node")
	testing.assert(status.is_recidivist, False)
	testing.assert(status.recidivist_id_field, "hostname")
	testing.assert(status.recidivist_id, "nonexistent-node")
	testing.assert(len(status.failure_history), 0)

def test_empty_stable_id():
	"""Test recidivism detection when stable ID field is empty."""
	status = recidivism.is_recidivist("test-node-7", stable_id_field="")
	testing.assert(status.is_recidivist, False)
	testing.assert(status.recidivist_id_field, "hostname")
	testing.assert(status.recidivist_id, "test-node-7")
	testing.assert(len(status.failure_history), 1)

def test_invalid_stable_id_field():
	"""Test recidivism detection with invalid stable ID field."""
	status = recidivism.is_recidivist("test-node-8", stable_id_field="invalid_field")
	testing.assert(status.is_recidivist, False)
	testing.assert(status.recidivist_id_field, "hostname")
	testing.assert(status.recidivist_id, "test-node-8")
	testing.assert(len(status.failure_history), 1)

register_workflow(test_no_history)
register_workflow(test_empty_stable_id)
register_workflow(test_invalid_stable_id_field)
`),
	)

	// Insert minimal test data for edge cases
	baseTime := time.Now().UTC()
	err := insertRecidivismEdgeCaseData(t, env, baseTime)
	if err != nil {
		t.Fatalf("Failed to insert test data: %v", err)
	}

	// Test cases
	testCases := []struct {
		name     string
		workflow string
	}{
		{"no_history", "test_no_history"},
		{"empty_stable_id", "test_empty_stable_id"},
		{"invalid_stable_id_field", "test_invalid_stable_id_field"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			workflowRun := env.RunWorkflow("recidivism_edge_test.star", tc.workflow, nil, WithClusterID("test-cluster"))
			err := workflowRun.Get(t.Context(), nil)
			if err != nil {
				t.Fatalf("Failed to get workflow result: %v", err)
			}
		})
	}
}

func TestRecidivismModuleWithDCNodeID(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("noderegistry", ``),
		WithModuleConfig("recidivism", `
time_window = "48h"
repeat_failures = 3
stable_id_field = "serial_number"
`),
		WithScript("recidivism_dc_node_id_test.star", `
def test_dc_node_id_recidivist():
	"""Test recidivism detection with datacenter node ID recidivist."""
	status = recidivism.is_recidivist("test-node-9", stable_id_field="serial_number")
	testing.assert(status.is_recidivist, True)
	testing.assert(status.recidivist_id_field, "serial_number")
	testing.assert(status.recidivist_id, "SN-test-node-9")
	testing.assert(status.repeat_count_threshold, 3)
	testing.assert(len(status.failure_history), 3)

def test_dc_node_id_not_recidivist():
	"""Test recidivism detection with new datacenter node ID field (not recidivist)."""
	status = recidivism.is_recidivist("test-node-10", stable_id_field="serial_number")
	testing.assert(status.is_recidivist, False)
	testing.assert(status.recidivist_id_field, "serial_number")
	testing.assert(status.recidivist_id, "SN-test-node-10-new")
	testing.assert(len(status.failure_history), 1)

def test_explicit_stable_id_overrides_dc_node_id():
	"""Test that an explicit stable ID takes precedence over the node registry value."""
	status = recidivism.is_recidivist(
		"test-node-10",
		stable_id_field="serial_number",
		stable_id="SN-test-node-10",
		repeat_failures=2,
	)
	testing.assert(status.is_recidivist, True)
	testing.assert(status.recidivist_id_field, "serial_number")
	testing.assert(status.recidivist_id, "SN-test-node-10")
	testing.assert(len(status.failure_history), 2)

register_workflow(test_dc_node_id_recidivist)
register_workflow(test_dc_node_id_not_recidivist)
register_workflow(test_explicit_stable_id_overrides_dc_node_id)
`),
	)

	// Insert test data
	baseTime := time.Now().UTC()
	err := insertRecidivismTestData(t, env, baseTime)
	if err != nil {
		t.Fatalf("Failed to insert test data: %v", err)
	}

	// Test cases
	testCases := []struct {
		name     string
		workflow string
	}{
		{"dc_node_id_recidivist", "test_dc_node_id_recidivist"},
		{"dc_node_id_not_recidivist", "test_dc_node_id_not_recidivist"},
		{"explicit_stable_id_overrides_dc_node_id", "test_explicit_stable_id_overrides_dc_node_id"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			workflowRun := env.RunWorkflow("recidivism_dc_node_id_test.star", tc.workflow, nil, WithClusterID("test-cluster"))
			err := workflowRun.Get(t.Context(), nil)
			if err != nil {
				t.Fatalf("Failed to get workflow result: %v", err)
			}
		})
	}
}

func TestRecidivismModuleWithTriageClassConfig(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("noderegistry", ``),
		WithModuleConfig("recidivism", `
time_window = "48h"
repeat_failures = 3
same_class_failure_threshold = 2
`),
		WithScript("recidivism_wit_triage_class.star", `
def test_triage_class_recidivist():
	"""Test recidivism detection with repeated triage class failures."""
	status = recidivism.is_recidivist("test-node-11", triage_class="gpu")
	testing.assert(status.is_recidivist, True)
	testing.assert(status.recidivist_id, "test-node-11")
	testing.assert(status.repeat_count_threshold, 3)
	testing.assert(status.same_class_count_threshold, 2)
	testing.assert(len(status.failure_history), 2)
	testing.assert(status.repeat_class, "gpu")

def test_triage_class_not_recidivist():
	"""Test recidivism detection with not repeated triage class failures (not recidivist)."""
	status = recidivism.is_recidivist("test-node-11", triage_class="healthcheck")
	testing.assert(status.is_recidivist, False)
	testing.assert(status.recidivist_id, "test-node-11")
	testing.assert(len(status.failure_history), 2)
	testing.assert(status.repeat_class, "")

def test_triage_class_with_no_current_triage_class():
	"""Test recidivism detection without current triage class (not recidivist but reported as recidivist).
	This is the default behavior when the current triage class is not set.
	We will report the host as recidivist if we see a node meets the same class failure threshold, regardless of the current failure is the same class or not.
	"""
	status = recidivism.is_recidivist("test-node-11")
	testing.assert(status.is_recidivist, True)
	testing.assert(status.recidivist_id, "test-node-11")
	testing.assert(len(status.failure_history), 2)
	testing.assert(status.repeat_class, "gpu")

def test_triage_class_without_triage_class_tags():
	"""Test recidivism detection with same class failure config but no triage_class tags (recidivist)."""
	status = recidivism.is_recidivist("test-node-12")
	testing.assert(status.is_recidivist, True)
	testing.assert(status.recidivist_id, "test-node-12")
	testing.assert(len(status.failure_history), 3)
	testing.assert(status.repeat_class, "")

register_workflow(test_triage_class_recidivist)
register_workflow(test_triage_class_not_recidivist)
register_workflow(test_triage_class_with_no_current_triage_class)
register_workflow(test_triage_class_without_triage_class_tags)
`),
	)

	// Insert test data
	baseTime := time.Now().UTC()
	err := insertRecidivismTestData(t, env, baseTime)
	if err != nil {
		t.Fatalf("Failed to insert test data: %v", err)
	}

	// Test cases
	testCases := []struct {
		name     string
		workflow string
	}{
		{"triage_class_recidivist", "test_triage_class_recidivist"},
		{"triage_class_not_recidivist", "test_triage_class_not_recidivist"},
		{"triage_class_with_no_current_triage_class", "test_triage_class_with_no_current_triage_class"},
		{"triage_class_without_triage_class_tags", "test_triage_class_without_triage_class_tags"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			workflowRun := env.RunWorkflow("recidivism_wit_triage_class.star", tc.workflow, nil, WithClusterID("test-cluster"))
			err := workflowRun.Get(t.Context(), nil)
			if err != nil {
				t.Fatalf("Failed to get workflow result: %v", err)
			}
		})
	}
}

// insertRecidivismTestData inserts comprehensive test data for recidivism testing
func insertRecidivismTestData(t *testing.T, env *TestEnvironment, baseTime time.Time) error {
	ctx := context.Background()
	t.Log("Inserting test data for recidivism testing")

	// Insert test data with various scenarios
	testData := []struct {
		hostname   string
		eventType  string
		occurredAt time.Time
		tags       map[string]string
		breakfixID int
		dcNodeID   string
	}{
		// test-node-1: 2 failures (not recidivist with default config)
		{
			hostname:   "test-node-1",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-12 * time.Hour),
			tags:       map[string]string{"reason": "gpu_failure", "serial_number": "SN-test-node-1"},
			breakfixID: 1,
		},
		{
			hostname:   "test-node-1",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-6 * time.Hour),
			tags:       map[string]string{"reason": "memory_failure", "serial_number": "SN-test-node-1"},
			breakfixID: 2,
		},

		// test-node-2: 4 failures (recidivist)
		{
			hostname:   "test-node-2",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-36 * time.Hour),
			tags:       map[string]string{"reason": "gpu_failure", "serial_number": "SN-test-node-2"},
			breakfixID: 3,
		},
		{
			hostname:   "test-node-2",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-24 * time.Hour),
			tags:       map[string]string{"reason": "memory_failure", "serial_number": "SN-test-node-2"},
			breakfixID: 4,
		},
		{
			hostname:   "test-node-2",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-12 * time.Hour),
			tags:       map[string]string{"reason": "disk_failure", "serial_number": "SN-test-node-2"},
			breakfixID: 5,
		},
		{
			hostname:   "test-node-2",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-2 * time.Hour),
			tags:       map[string]string{"reason": "network_failure", "serial_number": "SN-test-node-2"},
			breakfixID: 6,
		},

		// test-node-3: 3 failures with stable ID (recidivist)
		{
			hostname:   "test-node-3",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-30 * time.Hour),
			tags:       map[string]string{"reason": "gpu_failure", "serial_number": "SN-test-node-3"},
			breakfixID: 7,
		},
		{
			hostname:   "test-node-3",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-18 * time.Hour),
			tags:       map[string]string{"reason": "memory_failure", "serial_number": "SN-test-node-3"},
			breakfixID: 8,
		},
		{
			hostname:   "test-node-3",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-6 * time.Hour),
			tags:       map[string]string{"reason": "disk_failure", "serial_number": "SN-test-node-3"},
			breakfixID: 9,
		},

		// test-node-4: 2 failures with stable ID (not recidivist)
		{
			hostname:   "test-node-4",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-20 * time.Hour),
			tags:       map[string]string{"reason": "gpu_failure", "serial_number": "SN-test-node-4"},
			breakfixID: 10,
		},
		{
			hostname:   "test-node-4",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-8 * time.Hour),
			tags:       map[string]string{"reason": "memory_failure", "serial_number": "SN-test-node-4"},
			breakfixID: 11,
		},

		// test-node-5: 1 recent failure, 1 old failure outside window
		{
			hostname:   "test-node-5",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-60 * time.Hour), // Outside 48h window
			tags:       map[string]string{"reason": "gpu_failure", "serial_number": "SN-test-node-5"},
			breakfixID: 12,
		},
		{
			hostname:   "test-node-5",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-12 * time.Hour), // Within 48h window
			tags:       map[string]string{"reason": "memory_failure", "serial_number": "SN-test-node-5"},
			breakfixID: 13,
		},

		// test-node-6: 3 failures with custom stable ID field
		{
			hostname:   "test-node-6",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-25 * time.Hour),
			tags:       map[string]string{"reason": "gpu_failure", "asset_tag": "AT-test-node-6"},
			breakfixID: 14,
		},
		{
			hostname:   "test-node-6",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-15 * time.Hour),
			tags:       map[string]string{"reason": "memory_failure", "asset_tag": "AT-test-node-6"},
			breakfixID: 15,
		},
		{
			hostname:   "test-node-6",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-5 * time.Hour),
			tags:       map[string]string{"reason": "disk_failure", "asset_tag": "AT-test-node-6"},
			breakfixID: 16,
		},

		// test-node-9: 3 failures with DC Node ID field as stable ID field
		{
			hostname:   "test-node-9",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-25 * time.Hour),
			tags:       map[string]string{"reason": "gpu_failure", "serial_number": "SN-test-node-9"},
			breakfixID: 30,
		},
		{
			hostname:   "test-node-9",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-15 * time.Hour),
			tags:       map[string]string{"reason": "memory_failure", "serial_number": "SN-test-node-9"},
			breakfixID: 31,
		},
		{
			hostname:   "test-node-9",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-5 * time.Hour),
			tags:       map[string]string{"reason": "disk_failure", "serial_number": "SN-test-node-9"},
			breakfixID: 32,
			dcNodeID:   "SN-test-node-9",
		},

		// test-node-10: 3 failures with new stable ID field (not recidivist)
		{
			hostname:   "test-node-10",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-25 * time.Hour),
			tags:       map[string]string{"reason": "gpu_failure", "serial_number": "SN-test-node-10"},
			breakfixID: 33,
		},
		{
			hostname:   "test-node-10",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-15 * time.Hour),
			tags:       map[string]string{"reason": "memory_failure", "serial_number": "SN-test-node-10"},
			breakfixID: 34,
		},
		{
			hostname:   "test-node-10",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-5 * time.Hour),
			tags:       map[string]string{"reason": "disk_failure", "serial_number": "SN-test-node-10-new"},
			breakfixID: 35,
			dcNodeID:   "SN-test-node-10-new",
		},
		// test-node-11: 2 failures with same triage class failures
		{
			hostname:   "test-node-11",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-25 * time.Hour),
			tags:       map[string]string{"reason": "gpu_failure", "triage_class": "gpu"},
			breakfixID: 36,
		},
		{
			hostname:   "test-node-11",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-15 * time.Hour),
			tags:       map[string]string{"reason": "gpu_failure", "triage_class": "gpu"},
			breakfixID: 37,
		},

		// test-node-12: 3 failures with no triage class tags (recidivist)
		{
			hostname:   "test-node-12",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-25 * time.Hour),
			tags:       map[string]string{"reason": "gpu_failure"},
			breakfixID: 38,
		},
		{
			hostname:   "test-node-12",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-15 * time.Hour),
			tags:       map[string]string{"reason": "gpu_failure"},
			breakfixID: 39,
		},
		{
			hostname:   "test-node-12",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-5 * time.Hour),
			tags:       map[string]string{"reason": "disk_failure"},
			breakfixID: 40,
		},
	}

	// Insert the test data
	for _, data := range testData {
		_, err := env.Pool.Exec(ctx, `
			INSERT INTO node_history (created_at, occurred_at, hostname, workflow_id, run_id, event_type, tags, breakfix_id, cluster_id)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		`, data.occurredAt, data.occurredAt, data.hostname, "test-workflow", "test-run", data.eventType, data.tags, data.breakfixID, "test-cluster")
		if err != nil {
			return err
		}
	}

	// Insert the test data into the noderegistry table
	for _, data := range testData {
		if data.dcNodeID != "" && data.eventType == history.ENTERED_BREAKFIX {
			_, err := env.Pool.Exec(ctx, `
				INSERT INTO datacenter_nodes (datacenter_node_id, cluster_id, hostname, version)
				VALUES ($1, $2, $3, 0);
				`, data.dcNodeID, "test-cluster", data.hostname)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func TestRecidivismModuleWithArgumentOverrides(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("noderegistry", ``),
		WithModuleConfig("recidivism", `
time_window = "48h"
repeat_failures = 5
same_class_failure_threshold = 5
`),
		WithScript("recidivism_override_test.star", `
def test_override_time_window():
	"""Test that time_window argument overrides module config.
	test-node-1 has 2 failures within 24h, so with 24h window it should be recidivist with threshold of 2.
	"""
	status = recidivism.is_recidivist("test-node-1", time_window="24h", repeat_failures=2)
	testing.assert(status.is_recidivist, True)
	testing.assert(status.time_window_duration, 24 * 60 * 60 * 1000000000)
	testing.assert(status.repeat_count_threshold, 2)
	testing.assert(len(status.failure_history), 2)

def test_override_repeat_failures():
	"""Test that repeat_failures argument overrides module config.
	test-node-1 has 2 failures, so with threshold of 2 it should be recidivist.
	"""
	status = recidivism.is_recidivist("test-node-1", repeat_failures=2)
	testing.assert(status.is_recidivist, True)
	testing.assert(status.repeat_count_threshold, 2)
	testing.assert(status.time_window_duration, 48 * 60 * 60 * 1000000000)
	testing.assert(len(status.failure_history), 2)

def test_override_same_class_failures():
	"""Test that same_class_failures argument overrides module config.
	test-node-11 has 2 'gpu' triage class failures, with threshold of 3 it should not be recidivist.
	"""
	status = recidivism.is_recidivist("test-node-11", triage_class="gpu", same_class_failures=3)
	testing.assert(status.is_recidivist, False)
	testing.assert(status.same_class_count_threshold, 3)
	testing.assert(len(status.failure_history), 2)

def test_override_multiple_params():
	"""Test that multiple parameters can be overridden simultaneously.
	test-node-2 has 4 failures total, 3 within 25h. With 25h window and threshold of 2, should be recidivist.
	"""
	status = recidivism.is_recidivist("test-node-2", time_window="25h", repeat_failures=2)
	testing.assert(status.is_recidivist, True)
	testing.assert(status.time_window_duration, 25 * 60 * 60 * 1000000000)
	testing.assert(status.repeat_count_threshold, 2)
	testing.assert(len(status.failure_history), 3)

def test_empty_override_uses_module_config():
	"""Test that empty override values fall back to module config.
	test-node-1 has 2 failures, with module config of 5 should not be recidivist.
	"""
	status = recidivism.is_recidivist("test-node-1", time_window="")
	testing.assert(status.is_recidivist, False)
	testing.assert(status.time_window_duration, 48 * 60 * 60 * 1000000000)
	testing.assert(status.repeat_count_threshold, 5)
	testing.assert(len(status.failure_history), 2)

def test_override_time_window_stricter():
	"""Test overriding with a stricter (shorter) time window.
	test-node-5 has 1 failure at -12h and 1 at -60h. With 15h window, should only see 1 failure.
	"""
	status = recidivism.is_recidivist("test-node-5", time_window="15h", repeat_failures=2)
	testing.assert(status.is_recidivist, False)
	testing.assert(status.time_window_duration, 15 * 60 * 60 * 1000000000)
	testing.assert(len(status.failure_history), 1)

def test_override_time_window_looser():
	"""Test overriding with a looser (longer) time window.
	test-node-5 has 1 failure at -12h and 1 at -60h. With 72h window, should see 2 failures.
	"""
	status = recidivism.is_recidivist("test-node-5", time_window="72h", repeat_failures=2)
	testing.assert(status.is_recidivist, True)
	testing.assert(status.time_window_duration, 72 * 60 * 60 * 1000000000)
	testing.assert(len(status.failure_history), 2)

def test_override_repeat_failures_stricter():
	"""Test overriding with a stricter (lower) repeat failures threshold.
	test-node-4 has 2 failures, with threshold of 1 should be recidivist.
	"""
	status = recidivism.is_recidivist("test-node-4", repeat_failures=1)
	testing.assert(status.is_recidivist, True)
	testing.assert(status.repeat_count_threshold, 1)
	testing.assert(len(status.failure_history), 2)

def test_override_repeat_failures_looser():
	"""Test overriding with a looser (higher) repeat failures threshold.
	test-node-2 has 4 failures, with threshold of 5 should not be recidivist.
	"""
	status = recidivism.is_recidivist("test-node-2", repeat_failures=5)
	testing.assert(status.is_recidivist, False)
	testing.assert(status.repeat_count_threshold, 5)
	testing.assert(len(status.failure_history), 4)

def test_override_same_class_with_triage_class():
	"""Test same_class_failures override with specific triage class.
	test-node-11 has 2 'gpu' failures, with threshold of 2 and triage_class='gpu' should be recidivist.
	"""
	status = recidivism.is_recidivist("test-node-11", triage_class="gpu", same_class_failures=2)
	testing.assert(status.is_recidivist, True)
	testing.assert(status.same_class_count_threshold, 2)
	testing.assert(status.repeat_class, "gpu")
	testing.assert(len(status.failure_history), 2)

def test_override_all_three_params():
	"""Test overriding all three parameters simultaneously.
	test-node-11 has 2 'gpu' failures within 48h. Override all params to make it recidivist.
	"""
	status = recidivism.is_recidivist("test-node-11", time_window="30h", repeat_failures=2, same_class_failures=2)
	testing.assert(status.is_recidivist, True)
	testing.assert(status.time_window_duration, 30 * 60 * 60 * 1000000000)
	testing.assert(status.repeat_count_threshold, 2)
	testing.assert(status.same_class_count_threshold, 2)
	testing.assert(len(status.failure_history), 2)

register_workflow(test_override_time_window)
register_workflow(test_override_repeat_failures)
register_workflow(test_override_same_class_failures)
register_workflow(test_override_multiple_params)
register_workflow(test_empty_override_uses_module_config)
register_workflow(test_override_time_window_stricter)
register_workflow(test_override_time_window_looser)
register_workflow(test_override_repeat_failures_stricter)
register_workflow(test_override_repeat_failures_looser)
register_workflow(test_override_same_class_with_triage_class)
register_workflow(test_override_all_three_params)
`),
	)

	// Insert test data
	baseTime := time.Now().UTC()
	err := insertRecidivismTestData(t, env, baseTime)
	if err != nil {
		t.Fatalf("Failed to insert test data: %v", err)
	}

	// Test cases
	testCases := []struct {
		name     string
		workflow string
	}{
		{"override_time_window", "test_override_time_window"},
		{"override_repeat_failures", "test_override_repeat_failures"},
		{"override_same_class_failures", "test_override_same_class_failures"},
		{"override_multiple_params", "test_override_multiple_params"},
		{"empty_override_uses_module_config", "test_empty_override_uses_module_config"},
		{"override_time_window_stricter", "test_override_time_window_stricter"},
		{"override_time_window_looser", "test_override_time_window_looser"},
		{"override_repeat_failures_stricter", "test_override_repeat_failures_stricter"},
		{"override_repeat_failures_looser", "test_override_repeat_failures_looser"},
		{"override_same_class_with_triage_class", "test_override_same_class_with_triage_class"},
		{"override_all_three_params", "test_override_all_three_params"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			workflowRun := env.RunWorkflow("recidivism_override_test.star", tc.workflow, nil, WithClusterID("test-cluster"))
			err := workflowRun.Get(t.Context(), nil)
			if err != nil {
				t.Fatalf("Failed to get workflow result: %v", err)
			}

			// Verify workflow completed successfully
			workflowExec, err := env.TemporalService.GetClient().DescribeWorkflowExecution(
				t.Context(), workflowRun.GetID(), workflowRun.GetRunID())
			if err != nil {
				t.Fatalf("Failed to describe workflow execution: %v", err)
			}
			if workflowExec.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_COMPLETED {
				t.Fatalf("Workflow did not complete successfully (status: %s)", workflowExec.WorkflowExecutionInfo.Status)
			}
		})
	}
}

// insertRecidivismEdgeCaseData inserts test data for edge case testing
func insertRecidivismEdgeCaseData(t *testing.T, env *TestEnvironment, baseTime time.Time) error {
	ctx := context.Background()
	t.Log("Inserting test data for edge case testing")

	// Insert minimal test data for edge cases
	testData := []struct {
		hostname   string
		eventType  string
		occurredAt time.Time
		tags       map[string]string
		breakfixID int
	}{
		// test-node-7: 1 failure with empty stable ID field
		{
			hostname:   "test-node-7",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-12 * time.Hour),
			tags:       map[string]string{"reason": "gpu_failure", "serial_number": "SN-test-node-7"},
			breakfixID: 17,
		},

		// test-node-8: 1 failure with invalid stable ID field
		{
			hostname:   "test-node-8",
			eventType:  history.ENTERED_BREAKFIX,
			occurredAt: baseTime.Add(-12 * time.Hour),
			tags:       map[string]string{"reason": "gpu_failure", "serial_number": "SN-test-node-8"},
			breakfixID: 18,
		},
	}

	// Insert the test data
	for _, data := range testData {
		_, err := env.Pool.Exec(ctx, `
			INSERT INTO node_history (created_at, occurred_at, hostname, workflow_id, run_id, event_type, tags, breakfix_id, cluster_id)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		`, data.occurredAt, data.occurredAt, data.hostname, "test-workflow", "test-run", data.eventType, data.tags, data.breakfixID, "test-cluster")
		if err != nil {
			return err
		}
	}

	return nil
}

func TestDomainRecidivismModule(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("noderegistry", ``),
		WithModuleConfig("recidivism", `
time_window = "72h"
repeat_failures = 5
stable_id_field = ""
`),
		WithScript("domain_recidivism_test.star", `
def test_domain_is_recidivist():
	"""Test that a domain with 5+ failures is considered a recidivist."""
	status = recidivism.is_domain_recidivist("nvl72001-T01", 5)
	testing.assert(status.is_recidivist, True)
	testing.assert(status.domain_id, "nvl72001")
	testing.assert(status.total_failures, 6)
	testing.assert(len(status.failures_by_node), 3)
	testing.assert(status.threshold, 5)

def test_domain_not_recidivist():
	"""Test that a domain with fewer failures is not a recidivist."""
	status = recidivism.is_domain_recidivist("nvl72002-T01", 5)
	testing.assert(status.is_recidivist, False)
	testing.assert(status.domain_id, "nvl72002")
	testing.assert(status.total_failures, 2)
	testing.assert(len(status.failures_by_node), 2)

def test_domain_recidivist_with_filter_class():
	"""Test domain recidivism with specific triage class filter."""
	status = recidivism.is_domain_recidivist("nvl72003-T01", 3, filter_class = "xid145")
	testing.assert(status.is_recidivist, True)
	testing.assert(status.domain_id, "nvl72003")
	testing.assert(status.total_failures, 4)
	testing.assert(status.filter_class, "xid145")

def test_domain_recidivist_wrong_class():
	"""Test domain recidivism doesn't trigger for wrong triage class."""
	status = recidivism.is_domain_recidivist("nvl72003-T01", 3, filter_class = "xid149")
	testing.assert(status.is_recidivist, False)
	testing.assert(status.total_failures, 1)

def test_domain_recidivist_custom_time_window():
	"""Test domain recidivism with custom time window."""
	status = recidivism.is_domain_recidivist("nvl72004-T01", 2, time_window = "24h")
	testing.assert(status.is_recidivist, True)
	testing.assert(status.total_failures, 2)

def test_domain_recidivist_outside_time_window():
	"""Test that old failures outside the time window are not counted."""
	status = recidivism.is_domain_recidivist("nvl72004-T01", 2, time_window = "12h")
	testing.assert(status.is_recidivist, False)
	testing.assert(status.total_failures, 1)

def test_domain_recidivist_with_unique_nodes():
	"""Test domain recidivism with unique_nodes threshold - should trigger when enough unique nodes."""
	# nvl72001 has 6 failures across 3 nodes, so unique_nodes=3 should pass
	status = recidivism.is_domain_recidivist("nvl72001-T01", 5, unique_nodes = 3)
	testing.assert(status.is_recidivist, True)
	testing.assert(status.total_failures, 6)
	testing.assert(len(status.failures_by_node), 3)
	testing.assert(status.unique_nodes_threshold, 3)

def test_domain_recidivist_unique_nodes_not_met():
	"""Test domain recidivism doesn't trigger when unique_nodes threshold not met."""
	# nvl72001 has 6 failures but only 3 unique nodes, so unique_nodes=5 should fail
	status = recidivism.is_domain_recidivist("nvl72001-T01", 5, unique_nodes = 5)
	testing.assert(status.is_recidivist, False)
	testing.assert(status.total_failures, 6)
	testing.assert(len(status.failures_by_node), 3)
	testing.assert(status.unique_nodes_threshold, 5)

def test_domain_recidivist_one_bad_node():
	"""Test that one node failing many times doesn't trigger when unique_nodes is set."""
	# nvl72005 has 5 failures but all from the same node
	status = recidivism.is_domain_recidivist("nvl72005-T01", 3, unique_nodes = 2)
	testing.assert(status.is_recidivist, False)
	testing.assert(status.total_failures, 5)
	testing.assert(len(status.failures_by_node), 1)

def test_domain_failures_by_class():
	"""Test failures_by_class breakdown."""
	# nvl72001 has: 4 xid145, 2 route_unhealthy
	status = recidivism.is_domain_recidivist("nvl72001-T01", 5)
	testing.assert(status.failures_by_class["xid145"], 4)
	testing.assert(status.failures_by_class["route_unhealthy"], 2)
	testing.assert(len(status.failures_by_class), 2)

def test_domain_top_failing_node():
	"""Test top_failing_node identification."""
	# nvl72005 has 5 failures all from nvl72005-T01
	status = recidivism.is_domain_recidivist("nvl72005-T01", 3)
	testing.assert(status.top_failing_node, "nvl72005-T01")
	# Get count from failures_by_node
	testing.assert(status.failures_by_node[status.top_failing_node], 5)

def test_domain_first_last_failure():
	"""Test first_failure_at and last_failure_at are populated."""
	status = recidivism.is_domain_recidivist("nvl72001-T01", 5)
	# Just verify they are not zero (actual times depend on test data timing)
	testing.assert(status.first_failure_at != None, True)
	testing.assert(status.last_failure_at != None, True)

register_workflow(test_domain_is_recidivist)
register_workflow(test_domain_not_recidivist)
register_workflow(test_domain_recidivist_with_filter_class)
register_workflow(test_domain_recidivist_wrong_class)
register_workflow(test_domain_recidivist_custom_time_window)
register_workflow(test_domain_recidivist_outside_time_window)
register_workflow(test_domain_recidivist_with_unique_nodes)
register_workflow(test_domain_recidivist_unique_nodes_not_met)
register_workflow(test_domain_recidivist_one_bad_node)
register_workflow(test_domain_failures_by_class)
register_workflow(test_domain_top_failing_node)
register_workflow(test_domain_first_last_failure)
`),
	)
	baseTime := time.Now().UTC()
	err := insertDomainRecidivismTestData(t, env, baseTime)
	if err != nil {
		t.Fatalf("Failed to insert test data: %v", err)
	}

	testCases := []struct {
		name     string
		workflow string
	}{
		{"domain_is_recidivist", "test_domain_is_recidivist"},
		{"domain_not_recidivist", "test_domain_not_recidivist"},
		{"domain_recidivist_with_filter_class", "test_domain_recidivist_with_filter_class"},
		{"domain_recidivist_wrong_class", "test_domain_recidivist_wrong_class"},
		{"domain_recidivist_custom_time_window", "test_domain_recidivist_custom_time_window"},
		{"domain_recidivist_outside_time_window", "test_domain_recidivist_outside_time_window"},
		{"domain_recidivist_with_unique_nodes", "test_domain_recidivist_with_unique_nodes"},
		{"domain_recidivist_unique_nodes_not_met", "test_domain_recidivist_unique_nodes_not_met"},
		{"domain_recidivist_one_bad_node", "test_domain_recidivist_one_bad_node"},
		{"domain_failures_by_class", "test_domain_failures_by_class"},
		{"domain_top_failing_node", "test_domain_top_failing_node"},
		{"domain_first_last_failure", "test_domain_first_last_failure"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			workflowRun := env.RunWorkflow("domain_recidivism_test.star", tc.workflow, nil, WithClusterID("test-cluster"))
			err := workflowRun.Get(t.Context(), nil)
			if err != nil {
				t.Fatalf("Failed to get workflow result: %v", err)
			}

			workflowExec, err := env.TemporalService.GetClient().DescribeWorkflowExecution(
				t.Context(), workflowRun.GetID(), workflowRun.GetRunID())
			if err != nil {
				t.Fatalf("Failed to describe workflow execution: %v", err)
			}
			if workflowExec.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_COMPLETED {
				t.Fatalf("Workflow did not complete successfully (status: %s)", workflowExec.WorkflowExecutionInfo.Status)
			}
		})
	}
}

func TestDomainRecidivismModuleWithTopology(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithModuleConfig("testing", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("noderegistry", ``),
		WithModuleConfig("command", `
execution_method = "ssh"
default_timeout = "1m"
`),
		WithModuleConfig("ssh", `
user = "testuser"
password = "testpassword"
allow_insecure_host_key = true
`),
		WithModuleConfig("slurm", `
sync_interval = "5m"
managed_cluster_ids = ["test-cluster"]
breakfix_batch_size = 5
scontrol_node_tag = "scontrol-host"
topology_enabled = true
`),
		WithModuleConfig("recidivism", `
time_window = "72h"
repeat_failures = 5
stable_id_field = ""
`),
		WithScript("domain_recidivism_topology_test.star", `
def test_topology_domain_is_recidivist():
	"""Test that domain recidivism works when using topology to find nodes in domain."""
	# topo72001 has 6 failures across 3 nodes (defined in topology as topo72001-T[01-03])
	status = recidivism.is_domain_recidivist("topo72001-T01", 5)
	testing.assert(status.is_recidivist, True)
	testing.assert(status.domain_id, "topo72001")
	testing.assert(status.total_failures, 6)
	testing.assert(len(status.failures_by_node), 3)
	testing.assert(status.threshold, 5)

def test_topology_domain_not_recidivist():
	"""Test that domain with fewer failures is not a recidivist when using topology."""
	# topo72002 has 2 failures across 2 nodes
	status = recidivism.is_domain_recidivist("topo72002-T01", 5)
	testing.assert(status.is_recidivist, False)
	testing.assert(status.domain_id, "topo72002")
	testing.assert(status.total_failures, 2)
	testing.assert(len(status.failures_by_node), 2)

def test_topology_only_includes_nodes_in_block():
	"""Test that topology correctly limits which nodes are counted.
	topo72003 block only contains T01 and T02, so T03 failures should NOT be counted.
	"""
	# topo72003 topology only includes T01-T02 (2 nodes), T03 is NOT in topology
	# So we should only see 2 failures (one each from T01 and T02), not the T03 failures
	status = recidivism.is_domain_recidivist("topo72003-T01", 3)
	testing.assert(status.is_recidivist, False)
	testing.assert(status.total_failures, 2)
	testing.assert(len(status.failures_by_node), 2)
	# Verify T03 is not included
	testing.assert("topo72003-T03" in status.failures_by_node, False)

def test_topology_with_filter_class():
	"""Test topology-based domain recidivism with triage class filter."""
	status = recidivism.is_domain_recidivist("topo72001-T01", 3, filter_class = "xid145")
	testing.assert(status.is_recidivist, True)
	testing.assert(status.filter_class, "xid145")
	testing.assert(status.total_failures, 4)

def test_topology_fallback_for_unknown_hostname():
	"""Test that we fall back to prefix matching when hostname is not in any topology block.
	notintopo-T01 is not in any topology block, so should fall back to prefix matching.
	"""
	status = recidivism.is_domain_recidivist("notintopo-T01", 2)
	testing.assert(status.is_recidivist, True)
	testing.assert(status.domain_id, "notintopo")
	testing.assert(status.total_failures, 3)

register_workflow(test_topology_domain_is_recidivist)
register_workflow(test_topology_domain_not_recidivist)
register_workflow(test_topology_only_includes_nodes_in_block)
register_workflow(test_topology_with_filter_class)
register_workflow(test_topology_fallback_for_unknown_hostname)
`),
	)

	baseTime := time.Now().UTC()
	err := insertTopologyTestData(t, env, baseTime)
	if err != nil {
		t.Fatalf("Failed to insert test data: %v", err)
	}

	testCases := []struct {
		name     string
		workflow string
	}{
		{"topology_domain_is_recidivist", "test_topology_domain_is_recidivist"},
		{"topology_domain_not_recidivist", "test_topology_domain_not_recidivist"},
		{"topology_only_includes_nodes_in_block", "test_topology_only_includes_nodes_in_block"},
		{"topology_with_filter_class", "test_topology_with_filter_class"},
		{"topology_fallback_for_unknown_hostname", "test_topology_fallback_for_unknown_hostname"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			workflowRun := env.RunWorkflow("domain_recidivism_topology_test.star", tc.workflow, nil, WithClusterID("test-cluster"))
			err := workflowRun.Get(t.Context(), nil)
			if err != nil {
				t.Fatalf("Failed to get workflow result: %v", err)
			}

			workflowExec, err := env.TemporalService.GetClient().DescribeWorkflowExecution(
				t.Context(), workflowRun.GetID(), workflowRun.GetRunID())
			if err != nil {
				t.Fatalf("Failed to describe workflow execution: %v", err)
			}
			if workflowExec.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_COMPLETED {
				t.Fatalf("Workflow did not complete successfully (status: %s)", workflowExec.WorkflowExecutionInfo.Status)
			}
		})
	}
}

func insertTopologyTestData(t *testing.T, env *TestEnvironment, baseTime time.Time) error {
	ctx := context.Background()
	t.Log("Inserting test data for topology-based domain recidivism testing")

	topologyBlocks := []struct {
		clusterID string
		index     int
		name      string
		pattern   string
		size      int
	}{
		// topo72001 block with 3 nodes
		{"test-cluster", 0, "topo72001", "topo72001-T[01-03]", 3},
		// topo72002 block with 2 nodes
		{"test-cluster", 1, "topo72002", "topo72002-T[01-02]", 2},
		// topo72003 block with only 2 nodes (T01-T02), T03 intentionally excluded
		{"test-cluster", 2, "topo72003", "topo72003-T[01-02]", 2},
	}

	for _, block := range topologyBlocks {
		_, err := env.Pool.Exec(ctx, `
			INSERT INTO slurm_topology_blocks (cluster_id, index, name, pattern, size)
			VALUES ($1, $2, $3, $4, $5)
		`, block.clusterID, block.index, block.name, block.pattern, block.size)
		if err != nil {
			return fmt.Errorf("failed to insert topology block %s: %w", block.name, err)
		}
	}

	testData := []struct {
		hostname   string
		eventType  string
		occurredAt time.Time
		tags       map[string]string
		breakfixID int
	}{
		// topo72001 domain: 6 failures across 3 nodes (recidivist with threshold 5)
		// 4 xid145 + 2 route_unhealthy
		{hostname: "topo72001-T01", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-48 * time.Hour), tags: map[string]string{"triage_class": "xid145"}, breakfixID: 200},
		{hostname: "topo72001-T01", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-36 * time.Hour), tags: map[string]string{"triage_class": "xid145"}, breakfixID: 201},
		{hostname: "topo72001-T02", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-24 * time.Hour), tags: map[string]string{"triage_class": "route_unhealthy"}, breakfixID: 202},
		{hostname: "topo72001-T02", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-12 * time.Hour), tags: map[string]string{"triage_class": "xid145"}, breakfixID: 203},
		{hostname: "topo72001-T03", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-6 * time.Hour), tags: map[string]string{"triage_class": "xid145"}, breakfixID: 204},
		{hostname: "topo72001-T03", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-2 * time.Hour), tags: map[string]string{"triage_class": "route_unhealthy"}, breakfixID: 205},

		// topo72002 domain: 2 failures (not recidivist with threshold 5)
		{hostname: "topo72002-T01", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-24 * time.Hour), tags: map[string]string{"triage_class": "xid149"}, breakfixID: 210},
		{hostname: "topo72002-T02", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-12 * time.Hour), tags: map[string]string{"triage_class": "xid149"}, breakfixID: 211},

		// topo72003 domain: testing that topology correctly excludes T03
		// T01 and T02 are in topology, T03 is NOT
		{hostname: "topo72003-T01", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-24 * time.Hour), tags: map[string]string{"triage_class": "xid145"}, breakfixID: 220},
		{hostname: "topo72003-T02", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-12 * time.Hour), tags: map[string]string{"triage_class": "xid145"}, breakfixID: 221},
		// T03 failures should NOT be counted when using topology (T03 is not in the block)
		{hostname: "topo72003-T03", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-6 * time.Hour), tags: map[string]string{"triage_class": "xid145"}, breakfixID: 222},
		{hostname: "topo72003-T03", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-3 * time.Hour), tags: map[string]string{"triage_class": "xid145"}, breakfixID: 223},

		// notintopo domain: NOT in any topology block, should fall back to prefix matching
		{hostname: "notintopo-T01", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-24 * time.Hour), tags: map[string]string{"triage_class": "xid145"}, breakfixID: 230},
		{hostname: "notintopo-T02", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-12 * time.Hour), tags: map[string]string{"triage_class": "xid145"}, breakfixID: 231},
		{hostname: "notintopo-T03", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-6 * time.Hour), tags: map[string]string{"triage_class": "xid145"}, breakfixID: 232},
	}

	for _, data := range testData {
		_, err := env.Pool.Exec(ctx, `
			INSERT INTO node_history (created_at, occurred_at, hostname, workflow_id, run_id, event_type, tags, breakfix_id, cluster_id)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		`, data.occurredAt, data.occurredAt, data.hostname, "test-workflow", "test-run", data.eventType, data.tags, data.breakfixID, "test-cluster")
		if err != nil {
			return err
		}
	}

	return nil
}

func insertDomainRecidivismTestData(t *testing.T, env *TestEnvironment, baseTime time.Time) error {
	ctx := context.Background()
	t.Log("Inserting test data for domain recidivism testing")

	testData := []struct {
		hostname   string
		eventType  string
		occurredAt time.Time
		tags       map[string]string
		breakfixID int
	}{
		// nvl72001 domain: 6 failures across 3 nodes (recidivist with threshold 5)
		{hostname: "nvl72001-T01", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-48 * time.Hour), tags: map[string]string{"triage_class": "xid145"}, breakfixID: 100},
		{hostname: "nvl72001-T01", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-36 * time.Hour), tags: map[string]string{"triage_class": "xid145"}, breakfixID: 101},
		{hostname: "nvl72001-T02", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-24 * time.Hour), tags: map[string]string{"triage_class": "route_unhealthy"}, breakfixID: 102},
		{hostname: "nvl72001-T02", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-12 * time.Hour), tags: map[string]string{"triage_class": "xid145"}, breakfixID: 103},
		{hostname: "nvl72001-T03", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-6 * time.Hour), tags: map[string]string{"triage_class": "xid145"}, breakfixID: 104},
		{hostname: "nvl72001-T03", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-2 * time.Hour), tags: map[string]string{"triage_class": "route_unhealthy"}, breakfixID: 105},

		// nvl72002 domain: 2 failures (not recidivist with threshold 5)
		{hostname: "nvl72002-T01", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-24 * time.Hour), tags: map[string]string{"triage_class": "xid149"}, breakfixID: 110},
		{hostname: "nvl72002-T02", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-12 * time.Hour), tags: map[string]string{"triage_class": "xid149"}, breakfixID: 111},

		// nvl72003 domain: 4 xid145 failures + 1 xid149 (recidivist for xid145 class with threshold 3)
		{hostname: "nvl72003-T01", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-48 * time.Hour), tags: map[string]string{"triage_class": "xid145"}, breakfixID: 120},
		{hostname: "nvl72003-T01", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-36 * time.Hour), tags: map[string]string{"triage_class": "xid145"}, breakfixID: 121},
		{hostname: "nvl72003-T02", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-24 * time.Hour), tags: map[string]string{"triage_class": "xid145"}, breakfixID: 122},
		{hostname: "nvl72003-T02", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-12 * time.Hour), tags: map[string]string{"triage_class": "xid145"}, breakfixID: 123},
		{hostname: "nvl72003-T03", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-6 * time.Hour), tags: map[string]string{"triage_class": "xid149"}, breakfixID: 124},

		// nvl72004 domain: testing time window (1 old + 2 recent)
		{hostname: "nvl72004-T01", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-48 * time.Hour), tags: map[string]string{"triage_class": "xid145"}, breakfixID: 130},
		{hostname: "nvl72004-T01", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-18 * time.Hour), tags: map[string]string{"triage_class": "xid145"}, breakfixID: 131},
		{hostname: "nvl72004-T02", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-6 * time.Hour), tags: map[string]string{"triage_class": "xid145"}, breakfixID: 132},

		// nvl72005 domain: 5 failures from SAME node (tests unique_nodes threshold)
		{hostname: "nvl72005-T01", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-48 * time.Hour), tags: map[string]string{"triage_class": "xid145"}, breakfixID: 140},
		{hostname: "nvl72005-T01", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-36 * time.Hour), tags: map[string]string{"triage_class": "xid145"}, breakfixID: 141},
		{hostname: "nvl72005-T01", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-24 * time.Hour), tags: map[string]string{"triage_class": "xid145"}, breakfixID: 142},
		{hostname: "nvl72005-T01", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-12 * time.Hour), tags: map[string]string{"triage_class": "xid145"}, breakfixID: 143},
		{hostname: "nvl72005-T01", eventType: history.ENTERED_BREAKFIX, occurredAt: baseTime.Add(-6 * time.Hour), tags: map[string]string{"triage_class": "xid145"}, breakfixID: 144},
	}

	for _, data := range testData {
		_, err := env.Pool.Exec(ctx, `
			INSERT INTO node_history (created_at, occurred_at, hostname, workflow_id, run_id, event_type, tags, breakfix_id, cluster_id)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		`, data.occurredAt, data.occurredAt, data.hostname, "test-workflow", "test-run", data.eventType, data.tags, data.breakfixID, "test-cluster")
		if err != nil {
			return err
		}
	}

	return nil
}

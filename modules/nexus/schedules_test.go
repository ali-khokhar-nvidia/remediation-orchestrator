// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus

import (
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexuslifecycle"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
)

func TestReconciliationScheduleIsPassiveAndIndependentOfServiceAllowlist(t *testing.T) {
	for _, cfg := range []ModuleConfig{{}, {Services: []nexuslifecycle.Service{{Endpoint: testEndpoint, Name: testService}}}} {
		m := &Module{policy: &cfg}
		specs := m.ScheduleSpecs("main-queue")
		if len(specs) != 1 {
			t.Fatalf("schedules=%+v", specs)
		}
		spec := specs[0]
		action, ok := spec.Action.(*client.ScheduleWorkflowAction)
		if !ok || action.Workflow != MaintenanceWorkflow || action.TaskQueue != "main-queue" || len(action.Args) != 0 {
			t.Fatalf("action=%+v", spec.Action)
		}
		if spec.ID != nexuslifecycle.ScheduleID || !spec.TriggerImmediately || spec.Overlap != enums.SCHEDULE_OVERLAP_POLICY_SKIP || len(spec.Spec.Intervals) != 1 || spec.Spec.Intervals[0].Every != 5*time.Minute {
			t.Fatalf("schedule=%+v", spec)
		}
	}
}

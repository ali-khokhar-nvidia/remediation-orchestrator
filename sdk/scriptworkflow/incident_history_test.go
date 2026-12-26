// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptworkflow

import (
	"errors"
	"strings"
	"testing"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

func TestIncidentHistoryGuardStopsBeforeExternalCall(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.SetCurrentHistorySize(temporalutil.HistoryByteBudget)
	called := false
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		if err := incidentHistoryGuard(ctx, "nico.dpu_power", nil, nil, ""); err != nil {
			return err
		}
		called = true
		return nil
	})
	if called || env.GetWorkflowError() == nil || !strings.Contains(env.GetWorkflowError().Error(), "retain the durable claim") {
		t.Fatalf("external call=%v error=%v", called, env.GetWorkflowError())
	}
}

func TestIncidentEscalationPreventsFailureHandlerResubmission(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	resubmitted := false
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		ctx = temporalutil.WithIncidentSafety(ctx)
		temporalutil.EscalateIncident(ctx, errors.New("accepted action response lost"))
		if err := incidentHistoryGuard(ctx, "nico.dpu_reprovision_set", nil, nil, ""); err != nil {
			return err
		}
		resubmitted = true
		return nil
	})
	if resubmitted || env.GetWorkflowError() == nil || !strings.Contains(env.GetWorkflowError().Error(), "retain claim") {
		t.Fatalf("resubmitted=%v error=%v", resubmitted, env.GetWorkflowError())
	}
}

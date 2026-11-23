// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus_test

import (
	"context"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
	"go.temporal.io/sdk/client"
	temporallog "go.temporal.io/sdk/log"
)

// Replay captured histories through the final return and following timer; merely
// accepting a history prefix can miss a changed command sequence later in a run.
func replayNexusWorkflow(t *testing.T, ctx context.Context, env *TestEnvironment, run client.WorkflowRun, function string, opts ...scriptworkflow.ReplayerOption) {
	t.Helper()
	if env.Config.UseDynamicModuleLoading {
		opts = append([]scriptworkflow.ReplayerOption{scriptworkflow.WithReplayRuntimeBuilder(env.RuntimeBuilder())}, opts...)
	}
	analysis, err := scriptworkflow.ReplayAndAnalyze(ctx, env.TemporalService.GetClient(), temporallog.NewStructuredLogger(env.logger), env.Runtime, run.GetID(), run.GetRunID(), opts...)
	if err != nil {
		t.Fatalf("replay %s: %v", function, err)
	}
	defer func() {
		if closeErr := analysis.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	}()
	calls, err := analysis.FunctionCalls()
	if err != nil {
		t.Fatal(err)
	}
	for _, call := range calls {
		if call.FunctionName == function && call.Error == nil && len(call.ReturnValues) == 1 && call.ReturnValues[0] == "finished" {
			return
		}
	}
	t.Fatalf("replay did not reach %s's final return", function)
}

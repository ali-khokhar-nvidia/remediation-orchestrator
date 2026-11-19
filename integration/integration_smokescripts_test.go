// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"testing"
	"testing/fstest"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/onboarding"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/smokescripts"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

// TestSmokeScript_ServedFromEmbedRunsOnWorker covers the end-to-end embed seam:
// a smoke-test script that exists ONLY in the embedded overlay -- never added to
// the script-store DB -- is dispatched through the real onboarding dispatcher
// and the worker loads and runs it, returning its result.
//
// Dispatching via temporalSmokeTestDispatcher (rather than calling
// core.ExecuteWorkflow directly) exercises the production pinning path
// (ScriptID + SkipIndexing). The dispatcher's pinning is asserted directly in
// the onboarding unit test; here we prove the embed-only script executes.
func TestSmokeScript_ServedFromEmbedRunsOnWorker(t *testing.T) {
	const moduleName = "embed_seam_test"
	const scriptName = "embed_seam_test.star"
	// Register before NewTestEnvironment so the harness's smokescripts overlay
	// (built during initialize) picks it up. The script is self-contained and is
	// deliberately never persisted to the DB.
	modules.RegisterSmokeTestScripts(moduleName, fstest.MapFS{
		scriptName: &fstest.MapFile{Data: []byte("def smoke():\n    \"\"\"Run the workflow.\n\n    Returns:\n        dict: workflow result.\n    \"\"\"\n    return {\"passed\": True}\n\nregister_workflow(smoke)\n")},
	})

	env := NewTestEnvironment(t)

	dispatcher := onboarding.NewTemporalSmokeTestDispatcher(env.TemporalWorker.TaskQueue(), env.Maestro)
	const workflowID = "embed-seam-test-wf"
	// The overlay keys embedded scripts by module-scoped name, and the real
	// runner dispatches with that scoped name; do the same here so the pinned
	// ID resolves to this module's script.
	scopedScript := smokescripts.ScopedName(moduleName, scriptName)
	execution, err := dispatcher.ExecuteScript(env.Context(), scopedScript, "smoke", workflowID, tenant.ConfigRef{}, map[string]any{})
	if err != nil {
		t.Fatalf("ExecuteScript() error = %v", err)
	}
	attachedExecution, err := dispatcher.ExecuteScript(env.Context(), scopedScript, "smoke", workflowID, tenant.ConfigRef{}, map[string]any{})
	if err != nil {
		t.Fatalf("second ExecuteScript() error = %v", err)
	}
	if attachedExecution != execution {
		t.Fatalf("second ExecuteScript() execution = %+v, want existing %+v", attachedExecution, execution)
	}

	run := env.TemporalService.GetClient().GetWorkflow(env.Context(), execution.WorkflowID, execution.RunID)
	if err := run.Get(env.Context(), nil); err != nil {
		t.Fatalf("smoke workflow did not complete (embed-only script failed to load/run on the worker): %v", err)
	}

	var result map[string]any
	if err := env.QueryWorkflow(execution.WorkflowID, execution.RunID, "smoke", &result); err != nil {
		t.Fatalf("QueryWorkflow() error = %v", err)
	}
	if passed, _ := result["passed"].(bool); !passed {
		t.Errorf("smoke result = %v, want passed=true", result)
	}
}

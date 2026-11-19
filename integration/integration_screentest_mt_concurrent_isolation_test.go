// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// concurrentPassAllValidator is a side-effect-free pass-all validator. The Args
// docstring is load-bearing: validator arg types are parsed from it
// (scriptrt.NewArgTypes), and the phase runner only passes the arguments the
// entrypoint declares. Omit it and node_group is never bound, so the validator
// is invoked with no arguments and fails on entry.
const concurrentPassAllValidator = `
def validate_group(node_group):
    """Pass-all validator.

    Args:
        node_group: screentest.NodeGroup, the group of nodes to validate.

    Returns:
        dict: the validation result.
    """
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "/tmp/test.log",
        "known_bad_nodes": {},
        "non_fatal_errors": [],
    }

validator = register_workflow(validate_group)
screentest.validator(validator)
`

// TestScreentestMT_ConcurrentRunsNoCrossTenantInterference starts two different
// tenants' screen-test orchestrations at the same time, both selecting the SAME
// node hostname, and asserts both reach COMPLETED.
//
// This is the "two tenants running screen tests simultaneously" scenario: it
// combines the concurrency dimension (both runs execute at once, contending for
// resources) with the multi-tenant dimension (distinct tenants over one
// dynamic-loader deployment). The interference surfaces the audit called out are
// each exercised:
//   - Node locks: node registry rows and the lock table are tenant-scoped, so a
//     correctly keyed lock lets both tenants hold "shared-node01" at once. Were
//     the lock table global rather than tenant-keyed, the two concurrent runs
//     competing for that name would block one another and one would never reach
//     COMPLETED within the poll window.
//   - Workflow IDs: the tenant-prefixed IDs must not collide on the shared
//     logical name / node.
//   - Per-tenant module cache: each run resolves its own dynamically-loaded
//     screentest module concurrently; a run reaching COMPLETED proves its
//     construction did not get a sibling tenant's modules.
func TestScreentestMT_ConcurrentRunsNoCrossTenantInterference(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t, WithDynamicModuleLoading())

	const (
		scriptName = "mt_concurrent_validator.star"
		sharedNode = "shared-node01"
	)

	tenants := []struct {
		id   string
		uuid uuid.UUID
	}{
		{id: "tenant-a"},
		{id: "tenant-b"},
	}
	for i := range tenants {
		tenants[i].uuid = registerScreentestTenant(t, env, tenants[i].id, screentestTenantTOML)
		if err := env.AddScriptWithTenant(scriptName, concurrentPassAllValidator, tenants[i].uuid.String()); err != nil {
			t.Fatalf("upload validator for %s: %v", tenants[i].id, err)
		}
		// Both tenants deliberately seed the SAME hostname; each gets its own
		// tenant-scoped registry row, so a tenant-keyed lock table lets both hold
		// it concurrently.
		SeedRegistryNodesForTenant(t, env, tenants[i].uuid, sharedNode)
	}

	wfClient := env.TemporalService.GetClient()

	// Dispatch both concurrently to maximize execution overlap. t.Fatalf is not
	// legal off the test goroutine, so the goroutines only capture (run, err) and
	// every assertion runs after the barrier.
	runs := make([]client.WorkflowRun, len(tenants))
	errs := make([]error, len(tenants))
	var wg sync.WaitGroup
	for i := range tenants {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx := tenantcontext.WithTenantUUIDInContext(env.ctx, tenants[i].uuid.String())
			ctx = tenantcontext.WithTenantIDInContext(ctx, tenants[i].id)
			runs[i], errs[i] = env.TenantWorkflowExecutor.Execute(
				ctx,
				wfClient,
				workflowexec.TenantStartRequest{
					ID:      workflowexec.LogicalID("mt-concurrent-" + tenants[i].id),
					Options: client.StartWorkflowOptions{TaskQueue: core.ScriptWorkflowName},
				},
				screentest.ScreenTestOrchestrationWorkflowName,
				screentest.ScreenTestOptions{
					NodeSelection:    &screentest.NodeSelectionConfig{ExplicitNodes: []string{sharedNode}},
					MaxParallelTests: 1,
					SieveConfig:      &screentest.SieveConfig{SieveEnabled: true, MinimumGroupSize: 1},
					EntrypointName:   "screen_test_validate_group",
					ScriptName:       scriptName,
					Tags:             []string{"mt-concurrent"},
				},
			)
		}(i)
	}
	wg.Wait()

	for i := range tenants {
		if errs[i] != nil {
			t.Fatalf("dispatch orchestrator for %s: %v", tenants[i].id, errs[i])
		}
		run := runs[i]
		t.Cleanup(func() { _ = wfClient.CancelWorkflow(context.Background(), run.GetID(), run.GetRunID()) })
	}

	// Tenant-prefixed, collision-free workflow IDs on the shared logical name.
	for i, tn := range tenants {
		want := tn.id + ":" + tn.uuid.String() + ":mt-concurrent-" + tn.id
		if runs[i].GetID() != want {
			t.Fatalf("%s workflow ID = %q, want %q", tn.id, runs[i].GetID(), want)
		}
	}
	if runs[0].GetID() == runs[1].GetID() {
		t.Fatalf("concurrent runs collided on workflow ID %q", runs[0].GetID())
	}

	// Both reach COMPLETED despite competing for the same node name concurrently:
	// proves the lock table is tenant-keyed and per-tenant module construction ran
	// without cross-talk. A global lock would strand one run short of COMPLETED.
	for i, tn := range tenants {
		runID := runs[i].GetRunID()
		pollUntilConcurrent(t, "concurrent orchestration never reached COMPLETED for "+tn.id, func() bool {
			// Tenant-scoped read: env.ctx carries no tenant and would otherwise
			// resolve to the default tenant and never see this run.
			tenantCtx := tenantcontext.WithTenantUUIDInContext(env.ctx, tn.uuid.String())
			r, err := screentest.GetScreenTestRun(tenantCtx, env.Pool, runID)
			if err != nil {
				return false
			}
			switch r.Status {
			case screentest.ScreenTestRunStatusCompleted:
				return true
			case screentest.ScreenTestRunStatusFailed,
				screentest.ScreenTestRunStatusCanceled,
				screentest.ScreenTestRunStatusTerminated,
				screentest.ScreenTestRunStatusTimedOut:
				t.Fatalf("concurrent orchestration for %s ended in %s, want COMPLETED", tn.id, r.Status)
			}
			return false
		})
	}
}

func pollUntilConcurrent(t *testing.T, timeoutMsg string, check func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	ticker := time.NewTicker(150 * time.Millisecond)
	defer ticker.Stop()
	for {
		if check() {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal(timeoutMsg)
		case <-ticker.C:
		}
	}
}

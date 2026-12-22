// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nautobot

import (
	"context"
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/pgxstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

func TestTargetFilterUsesRegistrationRuntime(t *testing.T) {
	logger := slogt.New(t)
	pg := dbtest.NewTestPostgres(t)
	store, cleanup, err := pgxstore.NewPGXStore(t.Context(), pg.ConnectionURL, scriptrt.NewRuntime(logger), logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cleanup)

	// Resolve the tenant runtime once when loading each entrypoint. A second
	// lookup during filtering could return a different configuration.
	runtimes := make(map[string]*scriptrt.Runtime)
	lookups := make(map[string]int)
	resolve := func(_ context.Context, id string) (*scriptrt.Runtime, error) {
		lookups[id]++
		if runtimes[id] == nil || lookups[id] > 1 {
			return nil, fmt.Errorf("unexpected runtime lookup %d for tenant %s", lookups[id], id)
		}
		return runtimes[id], nil
	}
	store.SetTenantRuntimeBuilder(resolve)
	acts := &nautobotActivities{}

	// Both tenants register the same script and entrypoint names, but only
	// the tenant that loaded the script knows its Filterable type.
	ids := map[string]string{"east": uuid.NewString(), "west": uuid.NewString()}
	for alias, id := range ids {
		ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), id)
		if _, err = store.Pool().Exec(ctx, "INSERT INTO tenants (uuid,id,status) VALUES ($1,$2,'active')", id, alias); err != nil {
			t.Fatal(err)
		}
		rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(
			scriptrt.WithBuiltin(workflows.NewModule(nil)),
			scriptrt.WithModule(alias, &Module{}),
		))
		runtimes[id] = rt
		script, addErr := store.AddNewScript(ctx, "repair.star", fmt.Sprintf(`
def repair():
    pass

def check(target):
    """Check a target.

    Args:
        target: %[1]s.Filterable, An inventory object.
    """
    return target.name == "%[1]s"

wf = register_workflow(repair)
%[1]s.on_target("watch", wf, check)
`, alias), "test")
		if addErr != nil {
			t.Fatal(addErr)
		}
		session, loadErr := rt.LoadScript(script)
		if loadErr != nil {
			t.Fatal(loadErr)
		}
		ep, getErr := session.GetEntrypoint(targetCallbackEntrypointType, "watch")
		if getErr != nil {
			t.Fatal(getErr)
		}
		if err = store.AddOrUpdateEntrypoint(ctx, ep); err != nil {
			t.Fatal(err)
		}
	}

	loaded := make(map[string][]*scriptrt.Entrypoint)
	for alias, id := range ids {
		ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), id)
		entries, loadErr := store.GetLatestEntrypoints(ctx, targetCallbackEntrypointType)
		if loadErr != nil || len(entries) != 1 || lookups[id] != 1 {
			t.Fatalf("%s: got %d entries and %d runtime lookups, want one each: %v", alias, len(entries), lookups[id], loadErr)
		}
		loaded[alias] = entries
	}
	if loaded["east"][0].ScriptID() == loaded["west"][0].ScriptID() {
		t.Fatal("both tenants saw the same script")
	}

	targets := map[string]Filterable{"east": {Id: "east", Name: "east"}, "west": {Id: "west", Name: "west"}}
	for _, alias := range []string{"east", "west", "east", "west"} {
		var suite testsuite.WorkflowTestSuite
		env := suite.NewTestActivityEnvironment()
		ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), ids[alias])
		env.SetWorkerOptions(worker.Options{BackgroundActivityContext: ctx})
		run := func(ctx context.Context) error {
			matches, errs := acts.processCallbacksForFilterables(ctx, targets, loaded[alias])
			if len(errs) != 0 {
				return fmt.Errorf("filtering targets: %v", errs)
			}
			if len(matches) != 1 || len(matches[alias]) != 1 || matches[alias][0] != loaded[alias][0] {
				return fmt.Errorf("expected only %s, got %v", alias, matches)
			}
			return nil
		}
		env.RegisterActivity(run)
		if _, err = env.ExecuteActivity(run); err != nil {
			t.Fatal(err)
		}
		if got := lookups[ids[alias]]; got != 1 {
			t.Fatalf("%s: got %d runtime lookups, want one", alias, got)
		}
	}
}

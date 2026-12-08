// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package core

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

func TestCoordinatorRuntimeResolution(t *testing.T) {
	for _, tc := range []struct {
		name         string
		version      workflow.Version
		noCallback   bool
		noResolver   bool
		resolveError bool
		wantResolved bool
	}{
		{name: "tenant callback", version: 1, wantResolved: true},
		{name: "old history", version: workflow.DefaultVersion},
		{name: "barrier without callback", noCallback: true},
		{name: "static runtime", noResolver: true},
		{name: "runtime error", version: 1, resolveError: true, wantResolved: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules())
			scopes := trackScriptScopes(rt)
			m := &Maestro{Runtime: rt}
			ref := tenant.ConfigRef{ConfigID: 7, ConfigSHA: "test-config-sha"}
			resolved := false
			resolve := func(ctx workflow.Context, gotRef tenant.ConfigRef) (workflow.Context, *scriptrt.Runtime, error) {
				resolved = true
				if gotRef != ref {
					t.Errorf("config ref = %+v, want %+v", gotRef, ref)
				}
				if tc.resolveError {
					return ctx, nil, errors.New("test runtime failure")
				}
				return ctx, rt, nil
			}
			if tc.noResolver {
				resolve = nil
			}
			args := CoordinatorWorkflowArgs{ExpectedAcks: 1, AckTimeout: time.Second, ConfigRef: ref}
			if !tc.noCallback {
				args.CoordinatorScriptName = "callback.star"
				args.CoordinatorFunctionName = "on_event"
				if !tc.noResolver {
					env.OnGetVersion("coordinator-dynamic-module-loading", workflow.DefaultVersion, workflow.Version(1)).Return(tc.version)
				}
			}
			loaded := false
			env.RegisterActivityWithOptions(func(context.Context, scriptserverGetLatestScriptActivityArgs) (*scriptserverGetLatestScriptActivityResult, error) {
				loaded = true
				return &scriptserverGetLatestScriptActivityResult{Script: &scriptrt.Script{
					Name: "callback.star",
					Contents: `
def on_event(event):
    """Handle a coordinator event.

    Args:
        event: dict[string:any], coordinator phase payload.
    """
    return None
`,
				}}, nil
			}, activity.RegisterOptions{Name: scriptserverGetLatestScriptActivity})
			env.RegisterActivityWithOptions(func(context.Context, scriptserverResolveDependencyScriptsActivityArgs) (*scriptserverResolveDependencyScriptsActivityResult, error) {
				return &scriptserverResolveDependencyScriptsActivityResult{}, nil
			}, activity.RegisterOptions{Name: scriptserverResolveDependencyScriptsActivity})
			env.ExecuteWorkflow(m.GetCoordinatorWorkflowDefinition(resolve), args)
			err := env.GetWorkflowError()
			if tc.resolveError {
				if err == nil || !strings.Contains(err.Error(), "resolve coordinator runtime: test runtime failure") {
					t.Fatalf("workflow error = %v, want runtime resolution error", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if resolved != tc.wantResolved {
				t.Errorf("resolved = %v, want %v", resolved, tc.wantResolved)
			}
			if loaded && scopes.roots != 1 {
				t.Errorf("callback root scopes = %d, want 1", scopes.roots)
			}
			if wantLoaded := !tc.noCallback && !tc.resolveError; loaded != wantLoaded {
				t.Errorf("callback loaded = %v, want %v", loaded, wantLoaded)
			}
		})
	}
}

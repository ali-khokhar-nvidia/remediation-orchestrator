// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptworkflow

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// TestGetDynamicConfig_ForwardsConfigRef guards the worker-side half of the
// onboarding smoke-test pin: the activity must pass the pinned ConfigRef
// through to the fetcher so the runtime is built from the draft config rather
// than the tenant's active config. A regression here would leave the
// dispatch-time test green while execution silently fell back to active config.
func TestGetDynamicConfig_ForwardsConfigRef(t *testing.T) {
	var gotTenantID string
	var gotRef tenant.ConfigRef
	swa := &scriptWorkflowActivities{
		dynamicConfigFetcher: func(_ context.Context, tenantID string, ref tenant.ConfigRef) (string, error) {
			gotTenantID = tenantID
			gotRef = ref
			return "[modules.ssh]\n", nil
		},
	}

	wantRef := tenant.ConfigRef{ConfigID: 31, ConfigSHA: "abc123"}
	res, err := swa.getDynamicConfig(context.Background(), getDynamicConfigArgs{TenantID: "tenant-x", ConfigRef: wantRef})
	if err != nil {
		t.Fatalf("getDynamicConfig() error = %v", err)
	}
	if gotTenantID != "tenant-x" {
		t.Errorf("fetcher tenantID = %q, want tenant-x", gotTenantID)
	}
	if gotRef != wantRef {
		t.Errorf("fetcher ConfigRef = %+v, want %+v (pinned ref must reach the worker fetch)", gotRef, wantRef)
	}
	if res.ConfigTOML != "[modules.ssh]\n" {
		t.Errorf("ConfigTOML = %q, want the fetched draft config", res.ConfigTOML)
	}
}

func TestResolveRuntime(t *testing.T) {
	for _, tc := range []struct {
		name      string
		tenantID  string
		static    bool
		fetchFail bool
		buildFail bool
		wantBuild bool
		wantError string
	}{
		{name: "tenant", tenantID: "tenant-a", wantBuild: true},
		{name: "default name", tenantID: tenant.DefaultTenantID},
		{name: "default UUID", tenantID: tenant.DefaultTenantUUID.String()},
		{name: "no tenant"},
		{name: "static", tenantID: "tenant-a", static: true},
		{name: "fetch failure", tenantID: "tenant-a", fetchFail: true, wantError: "failed to get dynamic config"},
		{name: "build failure", tenantID: "tenant-a", buildFail: true, wantBuild: true, wantError: "failed to build tenant runtime"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			base := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules())
			dynamic := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules())
			ref := tenant.ConfigRef{ConfigID: 7, ConfigSHA: "test-config-sha"}
			built := false
			fetched := false
			wr := &WorkflowRunner{Runtime: base}
			if !tc.static {
				fetch := func(_ context.Context, args getDynamicConfigArgs) (*getDynamicConfigResult, error) {
					fetched = true
					wantTenant := tc.tenantID
					if wantTenant == "" {
						wantTenant = tenant.DefaultTenantID
					}
					if args.TenantID != wantTenant || args.ConfigRef != ref {
						return nil, temporal.NewNonRetryableApplicationError("wrong tenant or config ref", "test", nil)
					}
					if tc.fetchFail {
						return nil, temporal.NewNonRetryableApplicationError("config unavailable", "test", nil)
					}
					return &getDynamicConfigResult{ConfigTOML: "tenant config"}, nil
				}
				env.RegisterActivityWithOptions(fetch, activity.RegisterOptions{Name: "scriptserver/get_dynamic_config"})
				wr.getDynamicConfigFn = temporalutil.NewExecuteActivityFunc("scriptserver", "get_dynamic_config", fetch, temporalutil.DefaultFastTimeout)
				wr.runtimeBuilder = func(config string) (*scriptrt.Runtime, error) {
					built = true
					if tc.buildFail || config != "tenant config" {
						return nil, fmt.Errorf("cannot build runtime from %q", config)
					}
					return dynamic, nil
				}
			}
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				ctx = tenantcontext.WithTenantUUID(ctx, tc.tenantID)
				ctx, rt, err := wr.ResolveRuntime(ctx, ref)
				if err != nil {
					return err
				}
				wantRuntime := base
				if tc.wantBuild {
					wantRuntime = dynamic
				}
				if rt != wantRuntime {
					return fmt.Errorf("wrong runtime selected")
				}
				if !tc.static {
					info, ok := tenant.WorkflowTenantInfoFromContext(ctx)
					if !ok || info.ConfigRef != ref || info.ConfigTOML != "tenant config" {
						return fmt.Errorf("tenant configuration missing from workflow context")
					}
				}
				return nil
			})
			err := env.GetWorkflowError()
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("error = %v, want %q", err, tc.wantError)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if built != tc.wantBuild || fetched == tc.static {
				t.Errorf("built = %v, fetched = %v; want built = %v, fetched = %v", built, fetched, tc.wantBuild, !tc.static)
			}
		})
	}
}

func TestResolveRuntime_PinnedRefBypassesTenantCache(t *testing.T) {
	for _, tc := range []struct {
		name         string
		ref          tenant.ConfigRef
		wantCached   bool
		wantUncached bool
	}{
		{
			name:       "zero ConfigRef uses tenant-keyed cached builder",
			ref:        tenant.ConfigRef{},
			wantCached: true,
		},
		{
			name:         "pinned ConfigRef bypasses tenant cache and uses uncached builder",
			ref:          tenant.ConfigRef{ConfigID: 42, ConfigSHA: "draft-sha"},
			wantUncached: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			base := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules())
			cachedRT := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules())
			uncachedRT := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules())

			fetch := func(_ context.Context, args getDynamicConfigArgs) (*getDynamicConfigResult, error) {
				return &getDynamicConfigResult{ConfigTOML: "tenant config"}, nil
			}
			env.RegisterActivityWithOptions(fetch, activity.RegisterOptions{Name: "scriptserver/get_dynamic_config"})

			var (
				calledCached   bool
				calledUncached bool
				gotTenantID    string
				gotConfig      string
			)
			wr := &WorkflowRunner{
				Runtime:            base,
				getDynamicConfigFn: temporalutil.NewExecuteActivityFunc("scriptserver", "get_dynamic_config", fetch, temporalutil.DefaultFastTimeout),
				runtimeBuilder: func(config string) (*scriptrt.Runtime, error) {
					calledUncached = true
					gotConfig = config
					return uncachedRT, nil
				},
				tenantRuntimeBuilder: func(tenantID, config string) (*scriptrt.Runtime, error) {
					calledCached = true
					gotTenantID = tenantID
					gotConfig = config
					return cachedRT, nil
				},
			}

			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				ctx = tenantcontext.WithTenantUUID(ctx, "tenant-uuid-1")
				_, rt, err := wr.ResolveRuntime(ctx, tc.ref)
				if err != nil {
					return err
				}
				wantRT := uncachedRT
				if tc.wantCached {
					wantRT = cachedRT
				}
				if rt != wantRT {
					return fmt.Errorf("got runtime %p, want %p", rt, wantRT)
				}
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("ResolveRuntime workflow error = %v", err)
			}
			if calledCached != tc.wantCached || calledUncached != tc.wantUncached {
				t.Fatalf("calledCached=%v calledUncached=%v, want cached=%v uncached=%v",
					calledCached, calledUncached, tc.wantCached, tc.wantUncached)
			}
			if gotConfig != "tenant config" {
				t.Fatalf("builder config = %q, want %q", gotConfig, "tenant config")
			}
			if tc.wantCached && gotTenantID != "tenant-uuid-1" {
				t.Fatalf("tenantRuntimeBuilder tenantID = %q, want %q", gotTenantID, "tenant-uuid-1")
			}
		})
	}
}

func TestNewWorkflowRunner_WithTenantRuntimeBuilderValidation(t *testing.T) {
	base := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules())
	st := mockstore.NewMockStore(mockstore.MockStoreData{})
	fetcher := func(_ context.Context, _ string, _ tenant.ConfigRef) (string, error) { return "", nil }
	uncachedBuilder := func(_ string) (*scriptrt.Runtime, error) { return base, nil }
	cachedBuilder := func(_, _ string) (*scriptrt.Runtime, error) { return base, nil }

	if _, err := NewWorkflowRunner(base, st, "", worker.NewMockWorker(), fetcher, nil, WithTenantRuntimeBuilder(cachedBuilder)); err == nil {
		t.Fatal("NewWorkflowRunner with nil runtimeBuilder and WithTenantRuntimeBuilder succeeded, want error")
	}
	if _, err := NewWorkflowRunner(base, st, "", worker.NewMockWorker(), nil, uncachedBuilder, WithTenantRuntimeBuilder(cachedBuilder)); err == nil {
		t.Fatal("NewWorkflowRunner with nil dynamicConfigFetcher and WithTenantRuntimeBuilder succeeded, want error")
	}
	if _, err := NewWorkflowRunnerForReplayer(base, nil, withRuntimeBuilder(uncachedBuilder), WithTenantRuntimeBuilder(cachedBuilder)); err == nil {
		t.Fatal("NewWorkflowRunnerForReplayer with WithTenantRuntimeBuilder succeeded, want error")
	}
}

type testEnvWorker struct {
	worker.Worker
	env *testsuite.TestWorkflowEnvironment
}

func (w *testEnvWorker) RegisterActivity(activityName string, act any) {
	w.env.RegisterActivityWithOptions(act, activity.RegisterOptions{Name: activityName})
}

func newProbeRuntime(t *testing.T, label string, executed *string) *scriptrt.Runtime {
	t.Helper()
	mod := scriptrt.ModuleFunc("test probe module", func() scriptrt.StarDict {
		return scriptrt.StarDict{
			"register": scriptrt.MakeStarFn(
				"Registers a workflow.",
				[]scriptrt.Param{{Name: "fn", Doc: "Workflow function."}},
				nil,
				func(d *scriptrt.Declarer, fn *starlark.Function) error {
					_, err := d.Workflow(fn, nil, nil, nil, nil, 0)
					return err
				},
			),
			"mark": scriptrt.MakeStarFn(
				"Marks execution.",
				nil,
				nil,
				func(_ workflow.Context) error {
					*executed = label
					return nil
				},
			),
		}
	})
	return scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("probe", mod)))
}

func TestGetScriptWorkflowDefinition_WithTenantRuntimeBuilder(t *testing.T) {
	for _, tc := range []struct {
		name         string
		ref          tenant.ConfigRef
		wantExecuted string
		wantCached   bool
		wantUncached bool
	}{
		{
			name:         "active run uses tenantRuntimeBuilder",
			ref:          tenant.ConfigRef{},
			wantExecuted: "cached",
			wantCached:   true,
		},
		{
			name:         "pinned ConfigRef uses uncached runtimeBuilder",
			ref:          tenant.ConfigRef{ConfigID: 42, ConfigSHA: "draft-sha"},
			wantExecuted: "uncached",
			wantUncached: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			st := mockstore.NewMockStore(mockstore.MockStoreData{})
			script, err := st.AddNewScript(context.Background(), "probe.star", "def run():\n    probe.mark()\nprobe.register(run)\n", "test-user")
			if err != nil {
				t.Fatalf("AddNewScript: %v", err)
			}

			var executed, gotTenantID, gotConfig string
			var calledCached, calledUncached bool
			baseRT := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules())
			cachedRT := newProbeRuntime(t, "cached", &executed)
			uncachedRT := newProbeRuntime(t, "uncached", &executed)

			fetcher := func(_ context.Context, _ string, _ tenant.ConfigRef) (string, error) {
				return "tenant config", nil
			}
			uncachedBuilder := func(config string) (*scriptrt.Runtime, error) {
				calledUncached = true
				gotConfig = config
				return uncachedRT, nil
			}
			cachedBuilder := func(tenantID, config string) (*scriptrt.Runtime, error) {
				calledCached = true
				gotTenantID = tenantID
				gotConfig = config
				return cachedRT, nil
			}

			w := &testEnvWorker{Worker: worker.NewMockWorker(), env: env}
			runner, err := NewWorkflowRunner(baseRT, st, "", w, fetcher, uncachedBuilder, WithTenantRuntimeBuilder(cachedBuilder))
			if err != nil {
				t.Fatalf("NewWorkflowRunner: %v", err)
			}
			scriptWf := runner.GetScriptWorkflowDefinition()
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				ctx = tenantcontext.WithTenantUUID(ctx, "tenant-uuid-1")
				return scriptWf(ctx, &core.ScriptWorkflowArgs{
					ScriptID:     script.ID,
					FunctionName: "run",
					FunctionArgs: &scriptrt.Args{},
					ConfigRef:    tc.ref,
					SkipIndexing: true,
				})
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("workflow error = %v", err)
			}
			if executed != tc.wantExecuted {
				t.Fatalf("executed runtime = %q, want %q", executed, tc.wantExecuted)
			}
			if calledCached != tc.wantCached || calledUncached != tc.wantUncached {
				t.Fatalf("calledCached=%v calledUncached=%v, want cached=%v uncached=%v",
					calledCached, calledUncached, tc.wantCached, tc.wantUncached)
			}
			if gotConfig != "tenant config" {
				t.Fatalf("builder config = %q, want %q", gotConfig, "tenant config")
			}
			if tc.wantCached && gotTenantID != "tenant-uuid-1" {
				t.Fatalf("tenantRuntimeBuilder tenantID = %q, want %q", gotTenantID, "tenant-uuid-1")
			}
		})
	}
}

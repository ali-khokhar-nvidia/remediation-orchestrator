// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptworkflow

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantstore"
)

// TestGetDynamicConfig_ForwardsConfigRef guards the worker-side half of the
// onboarding smoke-test pin: the activity must pass the pinned ConfigRef
// through to the fetcher so the runtime is built from the draft config rather
// than the tenant's active config. A regression here would leave the
// dispatch-time test green while execution silently fell back to active config.
func TestGetDynamicConfig_ForwardsConfigRef(t *testing.T) {
	var gotTenantID string
	var gotRef tenant.ConfigRef
	wantRef := tenant.ConfigRef{ConfigID: 31, ConfigSHA: "abc123"}
	swa := &scriptWorkflowActivities{
		dynamicConfigFetcher: func(_ context.Context, tenantID string, ref tenant.ConfigRef) (tenant.ConfigSnapshot, error) {
			gotTenantID = tenantID
			gotRef = ref
			return tenant.ConfigSnapshot{ConfigRef: ref, ConfigTOML: "[modules.ssh]\n"}, nil
		},
	}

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
	if res.ConfigRef != wantRef {
		t.Errorf("result ConfigRef = %+v, want %+v", res.ConfigRef, wantRef)
	}
}

type fakeConfigSnapshots struct {
	active, pinned *tenant.ConfigSnapshot
	activeErr      error
	gotRef         tenant.ConfigRef
}

func (f *fakeConfigSnapshots) GetDynamicConfigSnapshot(context.Context, string) (*tenant.ConfigSnapshot, error) {
	return f.active, f.activeErr
}

func (f *fakeConfigSnapshots) GetDynamicConfigSnapshotByRef(_ context.Context, _ string, ref tenant.ConfigRef) (*tenant.ConfigSnapshot, error) {
	f.gotRef = ref
	return f.pinned, nil
}

func TestNewDynamicConfigFetcher(t *testing.T) {
	active := &tenant.ConfigSnapshot{ConfigRef: tenant.ConfigRef{ConfigID: 1, ConfigSHA: "a"}, ConfigTOML: "active"}
	pinned := &tenant.ConfigSnapshot{ConfigRef: tenant.ConfigRef{ConfigID: 2, ConfigSHA: "b"}, ConfigTOML: "draft"}
	snapshots := &fakeConfigSnapshots{active: active, pinned: pinned}
	fetch := NewDynamicConfigFetcher(snapshots)

	got, err := fetch(context.Background(), "tenant-a", tenant.ConfigRef{})
	if err != nil || got != *active {
		t.Errorf("zero ref = %+v, %v; want the active snapshot", got, err)
	}
	got, err = fetch(context.Background(), "tenant-a", pinned.ConfigRef)
	if err != nil || got != *pinned || snapshots.gotRef != pinned.ConfigRef {
		t.Errorf("pinned ref = %+v, %v (asked for %+v); want the pinned snapshot", got, err, snapshots.gotRef)
	}

	snapshots.active, snapshots.activeErr = nil, fmt.Errorf("failed to get active config: %w", tenantstore.ErrConfigNotFound)
	got, err = fetch(context.Background(), "tenant-a", tenant.ConfigRef{})
	if err != nil || got != (tenant.ConfigSnapshot{}) {
		t.Errorf("no active config = %+v, %v; want an empty snapshot so the run keeps the process runtime", got, err)
	}

	snapshots.activeErr = fmt.Errorf("database unavailable")
	if _, err = fetch(context.Background(), "tenant-a", tenant.ConfigRef{}); err == nil {
		t.Error("a failed read returned no error")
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
					return &getDynamicConfigResult{ConfigTOML: "tenant config", ConfigRef: ref}, nil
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

func TestResolveRuntimeReusesTenantRuntime(t *testing.T) {
	var builds []string
	wr := &WorkflowRunner{
		Runtime: scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules()),
		runtimeBuilder: func(config string) (*scriptrt.Runtime, error) {
			builds = append(builds, config)
			return scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules()), nil
		},
	}
	resolve := func(tenantID string, configID int64, config string) *scriptrt.Runtime {
		t.Helper()
		env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
		var ref tenant.ConfigRef
		if configID != 0 {
			ref = tenant.ConfigRef{ConfigID: configID, ConfigSHA: config}
		}
		fetch := func(context.Context, getDynamicConfigArgs) (*getDynamicConfigResult, error) {
			return &getDynamicConfigResult{ConfigTOML: config, ConfigRef: ref}, nil
		}
		env.RegisterActivityWithOptions(fetch, activity.RegisterOptions{Name: "scriptserver/get_dynamic_config"})
		wr.getDynamicConfigFn = temporalutil.NewExecuteActivityFunc("scriptserver", "get_dynamic_config", fetch, temporalutil.DefaultFastTimeout)
		var rt *scriptrt.Runtime
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			var err error
			_, rt, err = wr.ResolveRuntime(tenantcontext.WithTenantUUID(ctx, tenantID), tenant.ConfigRef{})
			return err
		})
		if err := env.GetWorkflowError(); err != nil {
			t.Fatal(err)
		}
		return rt
	}

	first := resolve("tenant-a", 1, "config a")
	if resolve("tenant-a", 1, "config a") != first {
		t.Error("same tenant and config version got a second runtime")
	}
	if resolve("tenant-b", 1, "config a") == first {
		t.Error("another tenant with the same config got the first tenant's runtime")
	}
	if resolve("tenant-a", 2, "config b") == first {
		t.Error("a changed config got the runtime of the old config")
	}
	// Saves A, B, A give a new version with the TOML of the first. Its
	// placeholders must resolve again, as dispatch does for a new version.
	if resolve("tenant-a", 3, "config a") == first {
		t.Error("a new config version with an older TOML got the runtime of the older version")
	}
	// A result without a version, as recorded before results carried one, is
	// built for its run alone.
	unversioned := resolve("tenant-a", 0, "config a")
	if unversioned == first || resolve("tenant-a", 0, "config a") == unversioned {
		t.Error("a result without a config version shared a runtime")
	}
	if want := []string{"config a", "config a", "config b", "config a", "config a", "config a"}; !slices.Equal(builds, want) {
		t.Errorf("builds = %q, want %q", builds, want)
	}
}

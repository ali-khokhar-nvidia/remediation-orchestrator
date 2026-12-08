// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptworkflow

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/dsx-ai-factory/remediation-orchestrator/internal/configrefcache"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantmanager"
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
	swa := &scriptWorkflowActivities{
		dynamicConfigFetcher: func(_ context.Context, tenantID string, ref tenant.ConfigRef) (tenant.ConfigSnapshot, error) {
			gotTenantID = tenantID
			gotRef = ref
			return tenant.ConfigSnapshot{ConfigRef: ref, ConfigTOML: "[modules.ssh]\n"}, nil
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

// TestGetDynamicConfig_ReturnsResolvedRef guards the tenant runtime key: an
// unpinned run asks for no version, so the result must name the version the
// fetcher loaded. Returning the requested zero ref would leave every unpinned
// run without a key, so each would build its own runtime.
func TestGetDynamicConfig_ReturnsResolvedRef(t *testing.T) {
	active := tenant.ConfigRef{ConfigID: 5, ConfigSHA: "active-sha"}
	swa := &scriptWorkflowActivities{
		dynamicConfigFetcher: func(_ context.Context, _ string, ref tenant.ConfigRef) (tenant.ConfigSnapshot, error) {
			if ref.IsZero() {
				return tenant.ConfigSnapshot{ConfigRef: active, ConfigTOML: "active config"}, nil
			}
			return tenant.ConfigSnapshot{ConfigRef: ref, ConfigTOML: "pinned config"}, nil
		},
	}

	res, err := swa.getDynamicConfig(t.Context(), getDynamicConfigArgs{TenantID: "tenant-x"})
	if err != nil {
		t.Fatalf("unpinned getDynamicConfig() error = %v", err)
	}
	if res.ConfigRef != active || res.ConfigTOML != "active config" {
		t.Errorf("unpinned result = %+v, want the active config %+v", res, active)
	}

	pinned := tenant.ConfigRef{ConfigID: 9, ConfigSHA: "draft-sha"}
	res, err = swa.getDynamicConfig(t.Context(), getDynamicConfigArgs{TenantID: "tenant-x", ConfigRef: pinned})
	if err != nil {
		t.Fatalf("pinned getDynamicConfig() error = %v", err)
	}
	if res.ConfigRef != pinned || res.ConfigTOML != "pinned config" {
		t.Errorf("pinned result = %+v, want the pinned config %+v", res, pinned)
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
			// The loaded version differs from the requested one so the test
			// checks that the request reaches the activity and the context,
			// which child workflows inherit, while the builder gets the loaded
			// version.
			ref := tenant.ConfigRef{ConfigID: 7, ConfigSHA: "requested-sha"}
			loaded := tenant.ConfigRef{ConfigID: 8, ConfigSHA: "loaded-sha"}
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
					return &getDynamicConfigResult{ConfigTOML: "tenant config", ConfigRef: loaded}, nil
				}
				env.RegisterActivityWithOptions(fetch, activity.RegisterOptions{Name: "scriptserver/get_dynamic_config"})
				wr.getDynamicConfigFn = temporalutil.NewExecuteActivityFunc("scriptserver", "get_dynamic_config", fetch, temporalutil.DefaultFastTimeout)
				wr.runtimeBuilder = func(tenantID string, configRef tenant.ConfigRef, config string) (*scriptrt.Runtime, error) {
					built = true
					if tc.buildFail || tenantID != tc.tenantID || configRef != loaded || config != "tenant config" {
						return nil, fmt.Errorf("cannot build runtime for %q %+v from %q", tenantID, configRef, config)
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

// resolveRuntimeOnce runs ResolveRuntime for tenantID in a test workflow whose
// get_dynamic_config activity returns result.
func resolveRuntimeOnce(t *testing.T, wr *WorkflowRunner, tenantID string, result getDynamicConfigResult) *scriptrt.Runtime {
	t.Helper()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	fetch := func(context.Context, getDynamicConfigArgs) (*getDynamicConfigResult, error) {
		return &result, nil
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

// TestResolveRuntime_ZeroRefIsNotCached builds through a configrefcache.Cache,
// as the process does. A result recorded before results named their version
// decodes with a zero ref, which has no identity, so each such run builds its
// own runtime while a named version is built once.
func TestResolveRuntime_ZeroRefIsNotCached(t *testing.T) {
	cache := configrefcache.New[*scriptrt.Runtime]()
	builds := 0
	wr := &WorkflowRunner{
		Runtime: scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules()),
		runtimeBuilder: func(tenantID string, ref tenant.ConfigRef, config string) (*scriptrt.Runtime, error) {
			rt, _, err := cache.Get(tenantID, ref, func() (*scriptrt.Runtime, error) {
				builds++
				return scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules()), nil
			})
			return rt, err
		},
	}

	unversioned := getDynamicConfigResult{ConfigTOML: "tenant config"}
	first := resolveRuntimeOnce(t, wr, "tenant-a", unversioned)
	if resolveRuntimeOnce(t, wr, "tenant-a", unversioned) == first {
		t.Error("two results without a config version shared a runtime")
	}
	versioned := getDynamicConfigResult{ConfigTOML: "tenant config", ConfigRef: tenant.ConfigRef{ConfigID: 3, ConfigSHA: "sha-3"}}
	shared := resolveRuntimeOnce(t, wr, "tenant-a", versioned)
	if resolveRuntimeOnce(t, wr, "tenant-a", versioned) != shared {
		t.Error("two results with the same config version got different runtimes")
	}
	if builds != 3 {
		t.Errorf("builds = %d, want 3", builds)
	}
}

// TestResolveRuntime_NoActiveConfigUsesProcessRuntime runs the fetch the
// process wires, TenantManager.GetRuntimeConfigSnapshot, for an active tenant
// that has no active config. The run keeps the process runtime and builds
// nothing, as it did when the fetch returned only the TOML.
func TestResolveRuntime_NoActiveConfigUsesProcessRuntime(t *testing.T) {
	tenantStore := tenantstore.NewMockTenantStore()
	tenantID := "tenant-without-config"
	tnt, err := tenantStore.Create(t.Context(), &tenantstore.Tenant{
		UUID:   uuid.New(),
		ID:     &tenantID,
		Status: tenantstore.TenantStatusActive,
	})
	if err != nil {
		t.Fatal(err)
	}
	swa := &scriptWorkflowActivities{dynamicConfigFetcher: tenantmanager.NewTenantManager(tenantStore).GetRuntimeConfigSnapshot}

	base := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules())
	wr := &WorkflowRunner{
		Runtime: base,
		runtimeBuilder: func(string, tenant.ConfigRef, string) (*scriptrt.Runtime, error) {
			t.Error("a tenant without an active config built a runtime")
			return nil, fmt.Errorf("unexpected build")
		},
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(swa.getDynamicConfig, activity.RegisterOptions{Name: "scriptserver/get_dynamic_config"})
	wr.getDynamicConfigFn = temporalutil.NewExecuteActivityFunc("scriptserver", "get_dynamic_config", swa.getDynamicConfig, temporalutil.DefaultFastTimeout)
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, rt, resolveErr := wr.ResolveRuntime(tenantcontext.WithTenantUUID(ctx, tnt.UUID.String()), tenant.ConfigRef{})
		if resolveErr != nil {
			return resolveErr
		}
		if rt != base {
			return fmt.Errorf("a tenant without an active config did not get the process runtime")
		}
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}

// TestScriptWorkflow_ReplaysPreStepTwoHistory replays, with runtimeForRun, the
// history a run recorded before getDynamicConfig results named their config
// version: the version marker, then the activity whose result held only the
// TOML.
func TestScriptWorkflow_ReplaysPreStepTwoHistory(t *testing.T) {
	const workflowName = "runtime-for-run"
	base := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules())
	var builds []tenant.ConfigRef
	wr := &WorkflowRunner{
		Runtime:            base,
		getDynamicConfigFn: temporalutil.NewExecuteActivityFunc[getDynamicConfigArgs, getDynamicConfigResult]("scriptserver", "get_dynamic_config", nil, temporalutil.DefaultFastTimeout),
		runtimeBuilder: func(_ string, ref tenant.ConfigRef, _ string) (*scriptrt.Runtime, error) {
			builds = append(builds, ref)
			return base, nil
		},
	}

	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
		ctx = tenantcontext.WithTenantUUID(ctx, "tenant-a")
		if _, _, err := wr.runtimeForRun(ctx, tenant.ConfigRef{}); err != nil {
			return err
		}
		// A command after the selection makes a changed selection show as a
		// mismatch rather than as missing trailing events.
		return workflow.Sleep(ctx, time.Minute)
	}, workflow.RegisterOptions{Name: workflowName})

	if err := replayer.ReplayWorkflowHistory(temporallog.NewStructuredLogger(slogt.New(t)), preStepTwoHistory(t, workflowName)); err != nil {
		t.Fatalf("replay a history recorded before results named their config version: %v", err)
	}
	if want := []tenant.ConfigRef{{}}; !slices.Equal(builds, want) {
		t.Errorf("replay builds = %+v, want one build with a zero config ref", builds)
	}
}

// preStepTwoHistory is the history of a run whose runtime selection ran
// before getDynamicConfig results named their config version.
func preStepTwoHistory(t *testing.T, workflowName string) *historypb.History {
	t.Helper()
	const taskQueue = "runtime-for-run"
	payloads := func(values ...any) *commonpb.Payloads {
		t.Helper()
		p, err := converter.GetDefaultDataConverter().ToPayloads(values...)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	workflowTask := func(scheduled, started, completed int64) []*historypb.HistoryEvent {
		return []*historypb.HistoryEvent{
			{
				EventId: scheduled, EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
				Attributes: &historypb.HistoryEvent_WorkflowTaskScheduledEventAttributes{WorkflowTaskScheduledEventAttributes: &historypb.WorkflowTaskScheduledEventAttributes{}},
			},
			{EventId: started, EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED},
			{
				EventId: completed, EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
				Attributes: &historypb.HistoryEvent_WorkflowTaskCompletedEventAttributes{WorkflowTaskCompletedEventAttributes: &historypb.WorkflowTaskCompletedEventAttributes{
					ScheduledEventId: scheduled, StartedEventId: started,
				}},
			},
		}
	}
	// The result type as it was: the TOML and nothing else.
	type preStepTwoResult struct{ ConfigTOML string }

	events := []*historypb.HistoryEvent{{
		EventId: 1, EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
			WorkflowType: &commonpb.WorkflowType{Name: workflowName}, TaskQueue: &taskqueuepb.TaskQueue{Name: taskQueue},
		}},
	}}
	events = append(events, workflowTask(2, 3, 4)...)
	events = append(events,
		&historypb.HistoryEvent{
			EventId: 5, EventType: enumspb.EVENT_TYPE_MARKER_RECORDED,
			Attributes: &historypb.HistoryEvent_MarkerRecordedEventAttributes{MarkerRecordedEventAttributes: &historypb.MarkerRecordedEventAttributes{
				MarkerName: "Version", WorkflowTaskCompletedEventId: 4,
				Details: map[string]*commonpb.Payloads{
					"change-id": payloads("dynamic-module-loading"),
					"version":   payloads(1),
				},
			}},
		},
		&historypb.HistoryEvent{
			EventId: 6, EventType: enumspb.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES,
			Attributes: &historypb.HistoryEvent_UpsertWorkflowSearchAttributesEventAttributes{UpsertWorkflowSearchAttributesEventAttributes: &historypb.UpsertWorkflowSearchAttributesEventAttributes{
				WorkflowTaskCompletedEventId: 4,
				SearchAttributes: &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
					"TemporalChangeVersion": payloads([]string{"dynamic-module-loading-1"}).Payloads[0],
				}},
			}},
		},
		&historypb.HistoryEvent{
			EventId: 7, EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
			Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{
				ActivityId: "7", ActivityType: &commonpb.ActivityType{Name: "scriptserver/get_dynamic_config"},
				TaskQueue: &taskqueuepb.TaskQueue{Name: taskQueue}, Input: payloads(getDynamicConfigArgs{TenantID: "tenant-a"}),
				StartToCloseTimeout: durationpb.New(time.Minute), ScheduleToCloseTimeout: durationpb.New(time.Minute),
				WorkflowTaskCompletedEventId: 4,
			}},
		},
		&historypb.HistoryEvent{
			EventId: 8, EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED,
			Attributes: &historypb.HistoryEvent_ActivityTaskStartedEventAttributes{ActivityTaskStartedEventAttributes: &historypb.ActivityTaskStartedEventAttributes{ScheduledEventId: 7}},
		},
		&historypb.HistoryEvent{
			EventId: 9, EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
			Attributes: &historypb.HistoryEvent_ActivityTaskCompletedEventAttributes{ActivityTaskCompletedEventAttributes: &historypb.ActivityTaskCompletedEventAttributes{
				ScheduledEventId: 7, StartedEventId: 8, Result: payloads(preStepTwoResult{ConfigTOML: "tenant config"}),
			}},
		},
	)
	events = append(events, workflowTask(10, 11, 12)...)
	events = append(events, &historypb.HistoryEvent{
		EventId: 13, EventType: enumspb.EVENT_TYPE_TIMER_STARTED,
		Attributes: &historypb.HistoryEvent_TimerStartedEventAttributes{TimerStartedEventAttributes: &historypb.TimerStartedEventAttributes{
			TimerId: "13", StartToFireTimeout: durationpb.New(time.Minute), WorkflowTaskCompletedEventId: 12,
		}},
	})
	return &historypb.History{Events: events}
}

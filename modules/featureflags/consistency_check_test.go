// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package featureflags

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"
	otelmetric "go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	commonpb "go.temporal.io/api/common/v1"
	serviceerror "go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	workflowservice "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// fakeEncodedValue is a converter.EncodedValue backed by a JSON-marshaled Go value.
type fakeEncodedValue struct {
	val    any
	getErr error
}

func (f *fakeEncodedValue) HasValue() bool { return f.val != nil }
func (f *fakeEncodedValue) Get(out any) error {
	if f.getErr != nil {
		return f.getErr
	}
	b, _ := json.Marshal(f.val)
	return json.Unmarshal(b, out)
}

// newTestModule creates a Module backed by a no-op OTel meter and a mock Temporal worker.
// Gauges and counters are defined via the metrics module so that consistency checker code
// paths exercise the real recording flow without emitting anywhere.
func newTestModule(t *testing.T, s store.Store) *Module {
	t.Helper()
	return newTestModuleWithMeterProvider(t, s, noop.NewMeterProvider())
}

func newTestModuleWithMeterProvider(t *testing.T, s store.Store, meterProvider otelmetric.MeterProvider) *Module {
	t.Helper()
	logger := slogt.New(t)
	metricsModule := metrics.NewModule(meterProvider, "test", logger)
	m := &Module{
		store:   s,
		config:  &ModuleConfig{},
		metrics: metricsModule,
		logger:  logger,
	}
	if err := m.defineConsistencyCheckerMetrics(); err != nil {
		t.Fatalf("define consistency checker metrics: %v", err)
	}
	return m
}

// insertRunningWorkflow adds a RUNNING workflow run to the mock store.
func insertRunningWorkflow(t *testing.T, s *mockstore.MockStore, workflowID, runID string) {
	t.Helper()
	insertRunningWorkflowWithContext(t, context.Background(), s, workflowID, runID)
}

func insertRunningWorkflowWithContext(t *testing.T, ctx context.Context, s *mockstore.MockStore, workflowID, runID string) {
	t.Helper()
	if _, err := s.InsertWorkflowRun(ctx, workflowID, runID, "test.star", nil, time.Now(), nil, false); err != nil {
		t.Fatalf("insert workflow run %s/%s: %v", workflowID, runID, err)
	}
}

// errStore wraps a store.Store and returns a fixed error from GetAllFeatureFlags.
type errStore struct {
	store.Store
	err              error
	runningWorkflows []store.WorkflowRun
}

func (e *errStore) GetAllFeatureFlags(_ context.Context) (map[string]bool, error) {
	return nil, e.err
}

func (e *errStore) GetRunningWorkflowRuns(ctx context.Context) ([]store.WorkflowRun, error) {
	if e.runningWorkflows != nil {
		return e.runningWorkflows, nil
	}
	return e.Store.GetRunningWorkflowRuns(ctx)
}

// errRunningWorkflowsStore wraps a store.Store and returns a fixed error from GetRunningWorkflowRuns.
type errRunningWorkflowsStore struct {
	store.Store
	err error
}

func (e *errRunningWorkflowsStore) GetRunningWorkflowRuns(_ context.Context) ([]store.WorkflowRun, error) {
	return nil, e.err
}

type featureFlagsTrackingStore struct {
	store.Store
	getAllFeatureFlagsCalls int
}

func (s *featureFlagsTrackingStore) GetAllFeatureFlags(ctx context.Context) (map[string]bool, error) {
	s.getAllFeatureFlagsCalls++
	return s.Store.GetAllFeatureFlags(ctx)
}

// TestGetAmbientFlagMismatches covers the pure classification logic and verifies
// each divergent flag is tagged with the correct mismatchKind.
func TestGetAmbientFlagMismatches(t *testing.T) {
	module := &Module{}

	tests := []struct {
		name         string
		storeFlags   map[string]bool
		ambientFlags map[string]bool
		want         map[string]mismatchKind
	}{
		{
			name:         "both empty",
			storeFlags:   map[string]bool{},
			ambientFlags: map[string]bool{},
			want:         map[string]mismatchKind{},
		},
		{
			name:         "all match",
			storeFlags:   map[string]bool{"flag_a": true, "flag_b": false},
			ambientFlags: map[string]bool{"flag_a": true, "flag_b": false},
			want:         map[string]mismatchKind{},
		},
		{
			name:         "value differs: store true ambient false",
			storeFlags:   map[string]bool{"flag_a": true},
			ambientFlags: map[string]bool{"flag_a": false},
			want:         map[string]mismatchKind{"flag_a": mismatchValueDiffer},
		},
		{
			name:         "value differs: store false ambient true",
			storeFlags:   map[string]bool{"flag_a": false},
			ambientFlags: map[string]bool{"flag_a": true},
			want:         map[string]mismatchKind{"flag_a": mismatchValueDiffer},
		},
		{
			name:         "store-only flag with value true is store_only_enabled",
			storeFlags:   map[string]bool{"flag_a": true, "new_flag": true},
			ambientFlags: map[string]bool{"flag_a": true},
			want:         map[string]mismatchKind{"new_flag": mismatchStoreOnlyEnabled},
		},
		{
			name:         "store-only flag with value false is store_only_disabled",
			storeFlags:   map[string]bool{"flag_a": true, "new_flag": false},
			ambientFlags: map[string]bool{"flag_a": true},
			want:         map[string]mismatchKind{"new_flag": mismatchStoreOnlyDisabled},
		},
		{
			name:         "ambient-only flag with value true is ambient_only_enabled",
			storeFlags:   map[string]bool{},
			ambientFlags: map[string]bool{"ambient_only": true},
			want:         map[string]mismatchKind{"ambient_only": mismatchAmbientOnlyEnabled},
		},
		{
			name:         "ambient-only flag with value false is ambient_only_disabled",
			storeFlags:   map[string]bool{},
			ambientFlags: map[string]bool{"ambient_only": false},
			want:         map[string]mismatchKind{"ambient_only": mismatchAmbientOnlyDisabled},
		},
		{
			name:         "one of each kind",
			storeFlags:   map[string]bool{"match": true, "differ": true, "store_only_on": true, "store_only_off": false},
			ambientFlags: map[string]bool{"match": true, "differ": false, "ambient_only_on": true, "ambient_only_off": false},
			want: map[string]mismatchKind{
				"differ":           mismatchValueDiffer,
				"store_only_on":    mismatchStoreOnlyEnabled,
				"store_only_off":   mismatchStoreOnlyDisabled,
				"ambient_only_on":  mismatchAmbientOnlyEnabled,
				"ambient_only_off": mismatchAmbientOnlyDisabled,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := module.getAmbientFlagMismatches(tc.storeFlags, tc.ambientFlags)

			if len(got) != len(tc.want) {
				t.Errorf("mismatch count: expected %d, got %d (%v)", len(tc.want), len(got), got)
				return
			}
			for flag, wantKind := range tc.want {
				gotKind, ok := got[flag]
				if !ok {
					t.Errorf("expected %q in mismatch set, got %v", flag, got)
					continue
				}
				if gotKind != wantKind {
					t.Errorf("flag %q: expected kind %q, got %q", flag, wantKind, gotKind)
				}
			}
		})
	}
}

// TestQueryAllAmbientFlags covers the three error cases and the success path.
func TestQueryAllAmbientFlags(t *testing.T) {
	module := &Module{}

	tests := []struct {
		name      string
		queryErr  error
		queryVal  map[string]bool
		getErr    error
		wantFlags map[string]bool
		wantErr   error
	}{
		{
			name:      "success returns flag map",
			queryVal:  map[string]bool{"flag_a": true, "flag_b": false},
			wantFlags: map[string]bool{"flag_a": true, "flag_b": false},
		},
		{
			name:     "unknown queryType maps to ErrNoAmbientHandlers",
			queryErr: &serviceerror.QueryFailed{Message: "unknown queryType all_ambient_flags"},
			wantErr:  ErrNoAmbientHandlers,
		},
		{
			name:     "other QueryWorkflow error maps to ErrQueryAllAmbientFlagsFailed",
			queryErr: errors.New("connection reset"),
			wantErr:  ErrQueryAllAmbientFlagsFailed,
		},
		{
			name:     "context.DeadlineExceeded propagates unwrapped",
			queryErr: context.DeadlineExceeded,
			wantErr:  context.DeadlineExceeded,
		},
		{
			name:     "context.Canceled propagates unwrapped",
			queryErr: context.Canceled,
			wantErr:  context.Canceled,
		},
		{
			name:     "Get decode failure maps to ErrDecodeAmbientFlagsFailed",
			queryVal: map[string]bool{},
			getErr:   errors.New("decode error"),
			wantErr:  ErrDecodeAmbientFlagsFailed,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mockTC := &mockTemporalClient{
				QueryWorkflowFunc: func(_ context.Context, _, _, _ string, _ ...interface{}) (converter.EncodedValue, error) {
					if tc.queryErr != nil {
						return nil, tc.queryErr
					}
					return &fakeEncodedValue{val: tc.queryVal, getErr: tc.getErr}, nil
				},
			}

			flags, err := module.queryAllAmbientFlags(context.Background(), mockTC, "wf-1", "run-1")

			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Errorf("error: expected %v, got %v", tc.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(flags) != len(tc.wantFlags) {
				t.Errorf("flag count: expected %d, got %d (%v)", len(tc.wantFlags), len(flags), flags)
			}
			for k, want := range tc.wantFlags {
				if flags[k] != want {
					t.Errorf("flag %q: expected %v, got %v", k, want, flags[k])
				}
			}
		})
	}
}

func TestAmbientFFConsistencyFailureType(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{
			name: "query all ambient flags failed",
			err:  ErrQueryAllAmbientFlagsFailed,
			want: FailureTypeQueryAllAmbientFlagsFailed,
		},
		{
			name: "decode ambient flags failed",
			err:  ErrDecodeAmbientFlagsFailed,
			want: FailureTypeDecodeAmbientFlagsFailed,
		},
		{
			name: "get all feature flags failed",
			err:  ErrGetAllFeatureFlagsFailed,
			want: FailureTypeGetAllFeatureFlagsFailed,
		},
		{
			name: "no ambient handlers",
			err:  ErrNoAmbientHandlers,
			want: FailureTypeNoAmbientFlagsHandlers,
		},
		{
			name: "deadline exceeded",
			err:  context.DeadlineExceeded,
			want: FailureTypeQueryTimeout,
		},
		{
			name: "unknown",
			err:  errors.New("surprise"),
			want: FailureTypeUnknownError,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ambientFFConsistencyFailureType(tt.err)
			if got != tt.want {
				t.Fatalf("ambientFFConsistencyFailureType(%v) = %q, want %q", tt.err, got, tt.want)
			}
		})
	}
}

func describeWorkflowExecutionResponse(workflowID, runID string) *workflowservice.DescribeWorkflowExecutionResponse {
	return &workflowservice.DescribeWorkflowExecutionResponse{
		WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
			Execution: &commonpb.WorkflowExecution{
				WorkflowId: workflowID,
				RunId:      runID,
			},
		},
	}
}

func TestRunAmbientFFConsistencyCheck_NoWorkflows(t *testing.T) {
	ctx := context.Background()
	s := mockstore.NewMockStore(mockstore.MockStoreData{})
	if err := s.SetFeatureFlag(ctx, "flag_a", true); err != nil {
		t.Fatalf("setup: %v", err)
	}
	module := newTestModule(t, s)
	mockTC := &mockTemporalClient{}

	result, err := module.runAmbientFFConsistencyCheck(temporalutil.WithClient(ctx, mockTC), runAmbientFFConsistencyCheckArgs{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.WorkflowsChecked != 0 {
		t.Errorf("WorkflowsChecked: expected 0, got %d", result.WorkflowsChecked)
	}
	if result.MismatchCount != 0 {
		t.Errorf("MismatchCount: expected 0, got %d", result.MismatchCount)
	}
}

func TestRunAmbientFFConsistencyCheck_AllMatch(t *testing.T) {
	ctx := context.Background()
	s := mockstore.NewMockStore(mockstore.MockStoreData{})
	if err := s.SetFeatureFlag(ctx, "flag_a", true); err != nil {
		t.Fatalf("setup: %v", err)
	}
	insertRunningWorkflow(t, s, "wf-1", "run-1")
	insertRunningWorkflow(t, s, "wf-2", "run-2")
	module := newTestModule(t, s)

	mockTC := &mockTemporalClient{
		QueryWorkflowFunc: func(_ context.Context, _, _, _ string, _ ...interface{}) (converter.EncodedValue, error) {
			return &fakeEncodedValue{val: map[string]bool{"flag_a": true}}, nil
		},
	}

	result, err := module.runAmbientFFConsistencyCheck(temporalutil.WithClient(ctx, mockTC), runAmbientFFConsistencyCheckArgs{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.WorkflowsChecked != 2 {
		t.Errorf("WorkflowsChecked: expected 2, got %d", result.WorkflowsChecked)
	}
	if result.MismatchCount != 0 {
		t.Errorf("MismatchCount: expected 0, got %d", result.MismatchCount)
	}
}

func TestRunAmbientFFConsistencyCheck_TenantIsolation(t *testing.T) {
	ctx := context.Background()
	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	ctxA := tenantcontext.WithTenantUUIDInContext(ctx, tenantA.String())
	ctxB := tenantcontext.WithTenantUUIDInContext(ctx, tenantB.String())

	s := mockstore.NewMockStore(mockstore.MockStoreData{})
	if err := s.SetFeatureFlag(ctxA, "shared_flag", true); err != nil {
		t.Fatalf("setup tenant A flag: %v", err)
	}
	if err := s.SetFeatureFlag(ctxB, "shared_flag", false); err != nil {
		t.Fatalf("setup tenant B flag: %v", err)
	}
	insertRunningWorkflowWithContext(t, ctxA, s, "wf-tenant-a", "run-a")
	insertRunningWorkflowWithContext(t, ctxB, s, "wf-tenant-b", "run-b")
	module := newTestModule(t, s)

	tests := []struct {
		name         string
		ctx          context.Context
		tenantUUID   uuid.UUID
		workflowID   string
		ambientFlags map[string]bool
		mismatch     mismatchKind
	}{
		{
			name:         "tenant A",
			ctx:          ctxA,
			tenantUUID:   tenantA,
			workflowID:   "wf-tenant-a",
			ambientFlags: map[string]bool{"shared_flag": false},
			mismatch:     mismatchValueDiffer,
		},
		{
			name:         "tenant B",
			ctx:          ctxB,
			tenantUUID:   tenantB,
			workflowID:   "wf-tenant-b",
			ambientFlags: map[string]bool{},
			mismatch:     mismatchStoreOnlyDisabled,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockTC := &mockTemporalClient{
				QueryWorkflowFunc: func(_ context.Context, workflowID, _, _ string, _ ...interface{}) (converter.EncodedValue, error) {
					if workflowID != tt.workflowID {
						t.Fatalf("queried workflow %q, want only %q", workflowID, tt.workflowID)
					}
					return &fakeEncodedValue{val: tt.ambientFlags}, nil
				},
			}

			result, err := module.runAmbientFFConsistencyCheck(temporalutil.WithClient(tt.ctx, mockTC), runAmbientFFConsistencyCheckArgs{})
			if err != nil {
				t.Fatalf("runAmbientFFConsistencyCheck: %v", err)
			}
			if result.WorkflowsChecked != 1 {
				t.Fatalf("WorkflowsChecked = %d, want 1", result.WorkflowsChecked)
			}
			if result.MismatchCount != 1 {
				t.Fatalf("MismatchCount = %d, want 1", result.MismatchCount)
			}
			if len(result.MismatchWorkflowsByTenantAndFlag) != 1 {
				t.Fatalf("mismatch tenants = %v, want only %s", result.MismatchWorkflowsByTenantAndFlag, tt.tenantUUID)
			}
			if got := result.MismatchWorkflowsByTenantAndFlag[tt.tenantUUID.String()]["shared_flag"][tt.mismatch]; got != 1 {
				t.Fatalf("tenant %s shared_flag %s count = %d, want 1", tt.tenantUUID, tt.mismatch, got)
			}
		})
	}
}

func TestRunAmbientFFConsistencyCheck_UsesTenantStoreSnapshot(t *testing.T) {
	ctx := context.Background()
	tenantA := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	tenantB := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	ctxA := tenantcontext.WithTenantUUIDInContext(ctx, tenantA.String())
	ctxB := tenantcontext.WithTenantUUIDInContext(ctx, tenantB.String())

	baseStore := mockstore.NewMockStore(mockstore.MockStoreData{})
	if err := baseStore.SetFeatureFlag(ctxA, "shared_flag", true); err != nil {
		t.Fatalf("setup tenant A flag: %v", err)
	}
	if err := baseStore.SetFeatureFlag(ctxB, "shared_flag", false); err != nil {
		t.Fatalf("setup tenant B flag: %v", err)
	}
	insertRunningWorkflowWithContext(t, ctxA, baseStore, "wf-tenant-a", "run-a")

	s := &featureFlagsTrackingStore{
		Store: baseStore,
	}
	module := newTestModule(t, s)

	mockTC := &mockTemporalClient{
		QueryWorkflowFunc: func(_ context.Context, workflowID, _, _ string, _ ...interface{}) (converter.EncodedValue, error) {
			if workflowID != "wf-tenant-a" {
				t.Fatalf("unexpected workflowID %q", workflowID)
			}
			return &fakeEncodedValue{val: map[string]bool{"shared_flag": true}}, nil
		},
	}

	result, err := module.runAmbientFFConsistencyCheck(temporalutil.WithClient(ctxA, mockTC), runAmbientFFConsistencyCheckArgs{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.WorkflowsChecked != 1 {
		t.Errorf("WorkflowsChecked: expected 1, got %d", result.WorkflowsChecked)
	}
	if result.MismatchCount != 0 {
		t.Errorf("MismatchCount: expected 0, got %d (%v)", result.MismatchCount, result.MismatchWorkflowsByTenantAndFlag)
	}
	if s.getAllFeatureFlagsCalls != 1 {
		t.Fatalf("GetAllFeatureFlags calls = %d, want 1", s.getAllFeatureFlagsCalls)
	}
}

func TestRunAmbientFFConsistencyCheck_Mismatch(t *testing.T) {
	ctx := context.Background()
	s := mockstore.NewMockStore(mockstore.MockStoreData{})
	if err := s.SetFeatureFlag(ctx, "flag_a", true); err != nil {
		t.Fatalf("setup: %v", err)
	}
	if err := s.SetFeatureFlag(ctx, "flag_b", false); err != nil {
		t.Fatalf("setup: %v", err)
	}
	// wf-1: flag_a value_differ (ambient=false, store=true),
	//       flag_c ambient_only_enabled, flag_d ambient_only_disabled
	// wf-2: flag_a store_only_enabled (missing; store=true),
	//       flag_b store_only_disabled (missing; store=false)
	insertRunningWorkflow(t, s, "wf-1", "run-1")
	insertRunningWorkflow(t, s, "wf-2", "run-2")
	module := newTestModule(t, s)

	mockTC := &mockTemporalClient{
		QueryWorkflowFunc: func(_ context.Context, workflowID, _, _ string, _ ...interface{}) (converter.EncodedValue, error) {
			if workflowID == "wf-1" {
				return &fakeEncodedValue{val: map[string]bool{"flag_a": false, "flag_b": false, "flag_c": true, "flag_d": false}}, nil
			}
			return &fakeEncodedValue{val: map[string]bool{}}, nil
		},
	}

	result, err := module.runAmbientFFConsistencyCheck(temporalutil.WithClient(ctx, mockTC), runAmbientFFConsistencyCheckArgs{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.WorkflowsChecked != 2 {
		t.Errorf("WorkflowsChecked: expected 2, got %d", result.WorkflowsChecked)
	}
	if result.MismatchCount != 5 {
		t.Errorf("MismatchCount: expected 5, got %d", result.MismatchCount)
	}

	wantCounts := map[string]map[mismatchKind]int64{
		"flag_a": {mismatchValueDiffer: 1, mismatchStoreOnlyEnabled: 1},
		"flag_b": {mismatchStoreOnlyDisabled: 1},
		"flag_c": {mismatchAmbientOnlyEnabled: 1},
		"flag_d": {mismatchAmbientOnlyDisabled: 1},
	}
	for flag, wantByKind := range wantCounts {
		for kind, want := range wantByKind {
			if got := result.MismatchWorkflowsByTenantAndFlag[tenant.DefaultTenantUUID.String()][flag][kind]; got != want {
				t.Errorf("MismatchWorkflowsByTenantAndFlag[%q][%q][%q]: expected %d, got %d", tenant.DefaultTenantUUID, flag, kind, want, got)
			}
		}
	}
}

func TestRunAmbientFFConsistencyCheck_RunningWorkflowWithNoActiveStoreFlags(t *testing.T) {
	ctx := context.Background()
	s := mockstore.NewMockStore(mockstore.MockStoreData{})
	insertRunningWorkflow(t, s, "wf-1", "run-1")
	module := newTestModule(t, s)

	mockTC := &mockTemporalClient{
		QueryWorkflowFunc: func(_ context.Context, workflowID, _, _ string, _ ...interface{}) (converter.EncodedValue, error) {
			if workflowID != "wf-1" {
				t.Fatalf("unexpected workflowID %q", workflowID)
			}
			return &fakeEncodedValue{val: map[string]bool{"flag_a": true}}, nil
		},
	}

	result, err := module.runAmbientFFConsistencyCheck(temporalutil.WithClient(ctx, mockTC), runAmbientFFConsistencyCheckArgs{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.WorkflowsChecked != 1 {
		t.Errorf("WorkflowsChecked: expected 1, got %d", result.WorkflowsChecked)
	}
	if result.MismatchCount != 1 {
		t.Fatalf("MismatchCount: expected 1, got %d", result.MismatchCount)
	}
	if got := result.MismatchWorkflowsByTenantAndFlag[tenant.DefaultTenantUUID.String()]["flag_a"][mismatchAmbientOnlyEnabled]; got != 1 {
		t.Fatalf("MismatchWorkflowsByTenantAndFlag[%q][flag_a][%q]: expected 1, got %d", tenant.DefaultTenantUUID, mismatchAmbientOnlyEnabled, got)
	}
}

func TestRunAmbientFFConsistencyCheck_NoAmbientHandlers(t *testing.T) {
	ctx := context.Background()
	s := mockstore.NewMockStore(mockstore.MockStoreData{})
	if err := s.SetFeatureFlag(ctx, "flag_a", true); err != nil {
		t.Fatalf("setup: %v", err)
	}
	insertRunningWorkflow(t, s, "wf-1", "run-1")
	module := newTestModule(t, s)

	mockTC := &mockTemporalClient{
		QueryWorkflowFunc: func(_ context.Context, _, _, _ string, _ ...interface{}) (converter.EncodedValue, error) {
			return nil, &serviceerror.QueryFailed{Message: "unknown queryType all_ambient_flags"}
		},
	}

	result, err := module.runAmbientFFConsistencyCheck(temporalutil.WithClient(ctx, mockTC), runAmbientFFConsistencyCheckArgs{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.WorkflowsChecked != 1 {
		t.Errorf("WorkflowsChecked: expected 1, got %d", result.WorkflowsChecked)
	}
	// Workflow is skipped; no mismatches should be recorded.
	if result.MismatchCount != 0 {
		t.Errorf("MismatchCount: expected 0, got %d", result.MismatchCount)
	}
	if result.QueryFailures != 1 {
		t.Errorf("QueryFailures: expected 1, got %d", result.QueryFailures)
	}
}

func TestRunAmbientFFConsistencyCheck_QueryFailure(t *testing.T) {
	ctx := context.Background()
	s := mockstore.NewMockStore(mockstore.MockStoreData{})
	if err := s.SetFeatureFlag(ctx, "flag_a", true); err != nil {
		t.Fatalf("setup: %v", err)
	}
	insertRunningWorkflow(t, s, "wf-1", "run-1")
	module := newTestModule(t, s)

	mockTC := &mockTemporalClient{
		QueryWorkflowFunc: func(_ context.Context, _, _, _ string, _ ...interface{}) (converter.EncodedValue, error) {
			return nil, errors.New("temporal query timeout")
		},
	}

	result, err := module.runAmbientFFConsistencyCheck(temporalutil.WithClient(ctx, mockTC), runAmbientFFConsistencyCheckArgs{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.WorkflowsChecked != 1 {
		t.Errorf("WorkflowsChecked: expected 1, got %d", result.WorkflowsChecked)
	}
	if result.MismatchCount != 0 {
		t.Errorf("MismatchCount: expected 0, got %d", result.MismatchCount)
	}
}

func TestRunAmbientFFConsistencyCheck_GetRunningWorkflowsError(t *testing.T) {
	ctx := context.Background()
	s := &errRunningWorkflowsStore{
		Store: mockstore.NewMockStore(mockstore.MockStoreData{}),
		err:   errors.New("db unavailable"),
	}
	module := newTestModule(t, s)
	mockTC := &mockTemporalClient{}

	_, err := module.runAmbientFFConsistencyCheck(temporalutil.WithClient(ctx, mockTC), runAmbientFFConsistencyCheckArgs{})
	if !errors.Is(err, ErrGetRunningWorkflowsFailed) {
		t.Errorf("expected ErrGetRunningWorkflowsFailed, got %v", err)
	}
}

func TestRunAmbientFFConsistencyCheck_StoreError(t *testing.T) {
	ctx := context.Background()
	s := &errStore{
		Store:            mockstore.NewMockStore(mockstore.MockStoreData{}),
		err:              errors.New("db unavailable"),
		runningWorkflows: []store.WorkflowRun{{WorkflowID: "wf-1", RunID: "run-1"}},
	}
	module := newTestModule(t, s)
	mockTC := &mockTemporalClient{
		QueryWorkflowFunc: func(_ context.Context, _, _, _ string, _ ...interface{}) (converter.EncodedValue, error) {
			t.Fatal("ambient flags should not be queried when store flags cannot be fetched")
			return nil, nil
		},
	}

	_, err := module.runAmbientFFConsistencyCheck(temporalutil.WithClient(ctx, mockTC), runAmbientFFConsistencyCheckArgs{})
	if !errors.Is(err, ErrGetAllFeatureFlagsFailed) {
		t.Fatalf("runAmbientFFConsistencyCheck error = %v, want ErrGetAllFeatureFlagsFailed", err)
	}
}

func TestAmbientFFCheckedWorkflowsMetricTenantAttribute(t *testing.T) {
	tenantUUID := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID.String())
	s := mockstore.NewMockStore(mockstore.MockStoreData{})
	insertRunningWorkflowWithContext(t, ctx, s, "wf-tenant-a", "run-a")

	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	module := newTestModuleWithMeterProvider(t, s, provider)
	mockTC := &mockTemporalClient{
		QueryWorkflowFunc: func(_ context.Context, workflowID, _, _ string, _ ...interface{}) (converter.EncodedValue, error) {
			if workflowID != "wf-tenant-a" {
				t.Fatalf("queried workflow %q, want wf-tenant-a", workflowID)
			}
			return &fakeEncodedValue{val: map[string]bool{}}, nil
		},
	}

	if _, err := module.runAmbientFFConsistencyCheck(temporalutil.WithClient(ctx, mockTC), runAmbientFFConsistencyCheckArgs{}); err != nil {
		t.Fatalf("runAmbientFFConsistencyCheck: %v", err)
	}

	var resourceMetrics metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &resourceMetrics); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}

	found := false
	for _, scopeMetrics := range resourceMetrics.ScopeMetrics {
		for _, metric := range scopeMetrics.Metrics {
			if metric.Name != metricAmbientFFCheckedWorkflowsTotal {
				continue
			}
			gauge, ok := metric.Data.(metricdata.Gauge[int64])
			if !ok {
				t.Fatalf("%s data type = %T, want metricdata.Gauge[int64]", metric.Name, metric.Data)
			}
			for _, point := range gauge.DataPoints {
				tenantAttribute, ok := point.Attributes.Value("tenant_uuid")
				if !ok || tenantAttribute.AsString() != tenantUUID.String() {
					continue
				}
				datacenterAttribute, ok := point.Attributes.Value("datacenter_name")
				if !ok || datacenterAttribute.AsString() != "test" {
					t.Fatalf("datacenter_name = %v, want test", datacenterAttribute)
				}
				if point.Value != 1 {
					t.Fatalf("checked workflows gauge = %d, want 1", point.Value)
				}
				found = true
			}
		}
	}
	if !found {
		t.Fatalf("did not find %s for tenant %s", metricAmbientFFCheckedWorkflowsTotal, tenantUUID)
	}
}

// TestAmbientFFConsistencyCheckWorkflow verifies the workflow wrapper: it invokes the activity,
// threads the result through, and propagates errors.
func TestAmbientFFConsistencyCheckWorkflow(t *testing.T) {
	w := worker.NewMockWorker()

	tests := []struct {
		name           string
		activityResult *runAmbientFFConsistencyCheckResult
		activityErr    error
		wantErr        bool
		wantChecked    int
	}{
		{
			name: "activity result is returned",
			activityResult: &runAmbientFFConsistencyCheckResult{
				WorkflowsChecked: 5,
				QueryFailures:    1,
				MismatchCount:    2,
			},
			wantChecked: 5,
		},
		{
			name:        "activity error propagates",
			activityErr: errors.New("checker failed"),
			wantErr:     true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := mockstore.NewMockStore(mockstore.MockStoreData{})
			module := newTestModule(t, s)
			module.runAmbientFFConsistencyCheckFn = temporalutil.RegisterActivity(
				w, "featureflags", "ambient_ff_consistency_check",
				module.runAmbientFFConsistencyCheck,
				temporalutil.Timeout{StartToClose: 5 * time.Minute, ScheduleToClose: 5 * time.Minute},
			)

			testSuite := &testsuite.WorkflowTestSuite{}
			env := testSuite.NewTestWorkflowEnvironment()

			activityResult := tc.activityResult
			activityErr := tc.activityErr
			env.RegisterActivityWithOptions(
				func(_ context.Context, _ runAmbientFFConsistencyCheckArgs) (*runAmbientFFConsistencyCheckResult, error) {
					return activityResult, activityErr
				},
				activity.RegisterOptions{Name: "featureflags/ambient_ff_consistency_check"},
			)

			env.ExecuteWorkflow(module.AmbientFFConsistencyCheckWorkflow)

			if !env.IsWorkflowCompleted() {
				t.Fatal("workflow did not complete")
			}

			if tc.wantErr {
				if env.GetWorkflowError() == nil {
					t.Error("expected workflow error, got nil")
				}
				return
			}
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("unexpected workflow error: %v", err)
			}

			var result *runAmbientFFConsistencyCheckResult
			if err := env.GetWorkflowResult(&result); err != nil {
				t.Fatalf("get workflow result: %v", err)
			}
			if result.WorkflowsChecked != tc.wantChecked {
				t.Errorf("WorkflowsChecked: expected %d, got %d", tc.wantChecked, result.WorkflowsChecked)
			}
		})
	}
}

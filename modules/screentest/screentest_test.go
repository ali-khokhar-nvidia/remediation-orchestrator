// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"crypto/sha256"
	"fmt"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// TestPtrToTime guards the Starlark conversion boundary: a nil *time.Time
// reaching scriptrt's toStarValue would call val.Elem() on a nil pointer
// and panic. ptrToTime collapses nil → "" so the dict value the Starlark
// PROMPT receives is a safe primitive.
func TestPtrToTime(t *testing.T) {
	t.Run("nil collapses to empty string", func(t *testing.T) {
		got := ptrToTime(nil)
		s, ok := got.(string)
		if !ok {
			t.Fatalf("ptrToTime(nil) returned %T, want string", got)
		}
		if s != "" {
			t.Errorf("ptrToTime(nil): got %q, want \"\"", s)
		}
	})
	t.Run("non-nil dereferences to time.Time value", func(t *testing.T) {
		want := time.Date(2026, 5, 10, 13, 41, 51, 0, time.UTC)
		got := ptrToTime(&want)
		ts, ok := got.(time.Time)
		if !ok {
			t.Fatalf("ptrToTime(&t) returned %T, want time.Time", got)
		}
		if !ts.Equal(want) {
			t.Errorf("ptrToTime(&t): got %v, want %v", ts, want)
		}
	})
}

// TestPtrToString_NilCollapse mirrors TestPtrToTime for the *string analog
// — added now because the iter-4 deep review surfaced the parallel nil
// hazard on *time.Time, and the same regression-guard pattern applies.
func TestPtrToString_NilCollapse(t *testing.T) {
	if got := ptrToString(nil); got != "" {
		t.Errorf("ptrToString(nil): got %q, want \"\"", got)
	}
	s := "hello"
	if got := ptrToString(&s); got != "hello" {
		t.Errorf("ptrToString(&\"hello\"): got %q, want %q", got, "hello")
	}
}

// Zero-but-non-nil must render as 0.0, distinct from nil (renders ""):
// otherwise a writer that stores 0.0 deliberately is indistinguishable
// from one that stored nothing.
func TestPtrToFloat64(t *testing.T) {
	if got := ptrToFloat64(nil); got != "" {
		t.Errorf("ptrToFloat64(nil): got %v, want \"\" (empty string sentinel)", got)
	}
	v := 0.85
	if got := ptrToFloat64(&v); got != 0.85 {
		t.Errorf("ptrToFloat64(&0.85): got %v, want 0.85", got)
	}
	zero := 0.0
	if got := ptrToFloat64(&zero); got != 0.0 {
		t.Errorf("ptrToFloat64(&0.0): got %v, want 0.0 (zero ≠ nil)", got)
	}
}

func TestModuleConfig_Validate_PRISMHierarchy(t *testing.T) {
	tests := []struct {
		name    string
		config  ModuleConfig
		wantErr string
	}{
		{
			name:   "all flags false",
			config: ModuleConfig{},
		},
		{
			name: "only correction_capture enabled (independent of master)",
			config: ModuleConfig{
				CorrectionCaptureEnabled: true,
			},
		},
		{
			name: "master on, sub-flags off",
			config: ModuleConfig{
				FailureClassificationEnabled: true,
			},
		},
		{
			name: "master on, regex + agent + correction + shadow + run_rec consistent",
			config: ModuleConfig{
				FailureClassificationEnabled:           true,
				FailureClassificationRegexEnabled:      true,
				FailureClassificationAgentEnabled:      true,
				RunRecommendationEnabled:               true,
				CorrectionCaptureEnabled:               true,
				FailureClassificationShadowModeEnabled: true,
			},
		},
		{
			// Sub-flags are independent of master: a staged config where the pipeline is
			// prepped but the kill-switch is off is a supported operational mode.
			// Runtime gating ensures no step actually runs while master is false.
			name: "sub-flags on with master off is a staged config, accepted",
			config: ModuleConfig{
				FailureClassificationRegexEnabled:      true,
				FailureClassificationAgentEnabled:      true,
				RunRecommendationEnabled:               true,
				FailureClassificationShadowModeEnabled: true,
			},
		},
		{
			// Runtime kill-switch pattern: operator staged a full pipeline, then flipped
			// master off to disable without having to zero out every sub-flag.
			name: "full pipeline staged but master off, accepted",
			config: ModuleConfig{
				FailureClassificationRegexEnabled:      true,
				FailureClassificationAgentEnabled:      true,
				RunRecommendationEnabled:               true,
				CorrectionCaptureEnabled:               true,
				FailureClassificationShadowModeEnabled: true,
			},
		},
		{
			// Regex-only + recommendation mode: LLM-outage fallback or cost-saving mode.
			// Each step is gated independently at runtime per techspec MR 8 line 445.
			name: "regex + run_recommendation without agent is valid",
			config: ModuleConfig{
				FailureClassificationEnabled:      true,
				FailureClassificationRegexEnabled: true,
				RunRecommendationEnabled:          true,
			},
		},
		{
			// Shadow mode runs inside the per-failure classification workflow which gates
			// on the agent flag at runtime. Accepting this config means shadow is a no-op
			// if agent is off.
			name: "shadow_mode without agent is a no-op at runtime, not a config error",
			config: ModuleConfig{
				FailureClassificationEnabled:           true,
				FailureClassificationShadowModeEnabled: true,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.config.Validate()
			if tt.wantErr == "" {
				if err != nil {
					t.Errorf("Validate() unexpected error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("Validate() = nil, want error containing %q", tt.wantErr)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("Validate() = %q, want error containing %q", err.Error(), tt.wantErr)
			}
		})
	}
}

func TestModuleConfig_Validate_ThresholdGenerationCron(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		cron    string
		wantErr string
	}{
		{name: "empty is accepted (schedule disabled)", cron: ""},
		{name: "daily at 02:00 UTC", cron: "0 2 * * *"},
		{name: "every 15 minutes", cron: "*/15 * * * *"},
		{name: "garbage rejected", cron: "not a cron", wantErr: "invalid threshold_generation_cron"},
		{name: "wrong field count rejected", cron: "0 2 * *", wantErr: "invalid threshold_generation_cron"},
		{name: "out-of-range minute rejected", cron: "99 2 * * *", wantErr: "invalid threshold_generation_cron"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ModuleConfig{ThresholdGenerationCron: tt.cron}.Validate()
			if tt.wantErr == "" {
				if err != nil {
					t.Errorf("Validate() unexpected error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("Validate() = nil, want error containing %q", tt.wantErr)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("Validate() = %q, want error containing %q", err.Error(), tt.wantErr)
			}
		})
	}
}

func TestModuleConfig_ApplyDefaults_GroupingStrategies(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		config            ModuleConfig
		wantDisabled      []string
		wantValidationErr bool
	}{
		{
			// Enabled nil is the "user did not configure enable_grouping_strategies" case.
			// ApplyDefaults must not overwrite Disabled in this case, because there is nothing
			// to invert — the user's Disabled list (or its zero value) stands as-is.
			name: "enabled_nil_leaves_disabled_alone",
			config: ModuleConfig{
				GroupingStrategiesDisabled: []string{"regex"},
			},
			wantDisabled: []string{"regex"},
		},
		{
			name: "subset_enabled_disables_complement",
			config: ModuleConfig{
				GroupingStrategiesEnabled: []string{"regex", "individual"},
			},
			wantDisabled: []string{"fpt_random", "single", "slurm_topology"},
		},
		{
			name: "all_valid_keys_enabled_clears_disabled",
			config: ModuleConfig{
				GroupingStrategiesEnabled: []string{"fpt_random", "regex", "individual", "single", "slurm_topology"},
			},
			wantDisabled: []string{},
		},
		{
			// Disabled + Enabled combined is invalid: the user explicitly disabled some keys
			// and then enabled some of them, leaving the set of enabled keys incomplete.
			name: "disabled_enabled_combined_is_invalid",
			config: ModuleConfig{
				GroupingStrategiesDisabled: []string{"slurm_topology", "regex"},
				GroupingStrategiesEnabled:  []string{"regex", "single"},
			},
			wantValidationErr: true,
		},
		{
			name: "disabled_has_invalid_keys",
			config: ModuleConfig{
				GroupingStrategiesDisabled: []string{"whatever"},
			},
			wantValidationErr: true,
		},
		{
			name: "enabled_has_invalid_keys",
			config: ModuleConfig{
				GroupingStrategiesEnabled: []string{"whatever"},
			},
			wantValidationErr: true,
		},
	}

	for _, tt := range tests {
		tt := tt // intentionally copy to avoid data conflicts if these tests run in parallel
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tt.config.Validate()
			if tt.wantValidationErr {
				if err == nil {
					t.Fatalf("Validate() after ApplyDefaults: expected error, got nil")
				} else {
					return
				}
			} else {
				if err != nil {
					t.Fatalf("Validate() after ApplyDefaults: unexpected error: %v", err)
				}
			}

			tt.config.ApplyDefaults()

			got := slices.Clone(tt.config.GroupingStrategiesDisabled)
			slices.Sort(got)
			if !slices.Equal(got, tt.wantDisabled) {
				t.Fatalf("ApplyDefaults Disabled = %v, want %v (sorted)", got, tt.wantDisabled)
			}
		})
	}
}

const generateWorkflowIDWithSlurmNodesTestBase = "screen-test-e2e_touchless_pipeline-validation-1712345678"

func TestGenerateWorkflowIDWithSlurmNodes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		nodes []string
		want  string
	}{
		{
			name: "two_chassis_MRST_style",
			nodes: []string{
				"gpu-rack-b019-T01", "gpu-rack-b019-T05", "gpu-rack-b019-T10", "gpu-rack-b019-T12", "gpu-rack-b019-T13", "gpu-rack-b019-T14",
				"gpu-rack-b020-T01", "gpu-rack-b020-T03", "gpu-rack-b020-T05", "gpu-rack-b020-T06", "gpu-rack-b020-T07",
			},
			want: generateWorkflowIDWithSlurmNodesTestBase + "-gpu-rack-b019-T_01.05.10.12-14__gpu-rack-b020-T_01.03.05-07",
		},
		{
			name: "one_chassis_SNST_style",
			nodes: []string{
				"gpu-rack-b019-T01", "gpu-rack-b019-T05", "gpu-rack-b019-T10",
			},
			want: generateWorkflowIDWithSlurmNodesTestBase + "-gpu-rack-b019-T_01.05.10",
		},
		{
			name: "single_node_no_brackets_in_slurm_list",
			nodes: []string{
				"gpu-rack-b019-T01",
			},
			// ConvertToNodeListSyntax emits the plain hostname with no [...] when there is only one node
			want: generateWorkflowIDWithSlurmNodesTestBase + "-gpu-rack-b019-T01",
		},
	}

	for i := range tests {
		testCase := tests[i]
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			got := generateWorkflowIDWithSlurmNodes(generateWorkflowIDWithSlurmNodesTestBase, testCase.nodes)
			if got != testCase.want {
				t.Fatalf("got %q, want %q", got, testCase.want)
			}
		})
	}
}

func TestGenerateWorkflowIDWithSlurmNodes_ClampsLongNodeLists(t *testing.T) {
	t.Parallel()

	nodes := make([]string, 0, 400)
	for i := 0; i < 400; i++ {
		nodes = append(nodes, fmt.Sprintf("gpu-rack-b019-T%03d", i))
	}

	got := generateWorkflowIDWithSlurmNodes(generateWorkflowIDWithSlurmNodesTestBase, nodes)
	if len(got) > legacyMaxWorkflowIDLength {
		t.Fatalf("generateWorkflowIDWithSlurmNodes returned length %d, want <= %d", len(got), legacyMaxWorkflowIDLength)
	}
	if !strings.HasPrefix(got, generateWorkflowIDWithSlurmNodesTestBase+"-") {
		t.Fatalf("clamped ID %q does not retain base prefix", got)
	}
}

// A cut through a multi-byte rune leaves invalid UTF-8, which Temporal cannot
// serialize in a start command
func TestClampWorkflowIDKeepsRunesWhole(t *testing.T) {
	t.Parallel()

	id := strings.Repeat("a", 189) + strings.Repeat("é", 40)
	got := ClampWorkflowID(id, MaxWorkflowIDLength)
	if !utf8.ValidString(got) {
		t.Fatalf("clamped ID is not valid UTF-8: %q", got)
	}
	if len(got) > MaxWorkflowIDLength {
		t.Fatalf("clamped ID length %d exceeds %d", len(got), MaxWorkflowIDLength)
	}
	if hashSuffix := fmt.Sprintf("-%x", sha256.Sum256([]byte(id))); !strings.HasSuffix(got, hashSuffix) {
		t.Fatalf("clamped ID %q lost the full-input hash %q", got, hashSuffix)
	}
}

func TestClampWorkflowID(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		workflowID string
		wantLen    int
		wantEqual  bool // whether the returned value should equal the input
	}{
		{
			name:       "empty",
			workflowID: "",
			wantLen:    0,
			wantEqual:  true,
		},
		{
			name:       "short",
			workflowID: "screen-test-abc-123",
			wantLen:    len("screen-test-abc-123"),
			wantEqual:  true,
		},
		{
			name:       "one_byte_under_limit",
			workflowID: strings.Repeat("a", MaxWorkflowIDLength-1),
			wantLen:    MaxWorkflowIDLength - 1,
			wantEqual:  true,
		},
		{
			name:       "exactly_at_limit",
			workflowID: strings.Repeat("a", MaxWorkflowIDLength),
			wantLen:    MaxWorkflowIDLength,
			wantEqual:  true,
		},
		{
			name:       "one_byte_over_limit",
			workflowID: strings.Repeat("a", MaxWorkflowIDLength+1),
			wantLen:    MaxWorkflowIDLength,
			wantEqual:  false,
		},
		{
			name:       "well_over_limit",
			workflowID: strings.Repeat("b", MaxWorkflowIDLength*3),
			wantLen:    MaxWorkflowIDLength,
			wantEqual:  false,
		},
	}

	for i := range tests {
		testCase := tests[i]
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			got := ClampWorkflowID(testCase.workflowID, MaxWorkflowIDLength)
			if len(got) != testCase.wantLen {
				t.Fatalf("ClampWorkflowID(len=%d) returned length %d, want %d", len(testCase.workflowID), len(got), testCase.wantLen)
			}
			if testCase.wantEqual && got != testCase.workflowID {
				t.Fatalf("ClampWorkflowID returned %q, want unchanged %q", got, testCase.workflowID)
			}
			if !testCase.wantEqual {
				hashSuffix := fmt.Sprintf("-%x", sha256.Sum256([]byte(testCase.workflowID)))
				if !strings.HasSuffix(got, hashSuffix) {
					t.Fatalf("ClampWorkflowID returned %q, want SHA-256 suffix %q", got, hashSuffix)
				}
			}
		})
	}
}

func TestClampWorkflowID_DeterministicOnRepeatedCalls(t *testing.T) {
	t.Parallel()

	input := strings.Repeat("x", MaxWorkflowIDLength*2)
	first := ClampWorkflowID(input, MaxWorkflowIDLength)
	second := ClampWorkflowID(input, MaxWorkflowIDLength)
	if first != second {
		t.Fatalf("ClampWorkflowID is non-deterministic: %q != %q", first, second)
	}
	// clamping an already-clamped value returns the same value.
	if third := ClampWorkflowID(first, MaxWorkflowIDLength); third != first {
		t.Fatalf("ClampWorkflowID is not idempotent: %q != %q", third, first)
	}
}

func TestTenantScopedWorkflowIDClampsAfterNodeSuffix(t *testing.T) {
	t.Parallel()

	const (
		tenantID   = "tenant-a"
		tenantUUID = "11111111-1111-4111-8111-111111111111"
	)
	nodes := make([]string, 0, 400)
	for i := range 400 {
		nodes = append(nodes, fmt.Sprintf("node-%03d", i*2))
	}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	executor := workflowexec.NewTenantExecutor(workflowexec.ModeMulti)
	const childWorkflowName = "tenant-scoped-long-id-child"
	env.RegisterWorkflowWithOptions(
		func(workflow.Context) error { return nil },
		workflow.RegisterOptions{Name: childWorkflowName},
	)
	env.ExecuteWorkflow(func(ctx workflow.Context) (string, error) {
		ctx = tenantcontext.WithTenantUUID(ctx, tenantUUID)
		ctx = tenantcontext.WithTenantID(ctx, tenantID)
		physicalID, err := executor.ResolveIDInWorkflow(ctx, workflowexec.LogicalID(generateWorkflowIDWithSlurmNodesTestBase))
		if err != nil {
			return "", err
		}
		clampedID := screenTestWorkflowIDWithNodes(ctx, true, physicalID, nodes, postgresWorkflowIDBoundInWorkflow(ctx))
		child, err := executor.ExecuteChild(ctx, workflowexec.TenantChildRequest{
			ID: workflowexec.LogicalID(clampedID),
		}, childWorkflowName)
		if err != nil {
			return "", err
		}
		var execution workflow.Execution
		if err := child.GetChildWorkflowExecution().Get(ctx, &execution); err != nil {
			return "", err
		}
		if err := child.Get(ctx, nil); err != nil {
			return "", err
		}
		return execution.ID, nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
	var got string
	if err := env.GetWorkflowResult(&got); err != nil {
		t.Fatalf("get workflow result: %v", err)
	}

	fullID := workflowIDWithSlurmNodes(tenantID+":"+tenantUUID+":"+generateWorkflowIDWithSlurmNodesTestBase, nodes)
	if len(fullID) <= MaxWorkflowIDLength {
		t.Fatalf("test workflow ID length = %d, want > %d", len(fullID), MaxWorkflowIDLength)
	}
	if len(got) != MaxWorkflowIDLength {
		t.Fatalf("clamped workflow ID length = %d, want %d", len(got), MaxWorkflowIDLength)
	}
	if !strings.HasPrefix(got, tenantID+":"+tenantUUID+":") {
		t.Fatalf("clamped workflow ID %q does not retain tenant prefix", got)
	}
	if gotCount := strings.Count(got, tenantID+":"+tenantUUID+":"); gotCount != 1 {
		t.Fatalf("child workflow ID contains tenant prefix %d times, want exactly once: %q", gotCount, got)
	}
	hashSuffix := fmt.Sprintf("-%x", sha256.Sum256([]byte(fullID)))
	if !strings.HasSuffix(got, hashSuffix) {
		t.Fatalf("clamped workflow ID %q does not retain full-ID hash %q", got, hashSuffix)
	}
}

func TestFilterAvailableCategories(t *testing.T) {
	tests := []struct {
		name          string
		rejectList    []string
		input         []string
		wantAvailable []string
		wantIgnored   []string
		wantErr       string
	}{
		{
			name:          "empty reject list passes all",
			input:         []string{"compute", "storage"},
			wantAvailable: []string{"compute", "storage"},
		},
		{
			name:          "wildcard filters matched",
			rejectList:    []string{"*rsyslog*"},
			input:         []string{"compute", "rsyslog-agent", "storage"},
			wantAvailable: []string{"compute", "storage"},
			wantIgnored:   []string{"rsyslog-agent"},
		},
		{
			name:          "multiple patterns",
			rejectList:    []string{"*rsyslog*", "*metrics*"},
			input:         []string{"rsyslog-agent", "metrics-collector", "compute"},
			wantAvailable: []string{"compute"},
			wantIgnored:   []string{"rsyslog-agent", "metrics-collector"},
		},
		{
			name:          "all filtered returns empty slice",
			rejectList:    []string{"*rsyslog*"},
			input:         []string{"rsyslog-agent"},
			wantAvailable: []string{},
			wantIgnored:   []string{"rsyslog-agent"},
		},
		{
			name:       "invalid pattern returns error",
			rejectList: []string{"[invalid"},
			input:      []string{"compute"},
			wantErr:    "invalid category ignore pattern",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := &Module{categoryIgnoreList: tc.rejectList}
			availableCats, ignoredCats, err := m.filterAvailableCategories(tc.input)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Errorf("expected error containing %q, got %v", tc.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !equalStringSlices(availableCats, tc.wantAvailable) {
				t.Errorf("available: got %v, want %v", availableCats, tc.wantAvailable)
			}
			if !equalStringSlices(ignoredCats, tc.wantIgnored) {
				t.Errorf("ignored: got %v, want %v", ignoredCats, tc.wantIgnored)
			}
		})
	}
}

func TestListAvailableCategories(t *testing.T) {
	ctx := context.Background()
	logger := slogt.New(t)

	tests := []struct {
		name               string
		nodes              func(*mockNodeRegistryProvider)
		rejectList         []string
		expectedCategories []string
		expectedError      string
	}{
		{
			name: "basic - returns all categories",
			nodes: func(m *mockNodeRegistryProvider) {
				m.AddNodeWithCategories("host-1", "dcn-1", []string{"compute", "gpu"})
				m.AddNodeWithCategories("host-2", "dcn-2", []string{"storage"})
			},
			expectedCategories: []string{"compute", "gpu", "storage"},
		},
		{
			name: "reject list filters out matched categories",
			nodes: func(m *mockNodeRegistryProvider) {
				m.AddNodeWithCategories("host-1", "dcn-1", []string{"compute", "rsyslog-agent", "metrics-collector"})
			},
			rejectList:         []string{"*rsyslog*", "*metrics*"},
			expectedCategories: []string{"compute"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mockNR := newMockNodeRegistryProvider()
			if tc.nodes != nil {
				tc.nodes(mockNR)
			}

			module := &Module{
				nodeRegistryProvider:     mockNR,
				categoryIgnoreList:       tc.rejectList,
				categorySelectionEnabled: true,
				logger:                   logger,
			}

			categories, err := module.listAvailableCategories(ctx)

			if tc.expectedError != "" {
				if err == nil {
					t.Errorf("expected error containing %q, got nil", tc.expectedError)
				} else if !strings.Contains(err.Error(), tc.expectedError) {
					t.Errorf("expected error containing %q, got %v", tc.expectedError, err)
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			sort.Strings(categories)
			if !equalStringSlices(categories, tc.expectedCategories) {
				t.Errorf("categories mismatch:\ngot:  %v\nwant: %v", categories, tc.expectedCategories)
			}
		})
	}
}

// TestResetCreatedBy covers reset attribution now that the Starlark bindings derive it instead of
// taking it from the caller: an operator is named directly, and a run reaching a reset without one
// records the default rather than an empty created_by the store would reject.
func TestResetCreatedBy(t *testing.T) {
	tests := []struct {
		name     string
		identity identity.Identity
		want     string
	}{
		{
			name:     "operator identity is used directly",
			identity: identity.ForUser("operator@example.com", ""),
			want:     "operator@example.com",
		},
		{
			name: "run with no identity records the default user",
			want: store.DefaultUser,
		},
		{
			// A propagated identity with no actor names nobody, so it must not be recorded
			// as the actor.
			name:     "identity with an empty actor records the default user",
			identity: identity.ForUser("", "session"),
			want:     store.DefaultUser,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := resetCreatedBy(tt.identity); got != tt.want {
				t.Errorf("resetCreatedBy() = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestScreenTestWorkflowIDWithNodes_PostgresBound pins the hang where an
// 8-node launch produced a child ID over Postgres' 255-character workflow_id
// column: Temporal accepted the start, which then never persisted
func TestScreenTestWorkflowIDWithNodes_PostgresBound(t *testing.T) {
	t.Parallel()

	const (
		tenantPrefix = "synthetic-tenant-name-alpha:11111111-1111-4111-8111-111111111111:"
		base         = tenantPrefix + "screen-test-mrst.star-run_mrst-1712345678"
	)
	hostnames := func(suffix string) []string {
		nodes := make([]string, 0, 8)
		for _, id := range []string{"a1b2c", "d3e4f", "g5h6j", "k7l8m", "n9p0q", "r1s2t", "u3v4w", "x5y6z"} {
			nodes = append(nodes, "k8s-gpu-node-pool-"+id+suffix)
		}
		return nodes
	}
	nodesA := hostnames("")
	nodesB := hostnames("b")
	shortNodes := []string{"k8s-gpu-node-pool-a1b2c"}
	if got := len(workflowIDWithSlurmNodes(base, nodesA)); got <= MaxWorkflowIDLength || got >= legacyMaxWorkflowIDLength {
		t.Fatalf("unclamped 8-node ID length = %d, want between %d and %d", got, MaxWorkflowIDLength, legacyMaxWorkflowIDLength)
	}

	// deriveIDs runs the derivation in workflow context, as the launch path does
	deriveIDs := func(t *testing.T, tenantScoped, preChange bool) []string {
		t.Helper()
		var suite testsuite.WorkflowTestSuite
		env := suite.NewTestWorkflowEnvironment()
		if preChange {
			env.OnGetVersion(postgresWorkflowIDLengthChangeID, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
		}
		env.ExecuteWorkflow(func(ctx workflow.Context) ([]string, error) {
			postgresBound := postgresWorkflowIDBoundInWorkflow(ctx)
			return []string{
				screenTestWorkflowIDWithNodes(ctx, tenantScoped, base, nodesA, postgresBound),
				screenTestWorkflowIDWithNodes(ctx, tenantScoped, base, nodesB, postgresBound),
				screenTestWorkflowIDWithNodes(ctx, tenantScoped, base, shortNodes, postgresBound),
			}, nil
		})
		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("workflow failed: %v", err)
		}
		var ids []string
		if err := env.GetWorkflowResult(&ids); err != nil {
			t.Fatalf("get workflow result: %v", err)
		}
		return ids
	}

	for _, tenantScoped := range []bool{true, false} {
		tenantScoped := tenantScoped
		t.Run(fmt.Sprintf("tenant scoped %t", tenantScoped), func(t *testing.T) {
			t.Parallel()

			t.Run("new executions fit the Postgres column", func(t *testing.T) {
				t.Parallel()
				ids := deriveIDs(t, tenantScoped, false)
				for _, id := range ids[:2] {
					if len(id) > MaxWorkflowIDLength {
						t.Errorf("workflow ID length = %d, want <= %d: %q", len(id), MaxWorkflowIDLength, id)
					}
					if n := strings.Count(id, tenantPrefix); n != 1 {
						t.Errorf("workflow ID contains tenant prefix %d times, want once: %q", n, id)
					}
				}
				if ids[0] == ids[1] {
					t.Errorf("different node sets collided on %q", ids[0])
				}
				if want := workflowIDWithSlurmNodes(base, shortNodes); ids[2] != want {
					t.Errorf("short workflow ID = %q, want unchanged %q", ids[2], want)
				}
			})

			t.Run("pre-change histories keep the legacy bound", func(t *testing.T) {
				t.Parallel()
				ids := deriveIDs(t, tenantScoped, true)
				if want := workflowIDWithSlurmNodes(base, nodesA); ids[0] != want {
					t.Errorf("pre-change workflow ID = %q, want unclamped %q", ids[0], want)
				}
			})
		})
	}
}

func TestNewModuleRequiresLogger(t *testing.T) {
	_, err := NewModule(nil, nil, nil, nil, nil, "", "", nil, nil, nil, nil, nil, "", "", nil, nil, nil, nil, nil, nil, nil)
	if err == nil || err.Error() != "logger is required" {
		t.Fatalf("NewModule with a nil logger: err = %v, want %q", err, "logger is required")
	}
}

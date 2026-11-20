// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/tracker"
)

func TestNodeSelectionConfigValidate(t *testing.T) {
	tests := []struct {
		name    string
		config  NodeSelectionConfig
		wantErr string
	}{
		{
			name:    "nothing set — no selection mode, there is no fetch-all default",
			config:  NodeSelectionConfig{},
			wantErr: "no node selection specified",
		},
		{
			name:    "hostname_regex only — a filter is not a selection mode",
			config:  NodeSelectionConfig{HostnameRegex: "^node-.*$"},
			wantErr: "no node selection specified",
		},
		{
			name:   "explicit_nodes only",
			config: NodeSelectionConfig{ExplicitNodes: []string{"node01"}},
		},
		{
			name:   "slurm_reservation only",
			config: NodeSelectionConfig{SlurmReservation: "res1"},
		},
		{
			name:   "categories only",
			config: NodeSelectionConfig{Categories: []string{"cat1"}},
		},
		{
			name:   "explicit_nodes and slurm_reservation — Slurm intersection",
			config: NodeSelectionConfig{ExplicitNodes: []string{"node01"}, SlurmReservation: "res1"},
		},
		{
			name:   "explicit_nodes and categories — NodeRegistry intersection",
			config: NodeSelectionConfig{ExplicitNodes: []string{"node01"}, Categories: []string{"cat1"}},
		},
		{
			name:    "slurm_reservation and categories — different data sources",
			config:  NodeSelectionConfig{SlurmReservation: "res1", Categories: []string{"cat1"}},
			wantErr: "mutually exclusive",
		},
		{
			name:   "node_states only — Slurm state filter",
			config: NodeSelectionConfig{NodeStates: []string{"idle"}},
		},
		{
			name:    "node_states and categories — state filtering requires slurm",
			config:  NodeSelectionConfig{NodeStates: []string{"idle"}, Categories: []string{"cat1"}},
			wantErr: "mutually exclusive",
		},
		{
			name:    "all three modes set",
			config:  NodeSelectionConfig{ExplicitNodes: []string{"node01"}, SlurmReservation: "res1", Categories: []string{"cat1"}},
			wantErr: "mutually exclusive",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.config.Validate()
			if tt.wantErr == "" {
				if err != nil {
					t.Errorf("unexpected error: %v", err)
				}
				return
			}
			if err == nil {
				t.Errorf("expected error containing %q, got nil", tt.wantErr)
				return
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("expected error containing %q, got %q", tt.wantErr, err.Error())
			}
		})
	}
}

// TestPhaseWorkflowID_TenantScoped is the regression guard for the concurrent
// cross-tenant collision the two-tenant E2E surfaced: two tenants running the same
// script on the same node group produced identical child validation workflow IDs, so
// the second run failed with "child workflow execution already started". The ID now
// carries the canonical tenant.ScopedID prefix (outside any hashed suffix), an empty
// identity reproduces the pre-scoping form, an ID-only identity still scopes, and two
// different tenants never collide, in both the readable and the hashed branches.
func TestPhaseWorkflowID_TenantScoped(t *testing.T) {
	const (
		idA, uuidA = "tenant-a", "f9915584-3ed1-4187-a027-0e233613290e"
		idB, uuidB = "tenant-b", "0ab56156-e190-45d2-b65d-b12e11c6822c"
	)

	newInput := func(script, entrypoint, phase string, phaseNum int) *PhaseRunInput {
		return &PhaseRunInput{
			Options:   ScreenTestOptions{ScriptName: script, EntrypointName: entrypoint},
			PhaseName: phase,
			PhaseNum:  phaseNum,
		}
	}

	t.Run("distinct tenants get distinct IDs in the canonical prefix form", func(t *testing.T) {
		in := newInput("local_screentest.star", "screen_test_quick_validation", "P1", 1)
		grp := &tracker.NodeGroup{ID: "31b0d9eb", Nodes: []string{"cpu-00001", "cpu-00007"}}

		unscoped := computePhaseWorkflowId(in, grp, "", "")
		a := computePhaseWorkflowId(in, grp, idA, uuidA)
		b := computePhaseWorkflowId(in, grp, idB, uuidB)

		if a == b {
			t.Fatalf("two tenants collided on the same child workflow ID: %q", a)
		}
		if a == unscoped || b == unscoped {
			t.Errorf("scoped ID must differ from the unscoped ID (a=%q b=%q unscoped=%q)", a, b, unscoped)
		}
		if want := idA + ":" + uuidA + ":"; !strings.HasPrefix(a, want) {
			t.Errorf("tenant-a ID %q lacks the canonical prefix %q", a, want)
		}
		if want := idB + ":" + uuidB + ":"; !strings.HasPrefix(b, want) {
			t.Errorf("tenant-b ID %q lacks the canonical prefix %q", b, want)
		}
	})

	t.Run("a tenant ID with no UUID still scopes (partial propagation)", func(t *testing.T) {
		in := newInput("script", "validate", "P1", 1)
		grp := &tracker.NodeGroup{ID: "group1", Nodes: []string{"node1"}}
		if got := computePhaseWorkflowId(in, grp, idA, ""); !strings.HasPrefix(got, idA+":") {
			t.Errorf("ID-only identity did not scope, reintroducing collision risk: %q", got)
		}
	})

	t.Run("empty identity reproduces the pre-scoping ID (backward compatible)", func(t *testing.T) {
		in := newInput("script", "validate", "initial_check", 1)
		grp := &tracker.NodeGroup{ID: "group1", Nodes: []string{"node1"}}
		if got := computePhaseWorkflowId(in, grp, "", ""); got != "screentest-validation-script-validate-group1-phase-1-initial_check" {
			t.Errorf("empty-identity ID changed shape: %q", got)
		}
	})

	t.Run("hashed base keeps the tenant prefix outside the hash and within length", func(t *testing.T) {
		in := newInput(strings.Repeat("x", 500), strings.Repeat("y", 500), strings.Repeat("z", 500), 999999)
		grp := &tracker.NodeGroup{ID: strings.Repeat("w", 500), Nodes: []string{"node1"}}

		a := computePhaseWorkflowId(in, grp, idA, uuidA)
		b := computePhaseWorkflowId(in, grp, idB, uuidB)
		if len(a) > 255 || len(b) > 255 {
			t.Errorf("hashed IDs exceed the 255 limit (a=%d b=%d)", len(a), len(b))
		}
		if a == b {
			t.Fatalf("hashed fallback collided across tenants: %q", a)
		}
		// The tenant prefix stays outside the hashed suffix, so the ID is still attributable.
		if want := idA + ":" + uuidA + ":screentest-validation-"; !strings.HasPrefix(a, want) {
			t.Errorf("hashed ID lost the tenant prefix: %q", a)
		}
		// Empty identity keeps the exact legacy hashed base.
		if got := computePhaseWorkflowId(in, grp, "", ""); got != "screentest-validation-beda5c1637f2baa5220a2f39159f891e8275514e8cd4e7a5419d26b52b8425b5" {
			t.Errorf("empty-identity hashed ID changed: %q", got)
		}
	})

	t.Run("a readable base that fits alone but overflows once scoped is re-hashed", func(t *testing.T) {
		// Sized so the readable base is ~240 chars (under the 255 cap, so the base is
		// not hashed on its own) but the tenant prefix pushes the scoped ID over 255,
		// forcing the second, prefix-overflow branch to re-hash the base. Without that
		// branch the ID would exceed Temporal's limit.
		in := newInput(strings.Repeat("s", 50), strings.Repeat("e", 50), strings.Repeat("p", 27), 1)
		grp := &tracker.NodeGroup{ID: strings.Repeat("g", 80), Nodes: []string{"node1"}}

		// The unscoped base stays readable (still contains the node group) and within length.
		if unscoped := computePhaseWorkflowId(in, grp, "", ""); len(unscoped) > 255 || !strings.Contains(unscoped, grp.ID) {
			t.Fatalf("precondition: expected a readable base under 255 that still contains the node group, got len=%d", len(unscoped))
		}

		got := computePhaseWorkflowId(in, grp, idA, uuidA)
		if len(got) > 255 {
			t.Errorf("scoped ID overflowed the 255 limit instead of re-hashing: len=%d", len(got))
		}
		if want := idA + ":" + uuidA + ":screentest-validation-"; !strings.HasPrefix(got, want) {
			t.Errorf("re-hashed ID lost the tenant prefix: %q", got)
		}
		// The re-hash must have collapsed the readable base, so the long node-group run
		// cannot survive in the final ID.
		if strings.Contains(got, grp.ID) {
			t.Errorf("expected the base to be re-hashed, but the readable node group survived: %q", got)
		}
	})
}

// TestComputePhaseRunnerWorkflowID guards the phase-runner child ID derivation: the
// readable form is kept when it fits, the ID stays within Temporal's length limit, the
// -phase-N suffix always survives, and two distinct parent IDs that share a long prefix
// do not collide (tail truncation alone would map them to the same ID).
func TestComputePhaseRunnerWorkflowID(t *testing.T) {
	t.Run("short parent keeps the readable form", func(t *testing.T) {
		got := computePhaseRunnerWorkflowID("screen-test-abc-123", 2, MaxWorkflowIDLength)
		if want := "screen-test-abc-123-phase-2"; got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	})

	t.Run("over-budget parent stays within the limit and keeps the suffix", func(t *testing.T) {
		got := computePhaseRunnerWorkflowID(strings.Repeat("a", MaxWorkflowIDLength), 7, MaxWorkflowIDLength)
		if len(got) > MaxWorkflowIDLength {
			t.Errorf("ID length %d exceeds %d", len(got), MaxWorkflowIDLength)
		}
		if !strings.HasSuffix(got, "-phase-7") {
			t.Errorf("phase suffix dropped: %q", got)
		}
	})

	t.Run("distinct parents sharing a prefix do not collide", func(t *testing.T) {
		// Both are max length and identical except the final byte, which pure tail
		// truncation would drop; the full-parent digest keeps them distinct.
		a := strings.Repeat("a", MaxWorkflowIDLength-1) + "X"
		b := strings.Repeat("a", MaxWorkflowIDLength-1) + "Y"
		idA := computePhaseRunnerWorkflowID(a, 1, MaxWorkflowIDLength)
		idB := computePhaseRunnerWorkflowID(b, 1, MaxWorkflowIDLength)
		if idA == idB {
			t.Fatalf("distinct parents collided on the same phase ID: %q", idA)
		}
		if len(idA) > MaxWorkflowIDLength || len(idB) > MaxWorkflowIDLength {
			t.Errorf("digest IDs exceed the limit (a=%d b=%d)", len(idA), len(idB))
		}
	})
}

func TestPhaseWorkflowID(t *testing.T) {
	maxIdLen := 255
	tests := []struct {
		name           string
		scriptName     string
		entrypointName string
		phaseName      string
		nodeGroupID    string
		phaseNum       int
		expectedPrefix string
		mustContain    []string // Substrings that must be present
		mustMatch      string   // string that must match output exactly, if present
	}{
		{
			name:           "short inputs - normal case",
			scriptName:     "test_script",
			entrypointName: "validate",
			phaseName:      "initial_check",
			nodeGroupID:    "group1",
			phaseNum:       1,
			expectedPrefix: "screentest-validation-test_script-validate",
			mustContain:    []string{"group1", "phase-1", "initial_check"},
			mustMatch:      "screentest-validation-test_script-validate-group1-phase-1-initial_check",
		},
		{
			name:           "spaces in phase name are replaced with underscores",
			scriptName:     "script",
			entrypointName: "validate",
			phaseName:      "initial check with spaces",
			nodeGroupID:    "group1",
			phaseNum:       1,
			expectedPrefix: "screentest-validation",
			mustContain:    []string{"initial_check_with_spaces"},
			mustMatch:      "screentest-validation-script-validate-group1-phase-1-initial_check_with_spaces",
		},
		{
			name:           "medium length inputs - truncates script identifier",
			scriptName:     "very_long_script_name",
			entrypointName: strings.Repeat("very_long_entrypoint_name_validation_that_exceeds_limits", 4),
			phaseName:      "detailed_phase_description",
			nodeGroupID:    "long_node_group_id",
			phaseNum:       999,
			expectedPrefix: "screentest-validation",
			mustContain:    []string{"phase-999"},
			mustMatch:      "screentest-validation-very_long_script_name-very_long_entrypoint_name_validation_that_exceeds_limitsvery_long_entrypoint_name_validation_that_exceeds_limitsvery_long_entrypoint_name_validation_that_e-long_node_group_id-phase-999-detailed_phase_description",
		},
		{
			name:           "extremely long inputs - truncates script identifier",
			scriptName:     strings.Repeat("a", 100),
			entrypointName: strings.Repeat("b", 100),
			phaseName:      strings.Repeat("c", 100),
			nodeGroupID:    strings.Repeat("d", 100),
			phaseNum:       12345,
			expectedPrefix: "screentest-validation-",
			mustContain:    []string{},
			mustMatch:      "screentest-validation-aaaaaaaaaaaaaaaaaaa-dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd-phase-12345-cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
		},
		{
			name:           "large phase number",
			scriptName:     "script",
			entrypointName: "entrypoint",
			phaseName:      "phaseName",
			nodeGroupID:    "group",
			phaseNum:       999999,
			expectedPrefix: "screentest-validation",
			mustContain:    []string{"phase-999999"},
			mustMatch:      "screentest-validation-script-entrypoint-group-phase-999999-phaseName",
		},
		{
			name:           "all max length components - truncates script identifier",
			scriptName:     strings.Repeat("s", 100),
			entrypointName: strings.Repeat("e", 100),
			phaseName:      strings.Repeat("p", 100),
			nodeGroupID:    strings.Repeat("g", 100),
			phaseNum:       100,
			expectedPrefix: "screentest-validation",
			mustContain:    []string{},
			mustMatch:      "screentest-validation-sssssssssssssssssssss-gggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggg-phase-100-pppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppppp",
		},
		{
			name:           "extreme stress test - falls back to hash of inputs",
			scriptName:     strings.Repeat("x", 500),
			entrypointName: strings.Repeat("y", 500),
			phaseName:      strings.Repeat("z", 500),
			nodeGroupID:    strings.Repeat("w", 500),
			phaseNum:       999999,
			expectedPrefix: "screentest-validation",
			mustContain:    []string{},
			mustMatch:      "screentest-validation-beda5c1637f2baa5220a2f39159f891e8275514e8cd4e7a5419d26b52b8425b5",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Create test input
			input := &PhaseRunInput{
				Options: ScreenTestOptions{
					ScriptName:     tt.scriptName,
					EntrypointName: tt.entrypointName,
				},
				PhaseName: tt.phaseName,
				PhaseNum:  tt.phaseNum,
			}

			nodeGroup := &tracker.NodeGroup{
				ID:    tt.nodeGroupID,
				Nodes: []string{"node1"},
			}

			// Generate workflow ID. An empty tenant identity must reproduce the
			// pre-scoping form exactly, so every mustMatch below is also a
			// backward-compat guard.
			workflowID := computePhaseWorkflowId(input, nodeGroup, "", "")

			// Verify it's not empty
			if workflowID == "" {
				t.Fatal("workflow ID must not be empty")
			}

			// Verify length constraint - this is the critical requirement
			if len(workflowID) > maxIdLen {
				t.Errorf("FAILED: workflow ID length %d exceeds maximum %d\nID: %s", len(workflowID), maxIdLen, workflowID)
			}

			// Verify it starts with expected prefix
			if !strings.HasPrefix(workflowID, tt.expectedPrefix) {
				t.Errorf("workflow ID should start with '%s', got: %s", tt.expectedPrefix, workflowID)
			}

			// Verify required substrings are present
			for _, substr := range tt.mustContain {
				if !strings.Contains(workflowID, substr) {
					t.Errorf("workflow ID should contain '%s', got: %s", substr, workflowID)
				}
			}

			if tt.mustMatch != "" && tt.mustMatch != workflowID {
				t.Errorf("workflow ID should match '%s', got: %s", tt.mustMatch, workflowID)
			}
		})
	}
}

func TestComputeNodeStatuses_DeterminismAndMapping(t *testing.T) {
	nodes := []string{"n1", "n2", "n3", "n4"}

	mkVR := func(result bool, bads map[string]string) *ValidatorResult {
		return &ValidatorResult{
			Result:        result,
			FailureReason: "",
			KnownBadNodes: bads,
		}
	}
	// Helper that also sets SkippedNodes to exercise "skipped" mapping in failures
	mkVRWithSkip := func(result bool, bads map[string]string, skips map[string]string) *ValidatorResult {
		return &ValidatorResult{
			Result:        result,
			FailureReason: "",
			KnownBadNodes: bads,
			SkippedNodes:  skips,
		}
	}

	cases := []struct {
		name       string
		vr1        *ValidatorResult
		vr2        *ValidatorResult
		phaseError string
		want       map[string]history.EventType
		canceled   bool
	}{
		{
			name:       "success_no_bad_nodes_all_succeeded",
			vr1:        mkVR(true, map[string]string{}),
			vr2:        mkVR(true, map[string]string{}),
			phaseError: "",
			want:       map[string]history.EventType{"n1": history.EventTypePassed, "n2": history.EventTypePassed, "n3": history.EventTypePassed, "n4": history.EventTypePassed},
			canceled:   false,
		},
		{
			name:       "success_with_bad_nodes_bad_failed_others_succeeded",
			vr1:        mkVR(true, map[string]string{"n2": "xid", "n4": "hw"}),
			vr2:        mkVR(true, map[string]string{"n4": "hw", "n2": "xid"}), // different insertion order
			phaseError: "",
			want:       map[string]history.EventType{"n1": history.EventTypePassed, "n2": history.EventTypeFailed, "n3": history.EventTypePassed, "n4": history.EventTypeFailed},
			canceled:   false,
		},
		{
			name:       "failure_no_bad_nodes_all_unknown",
			vr1:        mkVR(false, map[string]string{}),
			vr2:        mkVR(false, map[string]string{}),
			phaseError: "some failure",
			want:       map[string]history.EventType{"n1": history.EventTypeUnknown, "n2": history.EventTypeUnknown, "n3": history.EventTypeUnknown, "n4": history.EventTypeUnknown},
			canceled:   false,
		},
		{
			name:       "failure_with_bad_nodes_and_explicit_skips",
			vr1:        mkVRWithSkip(false, map[string]string{"n2": "Insufficient number of nodes per rack", "n3": "XID"}, map[string]string{"n2": "Rack distribution validation"}),
			vr2:        mkVRWithSkip(false, map[string]string{"n3": "XID", "n2": "Insufficient number of nodes per rack"}, map[string]string{"n2": "Rack distribution validation"}),
			phaseError: "failed",
			want:       map[string]history.EventType{"n1": history.EventTypeUnknown, "n2": history.EventTypeSkipped, "n3": history.EventTypeFailed, "n4": history.EventTypeUnknown},
			canceled:   false,
		},
		{
			name:       "canceled_no_bad_nodes_all_unknown",
			vr1:        mkVR(false, map[string]string{}),
			vr2:        mkVR(false, map[string]string{}),
			phaseError: "",
			want:       map[string]history.EventType{"n1": history.EventTypeUnknown, "n2": history.EventTypeUnknown, "n3": history.EventTypeUnknown, "n4": history.EventTypeUnknown},
			canceled:   true,
		},
		{
			name:       "canceled_with_bad_nodes",
			vr1:        mkVR(false, map[string]string{"n2": "xid"}),
			vr2:        mkVR(false, map[string]string{"n2": "xid"}),
			phaseError: "",
			want:       map[string]history.EventType{"n1": history.EventTypeUnknown, "n2": history.EventTypeFailed, "n3": history.EventTypeUnknown, "n4": history.EventTypeUnknown},
			canceled:   true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got1 := computeNodeStatuses(nodes, tc.vr1, tc.phaseError, tc.canceled)
			got2 := computeNodeStatuses(nodes, tc.vr2, tc.phaseError, tc.canceled)

			// both runs must produce the same results
			if len(got1) != len(tc.want) {
				t.Fatalf("unexpected length: got %d want %d", len(got1), len(tc.want))
			}
			for n, want := range tc.want {
				if got1[n] != want {
					t.Errorf("got1[%s]=%s want %s", n, got1[n], want)
				}
				if got2[n] != want {
					t.Errorf("got2[%s]=%s want %s", n, got2[n], want)
				}
			}
		})
	}
}

func TestEffectiveNodeLockMode(t *testing.T) {
	tests := []struct {
		name string
		mode NodeLockMode
		want NodeLockMode
	}{
		{"empty maps to all-or-nothing", NodeLockMode(""), NodeLockAllOrNothing},
		{"all-or-nothing", NodeLockAllOrNothing, NodeLockAllOrNothing},
		{"best-effort", NodeLockBestEffort, NodeLockBestEffort},
		{"none", NodeLockNone, NodeLockNone},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := ScreenTestOptions{NodeLockMode: tt.mode}
			if got := o.effectiveNodeLockMode(); got != tt.want {
				t.Errorf("effectiveNodeLockMode() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestNodeLockModeValidate(t *testing.T) {
	tests := []struct {
		name    string
		mode    NodeLockMode
		wantErr bool
	}{
		{"empty is valid", NodeLockMode(""), false},
		{"all-or-nothing", NodeLockAllOrNothing, false},
		{"best-effort", NodeLockBestEffort, false},
		{"none", NodeLockNone, false},
		{"typo near none", NodeLockMode("non"), true},
		{"typo in best-effort", NodeLockMode("bes_effort"), true},
		{"arbitrary string", NodeLockMode("locked"), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.mode.validate()
			if (err != nil) != tt.wantErr {
				t.Errorf("validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

// TestComputePhaseRunnerWorkflowID_PostgresBound pins that a parent ID near
// Postgres' 255-character workflow_id column still yields a storable child ID,
// while the legacy bound keeps the readable pre-change form for replay
func TestComputePhaseRunnerWorkflowID_PostgresBound(t *testing.T) {
	t.Parallel()

	parent := strings.Repeat("p", 250)
	t.Run("new bound", func(t *testing.T) {
		t.Parallel()
		got := computePhaseRunnerWorkflowID(parent, 3, MaxWorkflowIDLength)
		if len(got) > MaxWorkflowIDLength {
			t.Errorf("ID length %d exceeds %d: %q", len(got), MaxWorkflowIDLength, got)
		}
		if !strings.HasSuffix(got, "-phase-3") {
			t.Errorf("phase suffix dropped: %q", got)
		}
	})
	t.Run("new bound keeps runes whole", func(t *testing.T) {
		t.Parallel()
		got := computePhaseRunnerWorkflowID(strings.Repeat("a", 229)+strings.Repeat("é", 10), 3, MaxWorkflowIDLength)
		if !utf8.ValidString(got) {
			t.Errorf("phase ID is not valid UTF-8: %q", got)
		}
		if len(got) > MaxWorkflowIDLength || !strings.HasSuffix(got, "-phase-3") {
			t.Errorf("phase ID %q is over %d bytes or lost its suffix", got, MaxWorkflowIDLength)
		}
	})
	t.Run("legacy bound", func(t *testing.T) {
		t.Parallel()
		if got, want := computePhaseRunnerWorkflowID(parent, 3, legacyMaxWorkflowIDLength), parent+"-phase-3"; got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	})
}

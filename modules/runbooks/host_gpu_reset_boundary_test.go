// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
)

func TestHostGPUResetIdentity(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		value   any
		payload string
	}{
		{"GPUResetResult", &GPUResetResult{}, `{}`},
		{"TriageIbInterfaceResult", &TriageIbInterfaceResult{Success: true}, `{"Success":true}`},
		{"TriageMlxFwResetResult", &TriageMlxFwResetResult{Success: true}, `{"Success":true}`},
		{"ibNetworkDevice", ibNetworkDevice{}, `{}`},
		{"lockGPUServicesResult", &lockGPUServicesResult{lockedServices: []string{"operator-service"}}, `{}`},
		{"unlockGPUServicesResult", &unlockGPUServicesResult{}, `{}`},
		{"GPUResetFailureCategory", GPUResetFailureRestore, `"restore_failed"`},
		{"GPUResetError", &GPUResetError{Category: GPUResetFailureReset, NodeID: "node-1", ExitCode: 9, Details: "diagnostic"}, `{"Category":"reset_failed","NodeID":"node-1","ExitCode":9,"Details":"diagnostic","Cause":null}`},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			typ := reflect.TypeOf(tc.value)
			if typ.Kind() == reflect.Pointer {
				typ = typ.Elem()
			}
			if typ.PkgPath() != "github.com/dsx-ai-factory/remediation-orchestrator/modules/runbooks" || typ.Name() != tc.name {
				t.Fatalf("type identity=%v", typ)
			}
			data, err := json.Marshal(tc.value)
			if err != nil || string(data) != tc.payload {
				t.Fatalf("payload=%s err=%v", data, err)
			}
			for _, registered := range (&Module{}).StarTypes() {
				if registered.ReflectType() == typ {
					t.Fatalf("internal type unexpectedly registered: %v", typ)
				}
			}
		})
	}
}

func TestHostGPUResetErrorBoundary(t *testing.T) {
	t.Parallel()
	cause := errors.New("transport sentinel")
	for _, tc := range []struct {
		name     string
		result   *command.ExecuteCommandResult
		cause    error
		category GPUResetFailureCategory
		detail   string
	}{
		{name: "cause", cause: cause, category: GPUResetFailureUnknown},
		{name: "nil result", category: GPUResetFailureUnknown},
		{name: "full result transport", result: &command.ExecuteCommandResult{ExitCode: 9, Stdout: strings.Repeat("a", 5000), Stderr: strings.Repeat("b", 5000)}, category: GPUResetFailureReset, detail: strings.Repeat("b", 4096)},
		{name: "both streams", result: &command.ExecuteCommandResult{ExitCode: 10, Stdout: " out ", Stderr: " err "}, category: GPUResetFailureRestore, detail: "out \n err"},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			args := &GPUResetArgs{config: &ClusterConfig{GPUsPerNode: "2"}, nodeID: "before"}
			var before command.ExecuteCommandResult
			if tc.result != nil {
				before = *tc.result
			}
			m := &Module{command: &mockCommandModule{executeCommandFunc: func(_ workflow.Context, a command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
				if a.NodeID != "before" || !a.DisableUserTimeout || a.CancellationGracePeriod != 5*time.Minute || a.Timeout != 0 {
					t.Errorf("controls=%+v", a)
				}
				args.nodeID = "after"
				return tc.result, tc.cause
			}}}
			var result *GPUResetResult
			var got error
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.ExecuteWorkflow(func(ctx workflow.Context) error { result, got = GPUResetImpl(ctx, m, args); return nil })
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			var typed *GPUResetError
			if result != nil || !errors.As(got, &typed) {
				t.Fatalf("result=%v error=%T %v", result, got, got)
			}
			if typed.NodeID != "after" || typed.Category != tc.category || typed.Details != tc.detail {
				t.Fatalf("typed=%+v", typed)
			}
			if tc.cause != nil && (typed.Cause != tc.cause || errors.Unwrap(got) != tc.cause || !errors.Is(fmt.Errorf("outer: %w", got), tc.cause)) {
				t.Fatalf("cause identity lost: %v", got)
			}
			if tc.result == nil && tc.cause == nil && (typed.Cause == nil || typed.Cause.Error() != "command returned no result") {
				t.Fatal(got)
			}
			if tc.result != nil {
				if *tc.result != before {
					t.Fatal("transport output mutated")
				}
				want := fmt.Sprintf("GPU reset failed on node after with exit code %d (%s): %s", tc.result.ExitCode, tc.category, tc.detail)
				if got.Error() != want || typed.Cause != nil || errors.Unwrap(got) != nil || typed.ExitCode != tc.result.ExitCode {
					t.Fatalf("error=%v want=%s", got, want)
				}
			} else if got.Error() != fmt.Sprintf("GPU reset failed on node after (%s): %v", tc.category, typed.Cause) {
				t.Fatal(got)
			}
		})
	}
}

func TestHostGPUResetServiceCandidates(t *testing.T) {
	t.Parallel()
	original := slices.Clone(gpuResetServiceOrder)
	got, err := gpuResetServiceCandidates([]string{original[0], "operator-a", "operator-a", "operator-b"})
	want := append(slices.Clone(original), "operator-a", "operator-b")
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("services=%v err=%v want=%v", got, err, want)
	}
	got[0] = "changed"
	if !slices.Equal(original, gpuResetServiceOrder) {
		t.Fatal("default order aliases result")
	}
}

func TestHostGPUResetShellBytes(t *testing.T) {
	t.Parallel()
	// Digests were captured from the unchanged parent before extraction.
	for _, tc := range []struct {
		name     string
		count    int
		services []string
		hash     string
	}{
		{"empty", 1, nil, "a445c81909a99e4cefd8be593f79f0ac788ecf30abf8969618ead23499643e3e"},
		{"synthetic", 2, []string{"operator-a", "operator-b@instance.service"}, "2a9ae25fd8c93f4a669262ff67a42cde2197707a79671e9b76e52bdb8276477d"},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := fmt.Sprintf("%x", sha256.Sum256([]byte(gpuResetScript(tc.count, tc.services))))
			if got != tc.hash {
				t.Fatalf("shell sha256=%s want=%s", got, tc.hash)
			}
		})
	}
}

func TestHostGPUResetLegacyReadTiming(t *testing.T) {
	t.Parallel()
	config := &ClusterConfig{GPUsPerNode: "1"}
	args := &GPUResetArgs{config: config, nodeID: "count-node"}
	var order []string
	m := &Module{}
	m.command = &mockCommandModule{executeCommandFunc: func(_ workflow.Context, a command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
		order = append(order, a.NodeID+":"+a.Command+" "+strings.Join(a.Args, " "))
		switch len(order) {
		case 1:
			config.GPUsPerNode = "2"
			args.nodeID = "check-node"
			m.lockGPUServicesImpl = func(_ workflow.Context, _ *Module, a *lockGPUServicesArgs) (*lockGPUServicesResult, error) {
				if a.nodeID != "check-node" || !slices.Equal(a.services, append(slices.Clone(legacyGPUResetBlockers), "cuda-dcgm")) {
					t.Fatalf("lock args=%+v", a)
				}
				order = append(order, "lock")
				args.nodeID = "reset-node"
				return &lockGPUServicesResult{lockedServices: []string{"operator-a", "cuda-dcgm", "operator-b"}}, nil
			}
			return &command.ExecuteCommandResult{Stdout: "2"}, nil
		case 4:
			return &command.ExecuteCommandResult{Stdout: "GPU0 was successfully reset.\nGPU1 was successfully reset."}, nil
		case 5:
			args.nodeID = "unlock-node"
			m.unlockGPUServicesImpl = func(_ workflow.Context, _ *Module, a *unlockGPUServicesArgs) (*unlockGPUServicesResult, error) {
				order = append(order, "unlock")
				if a.nodeID != "unlock-node" || !slices.Equal(a.services, []string{"operator-a", "operator-b"}) {
					t.Fatalf("unlock args=%+v", a)
				}
				return &unlockGPUServicesResult{}, nil
			}
		}
		return &command.ExecuteCommandResult{}, nil
	}}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.OnGetVersion(gpuResetScriptVersion, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		result, err := GPUResetImpl(ctx, m, args)
		if result == nil && err == nil {
			t.Error("missing result")
		}
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	want := []string{"count-node:nvidia-smi -L 2>/dev/null | wc -l ", "check-node:sudo lsof /dev/nvidia* | systemctl ", "lock", "reset-node:sudo nvidia-smi --gpu-reset", "reset-node:nvidia-smi ", "unlock"}
	if !slices.Equal(order, want) {
		t.Fatalf("order=%v want=%v", order, want)
	}
}

func TestDeviceNetworkReadTiming(t *testing.T) {
	t.Parallel()
	args := &TriageMlxFwResetArgs{config: &ClusterConfig{}, nodeID: "validate-node"}
	originalConfig := args.config
	var order []string
	m := &Module{ssh: &mockCommandModule{executeCommandFunc: func(workflow.Context, command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
		t.Fatal("stale executor")
		return nil, nil
	}}}
	m.validateHostPresentImpl = func(_ workflow.Context, _ *Module, a *validateHostPresentArgs) (*validateHostPresentResult, error) {
		if a.config != originalConfig || a.nodeID != "validate-node" {
			t.Fatalf("validate args=%+v", a)
		}
		order = append(order, "validate")
		args.nodeID = "command-node"
		args.config = &ClusterConfig{}
		m.ssh = &mockCommandModule{executeCommandFunc: func(_ workflow.Context, a command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
			if a.NodeID != "command-node" || a.Timeout != 15*time.Minute {
				t.Fatalf("command=%+v", a)
			}
			order = append(order, "journal")
			args.nodeID = "reset-node"
			m.powerResetNodeImpl = func(_ workflow.Context, _ *Module, a *PowerResetNodeArgs) (*PowerResetNodeResult, error) {
				if a.config != args.config || a.nodeID != "reset-node" {
					t.Fatalf("reset args=%+v", a)
				}
				order = append(order, "reset")
				args.nodeID = "health-node"
				m.healthCheckImpl = func(_ workflow.Context, _ *Module, a *HealthCheckArgs) (*HealthCheckResult, error) {
					if a.nodeID != "health-node" || a.config != args.config {
						t.Fatalf("health args=%+v", a)
					}
					order = append(order, "health")
					return &HealthCheckResult{Results: &ResultsReport{Result: "PASS"}}, nil
				}
				return &PowerResetNodeResult{}, nil
			}
			return &command.ExecuteCommandResult{Stdout: "ordinary boot"}, nil
		}}
		return &validateHostPresentResult{}, nil
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		r, e := triageMlxFwResetProdRunbook(ctx, m, args)
		if r == nil || !r.Success {
			t.Errorf("result=%v", r)
		}
		return e
	})
	if e := env.GetWorkflowError(); e != nil {
		t.Fatal(e)
	}
	if !slices.Equal(order, []string{"validate", "journal", "reset", "health"}) {
		t.Fatal(order)
	}
}

func TestDeviceServiceEmptyResults(t *testing.T) {
	t.Parallel()
	m := &Module{command: &mockCommandModule{}}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		locked, e := lockGPUServicesImpl(ctx, m, &lockGPUServicesArgs{nodeID: "node-1"})
		if e != nil || locked == nil || locked.lockedServices != nil {
			t.Fatalf("lock=%+v error=%v", locked, e)
		}
		unlocked, e := unlockGPUServicesImpl(ctx, m, &unlockGPUServicesArgs{nodeID: "node-1"})
		if e != nil || unlocked == nil {
			t.Fatalf("unlock=%+v error=%v", unlocked, e)
		}
		return nil
	})
	if e := env.GetWorkflowError(); e != nil {
		t.Fatal(e)
	}
}

func TestDeviceNetworkArguments(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, want string
		run        func(workflow.Context) error
	}{
		{"ib nil", "arguments cannot be nil", func(ctx workflow.Context) error {
			_, e := triageIbInterface(ctx, &Module{}, nil)
			return e
		}},
		{"ib node", "invalid node ID", func(ctx workflow.Context) error {
			_, e := triageIbInterface(ctx, &Module{}, &TriageIbInterfaceArgs{})
			return e
		}},
		{"ib config", "invalid config", func(ctx workflow.Context) error {
			_, e := triageIbInterface(ctx, &Module{}, &TriageIbInterfaceArgs{nodeID: "node-1"})
			return e
		}},
		{"firmware nil", "arguments cannot be nil", func(ctx workflow.Context) error {
			_, e := triageMlxFwResetProdRunbook(ctx, &Module{}, nil)
			return e
		}},
		{"firmware config", "config cannot be nil", func(ctx workflow.Context) error {
			_, e := triageMlxFwResetProdRunbook(ctx, &Module{}, &TriageMlxFwResetArgs{})
			return e
		}},
		{"firmware node", "nodeID cannot be empty", func(ctx workflow.Context) error {
			_, e := triageMlxFwResetProdRunbook(ctx, &Module{}, &TriageMlxFwResetArgs{config: &ClusterConfig{}})
			return e
		}},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				if e := tc.run(ctx); e == nil || e.Error() != tc.want {
					t.Fatalf("error=%v want=%s", e, tc.want)
				}
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

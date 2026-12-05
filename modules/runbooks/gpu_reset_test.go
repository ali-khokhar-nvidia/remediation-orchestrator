// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
)

type mockCommandModule struct {
	result              *command.ExecuteCommandResult
	err                 error
	calls               []command.ExecuteCommandArgs
	executeCommandFunc  func(ctx workflow.Context, args command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error)
	waitForResponseFunc func(workflow.Context, command.WaitForResponseArgs) (*command.WaitForResponseResult, error)
}

func (m *mockCommandModule) ExecuteCommand(ctx workflow.Context, args command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
	m.calls = append(m.calls, args)
	if m.executeCommandFunc != nil {
		return m.executeCommandFunc(ctx, args)
	}
	return m.result, m.err
}

func (m *mockCommandModule) WaitForResponse(ctx workflow.Context, args command.WaitForResponseArgs) (*command.WaitForResponseResult, error) {
	if m.waitForResponseFunc != nil {
		return m.waitForResponseFunc(ctx, args)
	}
	return &command.WaitForResponseResult{Reachable: true, Attempts: 1}, nil
}

func TestGPUResetImpl(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		args          *GPUResetArgs
		result        *command.ExecuteCommandResult
		executeErr    error
		wantErr       string
		wantCategory  GPUResetFailureCategory
		wantCallCount int
	}{
		{
			name:          "nil args",
			wantErr:       "args or config is nil",
			wantCallCount: 0,
		},
		{
			name:          "empty GPU count",
			args:          &GPUResetArgs{config: &ClusterConfig{}, nodeID: "node-1"},
			wantErr:       "GPUsPerNode is empty",
			wantCallCount: 0,
		},
		{
			name:          "invalid GPU count",
			args:          &GPUResetArgs{config: &ClusterConfig{GPUsPerNode: "four"}, nodeID: "node-1"},
			wantErr:       "invalid GPUsPerNode",
			wantCallCount: 0,
		},
		{
			name:          "non-positive GPU count",
			args:          &GPUResetArgs{config: &ClusterConfig{GPUsPerNode: "0"}, nodeID: "node-1"},
			wantErr:       "invalid GPUsPerNode",
			wantCallCount: 0,
		},
		{
			name: "invalid additional service",
			args: &GPUResetArgs{
				config:             &ClusterConfig{GPUsPerNode: "4"},
				nodeID:             "node-1",
				additionalServices: []string{"invalid service"},
			},
			wantErr:       "invalid GPU reset service name",
			wantCallCount: 0,
		},
		{
			name: "additional service cannot start with an option prefix",
			args: &GPUResetArgs{
				config:             &ClusterConfig{GPUsPerNode: "4"},
				nodeID:             "node-1",
				additionalServices: []string{"--help"},
			},
			wantErr:       "invalid GPU reset service name",
			wantCallCount: 0,
		},
		{
			name: "too many additional services",
			args: &GPUResetArgs{
				config:             &ClusterConfig{GPUsPerNode: "4"},
				nodeID:             "node-1",
				additionalServices: make([]string, gpuResetMaxAdditionalServices+1),
			},
			wantErr:       "accepts at most",
			wantCallCount: 0,
		},
		{
			name:          "command error",
			args:          &GPUResetArgs{config: &ClusterConfig{GPUsPerNode: "4"}, nodeID: "node-1"},
			executeErr:    errors.New("remote command failed"),
			wantErr:       "GPU reset failed",
			wantCategory:  GPUResetFailureUnknown,
			wantCallCount: 1,
		},
		{
			name:          "missing command result",
			args:          &GPUResetArgs{config: &ClusterConfig{GPUsPerNode: "4"}, nodeID: "node-1"},
			wantErr:       "command returned no result",
			wantCategory:  GPUResetFailureUnknown,
			wantCallCount: 1,
		},
		{
			name:          "active compute is unsafe",
			args:          &GPUResetArgs{config: &ClusterConfig{GPUsPerNode: "4"}, nodeID: "node-1"},
			result:        &command.ExecuteCommandResult{ExitCode: 3, Stdout: "1234, python", Stderr: "ABORT: compute applications are active"},
			wantErr:       "exit code 3",
			wantCategory:  GPUResetFailureUnsafeActiveCompute,
			wantCallCount: 1,
		},
		{
			name:          "reset failure is fallback eligible",
			args:          &GPUResetArgs{config: &ClusterConfig{GPUsPerNode: "4"}, nodeID: "node-1"},
			result:        &command.ExecuteCommandResult{ExitCode: 9, Stdout: "GPU is in use", Stderr: "RESULT: FAILURE"},
			wantErr:       "GPU is in use",
			wantCategory:  GPUResetFailureReset,
			wantCallCount: 1,
		},
		{
			name:          "reset timeout is reported distinctly",
			args:          &GPUResetArgs{config: &ClusterConfig{GPUsPerNode: "4"}, nodeID: "node-1"},
			result:        &command.ExecuteCommandResult{ExitCode: 12, Stderr: "GPU reset timed out after 600 seconds"},
			wantErr:       "timed out after 600 seconds",
			wantCategory:  GPUResetFailureTimeout,
			wantCallCount: 1,
		},
		{
			name: "success",
			args: &GPUResetArgs{
				config:             &ClusterConfig{GPUsPerNode: "4"},
				nodeID:             "node-1",
				additionalServices: []string{"provider-collector"},
			},
			result:        &command.ExecuteCommandResult{ExitCode: 0, Stdout: "RESULT: SUCCESS"},
			wantCallCount: 1,
		},
	}

	for _, tt := range tests {
		testCase := tt
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			mock := &mockCommandModule{result: testCase.result, err: testCase.executeErr}
			module := &Module{command: mock}
			var result *GPUResetResult
			var runErr error

			suite := &testsuite.WorkflowTestSuite{}
			env := suite.NewTestWorkflowEnvironment()
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				result, runErr = GPUResetImpl(ctx, module, testCase.args)
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("workflow failed: %v", err)
			}

			if testCase.wantErr == "" {
				if runErr != nil {
					t.Fatalf("GPUResetImpl() unexpected error: %v", runErr)
				}
				if result == nil {
					t.Fatal("GPUResetImpl() returned a nil result")
				}
			} else {
				if runErr == nil || !strings.Contains(runErr.Error(), testCase.wantErr) {
					t.Fatalf("GPUResetImpl() error = %v, want error containing %q", runErr, testCase.wantErr)
				}
				if testCase.wantCategory != "" {
					var resetErr *GPUResetError
					if !errors.As(runErr, &resetErr) {
						t.Fatalf("GPUResetImpl() error type = %T, want *GPUResetError", runErr)
					}
					if resetErr.Category != testCase.wantCategory {
						t.Fatalf("GPUResetImpl() category = %q, want %q", resetErr.Category, testCase.wantCategory)
					}
				}
			}

			if len(mock.calls) != testCase.wantCallCount {
				t.Fatalf("ExecuteCommand() call count = %d, want %d", len(mock.calls), testCase.wantCallCount)
			}
			if testCase.wantCallCount == 1 {
				assertGPUResetCommand(t, mock.calls[0], "node-1", 4, testCase.args.additionalServices)
			}
		})
	}
}

func assertGPUResetCommand(t *testing.T, got command.ExecuteCommandArgs, nodeID string, expectedGPUCount int, additionalServices []string) {
	t.Helper()
	if got.NodeID != nodeID {
		t.Errorf("NodeID = %q, want %q", got.NodeID, nodeID)
	}
	if got.Command != "sudo" {
		t.Errorf("Command = %q, want sudo", got.Command)
	}
	if len(got.Args) != 3 || got.Args[0] != "bash" || got.Args[1] != "-c" {
		t.Fatalf("Args = %#v, want bash -c <script>", got.Args)
	}
	serviceCandidates, err := gpuResetServiceCandidates(additionalServices)
	if err != nil {
		t.Fatalf("gpuResetServiceCandidates() error: %v", err)
	}
	if got.Args[2] != gpuResetScript(expectedGPUCount, serviceCandidates) {
		t.Error("command does not contain the expected reset script")
	}
	if got.Timeout != 0 {
		t.Errorf("Timeout = %v, want no user timeout", got.Timeout)
	}
	if !got.DisableUserTimeout {
		t.Error("DisableUserTimeout = false, want true")
	}
	if got.CancellationGracePeriod != gpuResetCancellationGracePeriod {
		t.Errorf("CancellationGracePeriod = %v, want %v", got.CancellationGracePeriod, gpuResetCancellationGracePeriod)
	}
}

func TestGPUResetCancellationGraceExceedsCleanupWait(t *testing.T) {
	t.Parallel()

	const cancellationGraceSafetyMargin = 60 * time.Second
	maximumRestoreWait := time.Duration(gpuResetServiceRestoreWaitAttempts-1) * time.Duration(gpuResetServiceStatePollSeconds) * time.Second
	cleanupCommands := 4 + 2*(len(gpuResetServiceOrder)+gpuResetMaxAdditionalServices)
	maximumCleanupRetryWait := time.Duration(cleanupCommands*(gpuResetCleanupCommandAttempts-1)*gpuResetServiceStatePollSeconds) * time.Second
	minimumGrace := maximumRestoreWait + maximumCleanupRetryWait + cancellationGraceSafetyMargin
	if gpuResetCancellationGracePeriod < minimumGrace {
		t.Fatalf("cancellation grace = %v, want at least restore wait %v plus cleanup retry wait %v plus margin %v", gpuResetCancellationGracePeriod, maximumRestoreWait, maximumCleanupRetryWait, cancellationGraceSafetyMargin)
	}
}

func TestGPUResetScriptBehavior(t *testing.T) {
	// Finish writing shared executables before parallel tests fork processes;
	// inherited writable descriptors can otherwise cause ETXTBSY on Linux.
	fakeBin := installGPUResetTestCommands(t, t.TempDir())
	t.Parallel()

	tests := []struct {
		name            string
		environment     map[string]string
		activeServices  []string
		wantExitCode    int
		wantOutput      string
		wantServicesUp  bool
		wantMasksAbsent bool
		wantActions     []string
		wantNoActions   []string
	}{
		{
			name:            "successful reset restores original state",
			wantServicesUp:  true,
			wantMasksAbsent: true,
			wantActions:     []string{"mask:cmd", "stop:cmd"},
		},
		{
			name:            "successful reset restores every originally active service",
			activeServices:  gpuResetServiceOrder,
			wantServicesUp:  true,
			wantMasksAbsent: true,
			wantActions:     []string{"mask:cmd", "stop:cmd", "mask:nvsm", "stop:nvsm", "start:nvsm", "mask:nvsm-notifier", "stop:nvsm-notifier"},
		},
		{
			name: "base NVIDIA module removed as a dependency is restored before reset",
			environment: map[string]string{
				"MODPROBE_REMOVE_BASE_NVIDIA": "1",
			},
			wantServicesUp:  true,
			wantMasksAbsent: true,
			wantActions:     []string{"load:nvidia"},
		},
		{
			name: "service aliases are managed once by canonical name",
			environment: map[string]string{
				"DCGM_ALIAS": "1",
			},
			activeServices:  []string{"nvidia-dcgm"},
			wantOutput:      "alias: dcgm -> nvidia-dcgm",
			wantServicesUp:  true,
			wantMasksAbsent: true,
			wantActions:     []string{"mask:nvidia-dcgm", "stop:nvidia-dcgm", "start:nvidia-dcgm"},
			wantNoActions:   []string{"mask:dcgm", "stop:dcgm", "start:dcgm"},
		},
		{
			name: "delayed service activation is polled",
			environment: map[string]string{
				"DELAY_START": "slurmd",
			},
			wantServicesUp:  true,
			wantMasksAbsent: true,
		},
		{
			name: "delayed service stop is polled",
			environment: map[string]string{
				"DELAY_STOP": "slurmd",
			},
			wantServicesUp:  true,
			wantMasksAbsent: true,
		},
		{
			name: "termination after mask restores services and masks",
			environment: map[string]string{
				"TERM_AFTER_MASK": "slurmd",
			},
			wantExitCode:    130,
			wantServicesUp:  true,
			wantMasksAbsent: true,
		},
		{
			name: "hangup after mask restores services and masks",
			environment: map[string]string{
				"HUP_AFTER_MASK": "slurmd",
			},
			wantExitCode:    129,
			wantServicesUp:  true,
			wantMasksAbsent: true,
		},
		{
			name: "termination after module unload restores modules and services",
			environment: map[string]string{
				"TERM_AFTER_UNLOAD": "gdrdrv",
			},
			wantExitCode:    130,
			wantServicesUp:  true,
			wantMasksAbsent: true,
		},
		{
			name: "termination during unmask does not interrupt cleanup",
			environment: map[string]string{
				"TERM_DURING_UNMASK": "nvidia-persistenced",
			},
			wantServicesUp:  true,
			wantMasksAbsent: true,
		},
		{
			name: "termination during service start does not interrupt cleanup",
			environment: map[string]string{
				"TERM_DURING_START": "slurmd",
			},
			wantServicesUp:  true,
			wantMasksAbsent: true,
		},
		{
			name: "partial mask failure only removes masks created by this attempt",
			environment: map[string]string{
				"FAIL_MASK": "slurmd",
			},
			wantExitCode:    4,
			wantServicesUp:  true,
			wantMasksAbsent: true,
			wantNoActions:   []string{"unmask:cmd"},
		},
		{
			name: "compute query failure is a precondition failure",
			environment: map[string]string{
				"COMPUTE_QUERY_FAIL": "1",
			},
			wantExitCode:    2,
			wantOutput:      "failed to query compute applications",
			wantServicesUp:  true,
			wantMasksAbsent: true,
		},
		{
			name: "lsof holder prevents reset",
			environment: map[string]string{
				"LSOF_MODE": "holder",
			},
			wantExitCode:    6,
			wantOutput:      "GPU device holders remain",
			wantServicesUp:  true,
			wantMasksAbsent: true,
		},
		{
			name: "lsof inspection error fails closed",
			environment: map[string]string{
				"LSOF_MODE": "error",
			},
			wantExitCode:    2,
			wantOutput:      "lsof GPU holder check failed",
			wantServicesUp:  true,
			wantMasksAbsent: true,
		},
		{
			name: "fuser holder prevents reset",
			environment: map[string]string{
				"FUSER_MODE": "holder",
			},
			wantExitCode:    7,
			wantOutput:      "GPU device holders remain",
			wantServicesUp:  true,
			wantMasksAbsent: true,
		},
		{
			name: "fuser inspection error fails closed",
			environment: map[string]string{
				"FUSER_MODE": "error",
			},
			wantExitCode:    2,
			wantOutput:      "fuser GPU holder check failed",
			wantServicesUp:  true,
			wantMasksAbsent: true,
		},
		{
			name: "GPU list failure is a precondition failure",
			environment: map[string]string{
				"GPU_LIST_FAIL_CALL": "1",
			},
			wantExitCode:    2,
			wantOutput:      "failed to list GPUs",
			wantServicesUp:  true,
			wantMasksAbsent: true,
		},
		{
			name: "post-reset GPU list failure is a verification failure",
			environment: map[string]string{
				"GPU_LIST_FAIL_CALL": "2",
			},
			wantExitCode:    11,
			wantOutput:      "nvidia-smi failed after reset",
			wantServicesUp:  true,
			wantMasksAbsent: true,
		},
		{
			name: "transitional service state aborts without mutation",
			environment: map[string]string{
				"TRANSITIONAL_SERVICE": "slurmd",
			},
			wantExitCode:    2,
			wantOutput:      "transitional or unknown state",
			wantServicesUp:  true,
			wantMasksAbsent: true,
			wantNoActions:   []string{"mask:slurmd", "stop:slurmd"},
		},
		{
			name: "failed service state is preserved",
			environment: map[string]string{
				"FAILED_SERVICE": "nvidia-fabricmanager",
			},
			wantServicesUp:  true,
			wantMasksAbsent: true,
			wantNoActions:   []string{"mask:nvidia-fabricmanager", "stop:nvidia-fabricmanager"},
		},
		{
			name: "reset failure restores original state",
			environment: map[string]string{
				"RESET_FAIL": "1",
			},
			wantExitCode:    9,
			wantOutput:      "GPU reset did not succeed",
			wantServicesUp:  true,
			wantMasksAbsent: true,
		},
		{
			name: "reset timeout restores original state",
			environment: map[string]string{
				"RESET_TIMEOUT": "1",
			},
			wantExitCode:    12,
			wantOutput:      "GPU reset timed out after 600 seconds",
			wantServicesUp:  true,
			wantMasksAbsent: true,
			wantActions:     []string{"timeout:600s:nvidia-smi --gpu-reset"},
		},
		{
			name: "reset forced kill is categorized as a timeout",
			environment: map[string]string{
				"RESET_TIMEOUT":           "1",
				"RESET_TIMEOUT_EXIT_CODE": "137",
			},
			wantExitCode:    12,
			wantOutput:      "GPU reset timed out after 600 seconds",
			wantServicesUp:  true,
			wantMasksAbsent: true,
		},
		{
			name: "reset failure is not overwritten by verification",
			environment: map[string]string{
				"RESET_FAIL":         "1",
				"GPU_LIST_FAIL_CALL": "2",
			},
			wantExitCode:    9,
			wantOutput:      "GPU reset did not succeed",
			wantServicesUp:  true,
			wantMasksAbsent: true,
		},
		{
			name: "unsupported timeout options abort before node mutation",
			environment: map[string]string{
				"UNSUPPORTED_TIMEOUT": "1",
			},
			wantExitCode:    2,
			wantOutput:      "timeout command does not support the required options",
			wantServicesUp:  true,
			wantMasksAbsent: true,
			wantNoActions:   []string{"mask:cmd", "stop:cmd"},
		},
		{
			name: "restore failure overrides reset failure",
			environment: map[string]string{
				"RESET_FAIL": "1",
				"FAIL_START": "slurmd",
			},
			wantExitCode:    10,
			wantOutput:      "restoration failed",
			wantMasksAbsent: true,
		},
		{
			name: "restore failure overrides quiesce failure",
			environment: map[string]string{
				"FAIL_STOP":  "slurmd",
				"FAIL_START": "slurmd",
			},
			wantExitCode:    10,
			wantOutput:      "restoration failed",
			wantMasksAbsent: true,
		},
	}

	for _, testCase := range tests {
		testCase := testCase
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			stateDirectory := t.TempDir()
			writeTestState(t, stateDirectory, "actions", "")
			activeServices := testCase.activeServices
			if activeServices == nil {
				activeServices = []string{"nvidia-persistenced", "slurmd"}
			}
			for _, service := range activeServices {
				writeTestState(t, stateDirectory, "service-"+service, "active\n")
			}
			writeTestState(t, stateDirectory, "modules", "nvidia\ngdrdrv\nnvidia_uvm\nnvidia_drm\nnvidia_modeset\n")

			command := exec.Command("bash", "-c", gpuResetScript(2, gpuResetServiceOrder))
			command.Env = append(os.Environ(),
				"PATH="+fakeBin+":/usr/bin:/bin",
				"GPU_COUNT=2",
				"GPU_LIST_FAIL_CALL=0",
				"STATE_DIRECTORY="+stateDirectory,
				"COMPUTE_QUERY_FAIL=0",
				"LSOF_MODE=none",
				"FUSER_MODE=none",
				"RESET_FAIL=0",
				"RESET_TIMEOUT=0",
				"RESET_TIMEOUT_EXIT_CODE=124",
				"UNSUPPORTED_TIMEOUT=0",
				"FAIL_MASK=",
				"FAIL_UNMASK=",
				"FAIL_STOP=",
				"FAIL_START=",
				"FAIL_MODULE_UNLOAD=",
				"FAIL_MODULE_LOAD=",
				"MODPROBE_REMOVE_BASE_NVIDIA=0",
				"DELAY_START=",
				"DELAY_STOP=",
				"TERM_AFTER_MASK=",
				"HUP_AFTER_MASK=",
				"TERM_AFTER_UNLOAD=",
				"TERM_DURING_UNMASK=",
				"TERM_DURING_START=",
				"TRANSITIONAL_SERVICE=",
				"FAILED_SERVICE=",
				"DCGM_ALIAS=0",
			)
			for key, value := range testCase.environment {
				command.Env = append(command.Env, key+"="+value)
			}
			output, err := command.CombinedOutput()
			gotExitCode := 0
			if err != nil {
				var exitError *exec.ExitError
				if !errors.As(err, &exitError) {
					t.Fatalf("execute generated script: %v", err)
				}
				gotExitCode = exitError.ExitCode()
			}
			if gotExitCode != testCase.wantExitCode {
				t.Fatalf("exit code = %d, want %d\n%s", gotExitCode, testCase.wantExitCode, output)
			}
			if testCase.wantOutput != "" && !strings.Contains(string(output), testCase.wantOutput) {
				t.Errorf("output does not contain %q:\n%s", testCase.wantOutput, output)
			}
			if testCase.wantServicesUp {
				for _, service := range activeServices {
					state := readTestState(t, stateDirectory, "service-"+service)
					if strings.TrimSpace(state) != "active" {
						t.Errorf("service %s state = %q, want active", service, state)
					}
				}
			}
			if testCase.wantMasksAbsent {
				matches, globErr := filepath.Glob(filepath.Join(stateDirectory, "mask-*"))
				if globErr != nil {
					t.Fatalf("glob masks: %v", globErr)
				}
				if len(matches) != 0 {
					t.Errorf("runtime masks remain after script exit: %v", matches)
				}
			}
			moduleState := readTestState(t, stateDirectory, "modules")
			for _, module := range []string{"nvidia", "gdrdrv", "nvidia_uvm", "nvidia_drm", "nvidia_modeset"} {
				if !linePresent(moduleState, module) {
					t.Errorf("module %s was not restored; module state:\n%s", module, moduleState)
				}
			}
			actions := readTestState(t, stateDirectory, "actions")
			for _, action := range testCase.wantActions {
				if !linePresent(actions, action) {
					t.Errorf("action %q was not recorded; actions:\n%s", action, actions)
				}
			}
			for _, action := range testCase.wantNoActions {
				if linePresent(actions, action) {
					t.Errorf("unexpected action %q was recorded; actions:\n%s", action, actions)
				}
			}
		})
	}
}

func installGPUResetTestCommands(t *testing.T, stateDirectory string) string {
	t.Helper()
	fakeBin := filepath.Join(stateDirectory, "bin")
	if err := os.Mkdir(fakeBin, 0o755); err != nil {
		t.Fatalf("create fake command directory: %v", err)
	}
	dispatcher := `#!/usr/bin/env bash
set -u
command_name=${0##*/}
state_directory=${STATE_DIRECTORY:?}
case "$command_name" in
  timeout)
    [[ ${1:-} == --foreground ]] && shift
    [[ ${1:-} == --signal=TERM ]] && shift
    [[ ${1:-} == --kill-after=* ]] && shift
    duration=${1:-}
    shift || true
    echo "timeout:$duration:$*" >> "$state_directory/actions"
    if [[ ${UNSUPPORTED_TIMEOUT:-0} == 1 ]]; then
      exit 125
    fi
    if [[ ${RESET_TIMEOUT:-0} == 1 && ${1:-} == nvidia-smi ]]; then
      echo "simulated GPU reset timeout" >&2
      exit "${RESET_TIMEOUT_EXIT_CODE:-124}"
    fi
    exec "$@"
    ;;
  nvidia-smi)
    case "${1:-}" in
      -L)
        list_calls=0
        [[ -f "$state_directory/gpu-list-calls" ]] && list_calls=$(<"$state_directory/gpu-list-calls")
        ((list_calls++))
        echo "$list_calls" > "$state_directory/gpu-list-calls"
        if [[ ${GPU_LIST_FAIL_CALL:-0} == "$list_calls" ]]; then echo "list failed" >&2; exit 1; fi
        for ((gpu = 0; gpu < ${GPU_COUNT:-2}; gpu++)); do echo "GPU $gpu"; done
        ;;
      --query-compute-apps=*)
        if [[ ${COMPUTE_QUERY_FAIL:-0} == 1 ]]; then echo "query failed" >&2; exit 1; fi
        [[ -n ${COMPUTE_APPS:-} ]] && echo "$COMPUTE_APPS"
        exit 0
        ;;
      --gpu-reset)
        if ! grep -qxF nvidia "$state_directory/modules"; then echo "Driver Not Loaded"; exit 1; fi
        if [[ ${RESET_FAIL:-0} == 1 ]]; then echo "GPU reset failed"; exit 1; fi
        for ((gpu = 0; gpu < ${GPU_COUNT:-2}; gpu++)); do echo "GPU $gpu was successfully reset."; done
        ;;
    esac
    ;;
  systemctl)
    action=${1:-}
    shift || true
    case "$action" in
      show)
        service=$1
        property=${3:-}
        if [[ $property == LoadState ]]; then
          echo loaded
        elif [[ $property == Id ]]; then
          if [[ ${DCGM_ALIAS:-0} == 1 && $service == dcgm ]]; then
            echo nvidia-dcgm.service
          else
            echo "$service.service"
          fi
        elif [[ $property == ActiveState ]]; then
          if [[ ${TRANSITIONAL_SERVICE:-} == "$service" ]]; then
            echo activating
          elif [[ ${FAILED_SERVICE:-} == "$service" ]]; then
            echo failed
          elif [[ -f "$state_directory/service-$service" ]]; then
            cat "$state_directory/service-$service"
          else
            echo inactive
          fi
        else
          exit 1
        fi
        ;;
      is-active)
        quiet=0
        if [[ ${1:-} == --quiet ]]; then quiet=1; shift; fi
        service=$1
        state=inactive
        [[ -f "$state_directory/service-$service" ]] && state=$(<"$state_directory/service-$service")
        (( quiet == 0 )) && echo "$state"
        [[ $state == active ]]
        ;;
      mask)
        [[ ${1:-} == --runtime ]] && shift
        service=$1
        [[ ${FAIL_MASK:-} == "$service" ]] && exit 1
        : > "$state_directory/mask-$service"
        echo "mask:$service" >> "$state_directory/actions"
        [[ ${TERM_AFTER_MASK:-} == "$service" ]] && kill -TERM "$PPID"
        [[ ${HUP_AFTER_MASK:-} == "$service" ]] && kill -HUP "$PPID"
        exit 0
        ;;
      unmask)
        [[ ${1:-} == --runtime ]] && shift
        service=$1
        [[ ${FAIL_UNMASK:-} == "$service" ]] && exit 1
        rm -f "$state_directory/mask-$service"
        echo "unmask:$service" >> "$state_directory/actions"
        [[ ${TERM_DURING_UNMASK:-} == "$service" ]] && kill -TERM "$PPID"
        exit 0
        ;;
      stop)
        [[ ${1:-} == --no-block ]] && shift
        service=$1
        [[ ${FAIL_STOP:-} == "$service" ]] && exit 1
        if [[ ${DELAY_STOP:-} == "$service" ]]; then
          echo deactivating > "$state_directory/service-$service"
          : > "$state_directory/pending-stop-$service"
        else
          echo inactive > "$state_directory/service-$service"
        fi
        echo "stop:$service" >> "$state_directory/actions"
        ;;
      start)
        [[ ${1:-} == --no-block ]] && shift
        service=$1
        [[ ${FAIL_START:-} == "$service" ]] && exit 1
        [[ -f "$state_directory/mask-$service" ]] && exit 1
        [[ ${TERM_DURING_START:-} == "$service" ]] && kill -TERM "$PPID"
        if [[ ${DELAY_START:-} == "$service" ]]; then
          echo activating > "$state_directory/service-$service"
          : > "$state_directory/pending-$service"
        else
          echo active > "$state_directory/service-$service"
        fi
        echo "start:$service" >> "$state_directory/actions"
        ;;
    esac
    ;;
  lsof)
    case ${LSOF_MODE:-none} in
      holder) echo 1234; exit 0 ;;
      error) echo "lsof inspection failed" >&2; exit 2 ;;
      *) exit 1 ;;
    esac
    ;;
  fuser)
    case ${FUSER_MODE:-none} in
      holder) echo 1234; exit 0 ;;
      error) echo "fuser inspection failed" >&2; exit 2 ;;
      *) exit 1 ;;
    esac
    ;;
  lsmod)
    while read -r module; do [[ -n "$module" ]] && echo "$module 1 0"; done < "$state_directory/modules"
    ;;
  modprobe)
    if [[ ${1:-} == -r ]]; then
      module=$2
      [[ ${FAIL_MODULE_UNLOAD:-} == "$module" ]] && exit 1
      grep -vxF "$module" "$state_directory/modules" > "$state_directory/modules.next" || true
      mv "$state_directory/modules.next" "$state_directory/modules"
      if [[ ${MODPROBE_REMOVE_BASE_NVIDIA:-0} == 1 ]]; then
        grep -vxF nvidia "$state_directory/modules" > "$state_directory/modules.next" || true
        mv "$state_directory/modules.next" "$state_directory/modules"
      fi
      echo "unload:$module" >> "$state_directory/actions"
      [[ ${TERM_AFTER_UNLOAD:-} == "$module" ]] && kill -TERM "$PPID"
      exit 0
    else
      module=$1
      [[ ${FAIL_MODULE_LOAD:-} == "$module" ]] && exit 1
      grep -qxF "$module" "$state_directory/modules" || echo "$module" >> "$state_directory/modules"
      echo "load:$module" >> "$state_directory/actions"
    fi
    ;;
  sleep)
    for pending in "$state_directory"/pending-stop-*; do
      [[ -e "$pending" ]] || continue
      service=${pending##*/pending-stop-}
      echo inactive > "$state_directory/service-$service"
      rm -f "$pending"
    done
    for pending in "$state_directory"/pending-*; do
      [[ -e "$pending" ]] || continue
      [[ "$pending" == "$state_directory"/pending-stop-* ]] && continue
      service=${pending##*/pending-}
      echo active > "$state_directory/service-$service"
      rm -f "$pending"
    done
    exit 0
    ;;
esac
`
	for _, name := range []string{"timeout", "nvidia-smi", "systemctl", "lsof", "fuser", "lsmod", "modprobe", "sleep"} {
		path := filepath.Join(fakeBin, name)
		if err := os.WriteFile(path, []byte(dispatcher), 0o755); err != nil {
			t.Fatalf("write fake %s: %v", name, err)
		}
	}
	return fakeBin
}

func writeTestState(t *testing.T, directory, name, contents string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(directory, name), []byte(contents), 0o600); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
}

func readTestState(t *testing.T, directory, name string) string {
	t.Helper()
	contents, err := os.ReadFile(filepath.Join(directory, name))
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	return string(contents)
}

func linePresent(text, wanted string) bool {
	for _, line := range strings.Split(text, "\n") {
		if line == wanted {
			return true
		}
	}
	return false
}

func TestGPUResetFailureCategory(t *testing.T) {
	t.Parallel()

	tests := []struct {
		exitCode int
		want     GPUResetFailureCategory
	}{
		{exitCode: 2, want: GPUResetFailurePrecondition},
		{exitCode: 3, want: GPUResetFailureUnsafeActiveCompute},
		{exitCode: 4, want: GPUResetFailureQuiesce},
		{exitCode: 5, want: GPUResetFailureQuiesce},
		{exitCode: 6, want: GPUResetFailureUnsafeDeviceHolder},
		{exitCode: 7, want: GPUResetFailureUnsafeDeviceHolder},
		{exitCode: 8, want: GPUResetFailureQuiesce},
		{exitCode: 9, want: GPUResetFailureReset},
		{exitCode: 10, want: GPUResetFailureRestore},
		{exitCode: 11, want: GPUResetFailureVerification},
		{exitCode: 12, want: GPUResetFailureTimeout},
		{exitCode: 1, want: GPUResetFailureUnknown},
	}

	for _, tt := range tests {
		if got := gpuResetFailureCategory(tt.exitCode); got != tt.want {
			t.Errorf("gpuResetFailureCategory(%d) = %q, want %q", tt.exitCode, got, tt.want)
		}
	}
}

// These helpers are also used by the GPU service lock/unlock tests.
func contains(text, fragment string) bool {
	return text != "" && fragment != "" && strings.Contains(text, fragment)
}

func joinArgs(args []string) string {
	return strings.Join(args, " ")
}

func TestHistoricalGPUResetScript(t *testing.T) {
	t.Parallel()
	want := []string{"nvidia-persistenced", "nvidia-fabricmanager", "nvidia-imex", "nvidia-dcgm", "dcgm", "cuda-dcgm", "nvsm", "nvsm-core", "nvsm-mqtt", "nvsm-api-gateway", "nvsm-notifier", "dcgm-exporter", "fleetintd", "slurmd", "cmd"}
	if !reflect.DeepEqual(gpuResetServiceOrder, want) {
		t.Fatal("historical GPU service ordering changed")
	}
	got := fmt.Sprintf("%x", sha256.Sum256([]byte(gpuResetScript(1, gpuResetServiceOrder))))
	if got != "6f862c9e5e213a7d47f0135e91908a13c5c3c96cfecc649f6c194ed34781b4cc" {
		t.Fatalf("historical GPU reset script digest=%s", got)
	}
}

// Strict callbacks let command mocks reject operations a scenario never expects.
func unexpectedCommand(workflow.Context, command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
	panic("unexpected ExecuteCommand")
}

func unexpectedWaitForResponse(workflow.Context, command.WaitForResponseArgs) (*command.WaitForResponseResult, error) {
	panic("unexpected WaitForResponse")
}

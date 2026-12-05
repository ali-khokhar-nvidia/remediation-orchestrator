// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"errors"
	"fmt"
	"os/exec"
	"reflect"
	"strings"
	"testing"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/commandtest"
)

func filteredMlxFirmwareJournalCommand(nodeID string) command.ExecuteCommandArgs {
	return directTriageCommand(
		nodeID,
		"bash",
		"-c", mlxFirmwareJournalFilterScript,
	)
}

func TestMlxFirmwareJournalFilterScript(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		sudoBody string
		wantOut  string
		wantExit int
	}{
		{
			name: "matching input emits only matching lines",
			sudoBody: `
printf '%s\n' 'ordinary boot message' 'mlx5_core 0000:65:00.0: firmware internal error' 'another ordinary boot message'
`,
			wantOut: "mlx5_core 0000:65:00.0: firmware internal error\n",
		},
		{
			name: "no match emits nothing successfully",
			sudoBody: `
printf '%s\n' 'ordinary boot message'
`,
		},
		{
			name: "producer failure remains nonzero",
			sudoBody: `
return 7
`,
			wantExit: 7,
		},
	}

	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			cmd := exec.Command("bash", "-c", "sudo() {\n"+test.sudoBody+"}\n"+mlxFirmwareJournalFilterScript)
			output, err := cmd.Output()
			exitCode := 0
			if err != nil {
				exitErr, ok := err.(*exec.ExitError)
				if !ok {
					t.Fatal(err)
				}
				exitCode = exitErr.ExitCode()
			}
			if got := string(output); got != test.wantOut {
				t.Fatalf("script stdout = %q, want %q", got, test.wantOut)
			}
			if exitCode != test.wantExit {
				t.Fatalf("script exit code = %d, want %d", exitCode, test.wantExit)
			}
		})
	}
}

type mlxDirectSSHStep struct {
	args   command.ExecuteCommandArgs
	result *command.ExecuteCommandResult
	err    error
}

type mlxDirectSSHExecutor struct {
	steps    []mlxDirectSSHStep
	events   *[]string
	next     int
	mismatch error
}

func (e *mlxDirectSSHExecutor) ExecuteCommand(
	_ workflow.Context,
	args command.ExecuteCommandArgs,
) (*command.ExecuteCommandResult, error) {
	if e.next >= len(e.steps) {
		e.mismatch = fmt.Errorf("unexpected extra SSH command")
		return nil, e.mismatch
	}
	step := e.steps[e.next]
	e.next++
	if !reflect.DeepEqual(args, step.args) {
		e.mismatch = fmt.Errorf("SSH command %d did not match the expected synthetic command", e.next)
		return nil, e.mismatch
	}
	if e.events != nil {
		*e.events = append(*e.events, strings.TrimSpace(args.Command+" "+strings.Join(args.Args, " ")))
	}
	return step.result, step.err
}

func (e *mlxDirectSSHExecutor) WaitForResponse(
	workflow.Context,
	command.WaitForResponseArgs,
) (*command.WaitForResponseResult, error) {
	return nil, fmt.Errorf("unexpected WaitForResponse call")
}

func (e *mlxDirectSSHExecutor) verify(t *testing.T) {
	t.Helper()
	if e.mismatch != nil {
		t.Fatal(e.mismatch)
	}
	if e.next != len(e.steps) {
		t.Fatalf("ExecuteCommand() calls = %d, want %d", e.next, len(e.steps))
	}
}

func mlxDirectResponse(stdout string) *command.ExecuteCommandResult {
	return &command.ExecuteCommandResult{
		ExitCode: 0,
		Stdout:   stdout,
	}
}

func successfulMlxDirectSteps(nodeID string) []mlxDirectSSHStep {
	return []mlxDirectSSHStep{
		{
			args:   filteredMlxFirmwareJournalCommand(nodeID),
			result: mlxDirectResponse("mlx5_core 0000:65:00.0: firmware internal error"),
		},
		{
			args:   directTriageCommand(nodeID, "sudo", "mst", "status", "-v"),
			result: mlxDirectResponse("Adapter /dev/mst/device0 65:00.0 mlx5_4 net-ib0 0"),
		},
		{
			args: directTriageCommand(
				nodeID,
				"sudo",
				"mlxfwreset", "--device", "mlx5_4", "--yes", "reset",
			),
			result: mlxDirectResponse("-I- FW was loaded successfully."),
		},
	}
}

func newMlxDirectTestModule(
	t *testing.T,
	executor command.CommandExecutor,
	events *[]string,
) *Module {
	t.Helper()
	return &Module{
		ssh: executor,
		powerResetNodeImpl: func(
			workflow.Context,
			*Module,
			*PowerResetNodeArgs,
		) (*PowerResetNodeResult, error) {
			if events != nil {
				*events = append(*events, "power reset")
			}
			return &PowerResetNodeResult{Success: true}, nil
		},
		healthCheckImpl: func(
			workflow.Context,
			*Module,
			*HealthCheckArgs,
		) (*HealthCheckResult, error) {
			if events != nil {
				*events = append(*events, "health check")
			}
			return &HealthCheckResult{Results: &ResultsReport{Result: "PASS"}}, nil
		},
	}
}

func executeTriageMlxFwResetDirect(
	t *testing.T,
	module *Module,
) (*TriageMlxFwResetResult, error) {
	t.Helper()
	if module.validateHostPresentImpl == nil {
		module.validateHostPresentImpl = func(
			workflow.Context,
			*Module,
			*validateHostPresentArgs,
		) (*validateHostPresentResult, error) {
			return &validateHostPresentResult{}, nil
		}
	}
	return executeTriageWorkflow(t,
		func(ctx workflow.Context) (*TriageMlxFwResetResult, error) {
			return triageMlxFwResetProdRunbook(ctx, module, &TriageMlxFwResetArgs{
				config: &ClusterConfig{},
				nodeID: NodeID("node-1"),
			})
		},
	)
}

func TestParseFirmwareErrorPCIBus(t *testing.T) {
	t.Parallel()

	tests := []parserTestCase[string, string]{
		{
			name:  "first matching firmware error",
			input: "mlx5_core 0000:65:00.0: health issue, firmware internal error",
			want:  "65",
		},
		{
			name: "ignores unrelated PCI messages",
			input: strings.Join([]string{
				"driver 0000:10:00.0: initialized",
				"mlx5_core 0000:1b:00.0: firmware internal error",
			}, "\n"),
			want: "1b",
		},
		{
			name:  "no matching message is a false alarm",
			input: "ordinary boot messages",
			want:  "",
		},
		{
			name:    "matching message without PCI address is malformed",
			input:   "mlx5_core: firmware internal error",
			wantErr: true,
		},
	}
	runParserTests(t, tests, parseFirmwareErrorPCIBus)
}

type mlxDeviceParserInput struct {
	output string
	pciBus string
}

func TestParseMlxDeviceName(t *testing.T) {
	t.Parallel()

	tests := []parserTestCase[mlxDeviceParserInput, string]{
		{
			name: "maps PCI bus from MST status",
			input: mlxDeviceParserInput{
				output: strings.Join([]string{
					"DEVICE_TYPE MST PCI RDMA NET NUMA",
					"AdapterA /dev/mst/device0 1b:00.0 mlx5_2 net-ib0 0",
					"AdapterB /dev/mst/device1 65:00.0 mlx5_4 net-ib1 0",
				}, "\n"),
				pciBus: "65",
			},
			want: "mlx5_4",
		},
		{
			name: "rejects unmatched bus",
			input: mlxDeviceParserInput{
				output: "AdapterA /dev/mst/device0 1b:00.0 mlx5_2 net-ib0 0",
				pciBus: "65",
			},
			wantErr: true,
		},
		{
			name: "rejects unsafe RDMA field",
			input: mlxDeviceParserInput{
				output: "AdapterA /dev/mst/device0 65:00.0 mlx5_4;reboot net-ib0 0",
				pciBus: "65",
			},
			wantErr: true,
		},
		{
			name: "rejects empty output",
			input: mlxDeviceParserInput{
				pciBus: "65",
			},
			wantErr: true,
		},
		{
			name: "rejects invalid PCI bus",
			input: mlxDeviceParserInput{
				output: "AdapterA /dev/mst/device0 65:00.0 mlx5_4 net-ib0 0",
				pciBus: "65;reboot",
			},
			wantErr: true,
		},
	}
	runParserTests(t, tests, func(input mlxDeviceParserInput) (string, error) {
		return parseMlxDeviceName(input.output, input.pciBus)
	})
}

func TestValidateMlxResetOutput(t *testing.T) {
	t.Parallel()

	tests := []errorParserTestCase{
		{
			name:  "accepts success marker",
			input: "-I- FW was loaded successfully.",
		},
		{
			name:    "rejects empty output",
			wantErr: true,
		},
		{
			name:    "rejects steps without success marker",
			input:   "-I- Sending Reset Command To Fw -Done\n-I- Starting Driver -Done",
			wantErr: true,
		},
	}
	runErrorParserTests(t, tests, validateMlxResetOutput)
}

func TestTriageMlxFwResetDirectSuccess(t *testing.T) {
	t.Parallel()

	events := []string{}
	executor := &mlxDirectSSHExecutor{
		steps:  successfulMlxDirectSteps("node-1"),
		events: &events,
	}
	module := newMlxDirectTestModule(t, executor, &events)

	result, err := executeTriageMlxFwResetDirect(t, module)
	if err != nil {
		t.Fatal(err)
	}
	if result == nil || !result.Success {
		t.Fatalf("triageMlxFwResetProdRunbook() = %#v, want successful result", result)
	}
	executor.verify(t)
	wantEvents := []string{
		"bash -c " + mlxFirmwareJournalFilterScript,
		"sudo mst status -v",
		"sudo mlxfwreset --device mlx5_4 --yes reset",
		"power reset",
		"health check",
	}
	if !reflect.DeepEqual(events, wantEvents) {
		t.Fatalf("direct triage events = %v, want %v", events, wantEvents)
	}
}

func TestTriageMlxFwResetDirectFalseAlarmSkipsFirmwareCommands(t *testing.T) {
	t.Parallel()

	events := []string{}
	executor := &mlxDirectSSHExecutor{
		steps: []mlxDirectSSHStep{
			{
				args:   filteredMlxFirmwareJournalCommand("node-1"),
				result: mlxDirectResponse(""),
			},
		},
		events: &events,
	}
	module := newMlxDirectTestModule(t, executor, &events)

	result, err := executeTriageMlxFwResetDirect(t, module)
	if err != nil {
		t.Fatal(err)
	}
	if result == nil || !result.Success {
		t.Fatalf("triageMlxFwResetProdRunbook() = %#v, want successful result", result)
	}
	executor.verify(t)
	wantEvents := []string{
		"bash -c " + mlxFirmwareJournalFilterScript,
		"power reset",
		"health check",
	}
	if !reflect.DeepEqual(events, wantEvents) {
		t.Fatalf("direct false-alarm events = %v, want %v", events, wantEvents)
	}
}

func TestTriageMlxFwResetDirectReturnsFalseWhenHealthCheckDoesNotPass(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		health *HealthCheckResult
	}{
		{
			name:   "non-PASS result",
			health: &HealthCheckResult{Results: &ResultsReport{Result: "FAIL"}},
		},
		{
			name:   "nil health result",
			health: nil,
		},
		{
			name:   "nil results report",
			health: &HealthCheckResult{},
		},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			executor := &mlxDirectSSHExecutor{steps: successfulMlxDirectSteps("node-1")}
			module := newMlxDirectTestModule(t, executor, nil)
			module.healthCheckImpl = func(
				workflow.Context,
				*Module,
				*HealthCheckArgs,
			) (*HealthCheckResult, error) {
				return tt.health, nil
			}

			result, err := executeTriageMlxFwResetDirect(t, module)
			if err != nil {
				t.Fatal(err)
			}
			if result == nil || result.Success {
				t.Fatalf("triageMlxFwResetProdRunbook() = %#v, want unsuccessful result", result)
			}
			executor.verify(t)
		})
	}
}

func TestTriageMlxFwResetDirectRequiresSSH(t *testing.T) {
	t.Parallel()

	result, err := executeTriageMlxFwResetDirect(t, &Module{})
	if result != nil {
		t.Fatalf("triageMlxFwResetProdRunbook() result = %#v, want nil", result)
	}
	if err == nil || err.Error() != "SSH module is required for firmware-reset triage" {
		t.Fatalf("triageMlxFwResetProdRunbook() error = %v, want SSH requirement error", err)
	}
}

func TestTriageMlxFwResetDirectValidatesHostBeforeSSH(t *testing.T) {
	t.Parallel()

	validationErr := errors.New("private-node.internal: failed to run command 'echo test'")
	validationCalled := false
	executor := commandtest.NewSequentialMockCommandExecutor(map[commandtest.MockExecuteCommandArgs][]*commandtest.MockCommandResponse{
		commandtest.NewMockExecuteCommandArgs(filteredMlxFirmwareJournalCommand("node-1")): {{Error: errors.New("SSH must not run before host validation")}},
	})
	module := &Module{
		ssh: executor,
		validateHostPresentImpl: func(
			_ workflow.Context,
			_ *Module,
			args *validateHostPresentArgs,
		) (*validateHostPresentResult, error) {
			validationCalled = true
			if args.config == nil || args.nodeID != NodeID("node-1") {
				t.Fatalf("validateHostPresentImpl() args = %#v, want node-1 with config", args)
			}
			return nil, validationErr
		},
	}

	result, err := executeTriageMlxFwResetDirect(t, module)
	if result != nil {
		t.Fatalf("triageMlxFwResetProdRunbook() result = %#v, want nil", result)
	}
	if !validationCalled {
		t.Fatal("triageMlxFwResetProdRunbook() did not validate the host")
	}
	if got := executor.GetExecuteCommandCallCount(); got != 0 {
		t.Fatalf("ExecuteCommand() calls = %d, want 0 after validation failure", got)
	}
	assertTriageError(
		t,
		err,
		"validate host before firmware triage: private-node.internal: failed to run command 'echo test'",
		validationErr,
	)
}

func TestTriageMlxFwResetDirectReturnsJournalErrors(t *testing.T) {
	t.Parallel()

	transportErr := errors.New("private-host.example: failed to run sudo journalctl with sensitive arguments")
	executor := &mlxDirectSSHExecutor{steps: []mlxDirectSSHStep{
		{
			args: filteredMlxFirmwareJournalCommand("node-1"),
			err:  transportErr,
		},
	}}
	module := &Module{ssh: executor}

	result, err := executeTriageMlxFwResetDirect(t, module)
	if result != nil {
		t.Fatalf("triageMlxFwResetProdRunbook() result = %#v, want nil", result)
	}
	assertTriageError(
		t,
		err,
		"read current-boot firmware messages: SSH command failed: private-host.example: failed to run sudo journalctl with sensitive arguments",
		transportErr,
	)
	executor.verify(t)
}

func TestTriageMlxFwResetDirectReturnsMstErrors(t *testing.T) {
	t.Parallel()

	executor := &mlxDirectSSHExecutor{steps: []mlxDirectSSHStep{
		{
			args:   filteredMlxFirmwareJournalCommand("node-1"),
			result: mlxDirectResponse("mlx5_core 0000:65:00.0: firmware internal error"),
		},
		{
			args: directTriageCommand("node-1", "sudo", "mst", "status", "-v"),
			result: &command.ExecuteCommandResult{
				ExitCode: 7,
				Stdout:   "MST modules loaded",
				Stderr:   "mst device enumeration failed",
			},
		},
	}}
	module := &Module{ssh: executor}

	result, err := executeTriageMlxFwResetDirect(t, module)
	if result != nil {
		t.Fatalf("triageMlxFwResetProdRunbook() result = %#v, want nil", result)
	}
	assertTriageError(
		t,
		err,
		"enumerate MLX devices: command exited with code 7, stdout: MST modules loaded, stderr: mst device enumeration failed",
		nil,
	)
	executor.verify(t)
}

func TestTriageMlxFwResetDirectRejectsMissingResetMarker(t *testing.T) {
	t.Parallel()

	steps := successfulMlxDirectSteps("node-1")
	steps[2].result = mlxDirectResponse("-I- Sending Reset Command To Fw -Done")
	executor := &mlxDirectSSHExecutor{steps: steps}
	module := &Module{ssh: executor}

	result, err := executeTriageMlxFwResetDirect(t, module)
	if result != nil {
		t.Fatalf("triageMlxFwResetProdRunbook() result = %#v, want nil", result)
	}
	assertTriageError(
		t,
		err,
		"validate MLX firmware reset: firmware reset success marker not found in output: -I- Sending Reset Command To Fw -Done",
		nil,
	)
	executor.verify(t)
}

func TestTriageMlxFwResetDirectWrapsDependencyErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		dependency string
		want       string
	}{
		{
			name:       "power reset",
			dependency: "power reset",
			want:       "power reset after firmware triage",
		},
		{
			name:       "health check",
			dependency: "health check",
			want:       "run health check after firmware triage",
		},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			executor := &mlxDirectSSHExecutor{steps: successfulMlxDirectSteps("node-1")}
			dependencyErr := fmt.Errorf(
				"private-host.example: failed to run synthetic %s command",
				test.dependency,
			)
			module := newMlxDirectTestModule(t, executor, nil)
			if test.dependency == "power reset" {
				module.powerResetNodeImpl = func(
					workflow.Context,
					*Module,
					*PowerResetNodeArgs,
				) (*PowerResetNodeResult, error) {
					return nil, dependencyErr
				}
				module.healthCheckImpl = func(
					workflow.Context,
					*Module,
					*HealthCheckArgs,
				) (*HealthCheckResult, error) {
					t.Fatal("health check ran after power reset failed")
					return nil, nil
				}
			} else {
				module.healthCheckImpl = func(
					workflow.Context,
					*Module,
					*HealthCheckArgs,
				) (*HealthCheckResult, error) {
					return nil, dependencyErr
				}
			}

			result, err := executeTriageMlxFwResetDirect(t, module)
			if result != nil {
				t.Fatalf("triageMlxFwResetProdRunbook() result = %#v, want nil", result)
			}
			assertTriageError(
				t,
				err,
				test.want+": "+dependencyErr.Error(),
				dependencyErr,
			)
			executor.verify(t)
		})
	}
}

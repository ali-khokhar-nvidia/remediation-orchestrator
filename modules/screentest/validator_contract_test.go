// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func loadValidatorContractEntrypoint(t *testing.T, args string) (*scriptrt.Entrypoint, error) {
	t.Helper()
	m := &Module{config: &ModuleConfig{}}
	runtime := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule("screentest", scriptrt.ModuleFunc(m.Doc(), func(session *scriptrt.Session, logger *slog.Logger) scriptrt.StarDict {
			return m.ToStarDict(session, logger)
		}, m.StarTypes()...)),
	))
	session, err := runtime.LoadScript(&scriptrt.Script{Name: "validator.star", Contents: fmt.Sprintf(`
def validate(node_group, launch_args = None):
    """Validate a node group.

    Kwargs:
        launch_args: dict[string:any], Launch arguments supplied by the caller.
    """
    return {"result": True}

def gate(hostnames):
    """Select the first host.

    Args:
        hostnames: list[string], Nodes to validate.
    """
    return hostnames[:1]

screentest.validator(register_workflow(validate)%s)
`, args)})
	if err != nil {
		return nil, err
	}
	return session.GetEntrypoint(ScreenTestEntrypoint, createEntrypointName("validate"))
}

func TestValidatorCanLaunchCallback(t *testing.T) {
	hosts := []string{"node-a", "node-b"}
	for _, test := range []struct {
		args string
		want []string
	}{
		{"", hosts},
		{", can_launch=None", hosts},
		{", can_launch=gate", hosts[:1]},
	} {
		ep, err := loadValidatorContractEntrypoint(t, test.args)
		if err != nil {
			t.Fatal(err)
		}
		var suite testsuite.WorkflowTestSuite
		env := suite.NewTestActivityEnvironment()
		run := func(ctx context.Context) error {
			activities := &screentestActivities{}
			log := activity.GetLogger(ctx)
			got, callErr := activities.runCanLaunchFn(ctx, log, ep, hosts)
			if callErr != nil {
				return callErr
			}
			if !slices.Equal(got, test.want) {
				return fmt.Errorf("gate returned %v, want %v", got, test.want)
			}
			if test.args == ", can_launch=gate" {
				_, callErr = activities.runCanLaunchFn(ctx, log, ep, hosts, func(thread *starlark.Thread) {
					thread.Cancel("gate deadline")
				})
				if callErr == nil || !strings.Contains(callErr.Error(), "gate deadline") {
					return fmt.Errorf("expected cancelled gate, got %v", callErr)
				}
			}
			return nil
		}
		env.RegisterActivity(run)
		if _, err = env.ExecuteActivity(run); err != nil {
			t.Fatalf("validator%s: %v", test.args, err)
		}
	}
}

func TestValidatorContractRegistration(t *testing.T) {
	for _, test := range []struct {
		name      string
		args      string
		contract  ValidatorContract
		framework string
		wantError string
	}{
		{name: "omitted"},
		{name: "empty", args: `, contract=""`},
		{name: "dispatch literal", args: `, contract="dispatch"`, contract: ContractDispatch},
		{name: "dispatch with framework", args: `, contract="dispatch", framework_name="sample-framework"`, contract: ContractDispatch, framework: "sample-framework"},
		{name: "framework requires contract", args: `, framework_name="sample-framework"`, wantError: "framework_name requires the dispatch contract"},
		{name: "framework with surrounding whitespace", args: `, contract="dispatch", framework_name=" sample-framework "`, wantError: "framework_name must have no surrounding whitespace"},
		{name: "explicit all-or-nothing", args: `, contract="dispatch", node_lock_mode=screentest.NODE_LOCK_MODE_ALL_OR_NOTHING`, contract: ContractDispatch},
		{name: "unknown", args: `, contract="other"`, wantError: "unknown validator contract"},
		{name: "dispatch best effort", args: `, contract="dispatch", node_lock_mode=screentest.NODE_LOCK_MODE_BEST_EFFORT`, wantError: "requires all_or_nothing"},
		{name: "dispatch without locks", args: `, contract="dispatch", node_lock_mode=screentest.NODE_LOCK_MODE_NONE`, wantError: "requires all_or_nothing"},
		{name: "undeclared without locks", args: `, node_lock_mode=screentest.NODE_LOCK_MODE_NONE`},
	} {
		t.Run(test.name, func(t *testing.T) {
			entrypoint, err := loadValidatorContractEntrypoint(t, test.args)
			if test.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantError) {
					t.Fatalf("registration error = %v, want %q", err, test.wantError)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			options, err := screenTestOptionsOf(entrypoint)
			if err != nil {
				t.Fatal(err)
			}
			validator := newValidator("validator.star", "validate", *options, nil)
			if got := validator.Contract(); got != test.contract {
				t.Fatalf("resolved contract = %q, want %q", got, test.contract)
			}
			framework, err := scriptrt.GetOptionalEntrypointOpt[string](entrypoint, screenTestFrameworkNameOptionsKey)
			if err != nil {
				t.Fatal(err)
			}
			if *framework != test.framework {
				t.Fatalf("registered framework = %q, want %q", *framework, test.framework)
			}
		})
	}
}

func TestResolveScreenTestPreservesRecordedContract(t *testing.T) {
	entrypoint, err := loadValidatorContractEntrypoint(t, `, contract="dispatch"`)
	if err != nil {
		t.Fatal(err)
	}
	options, err := screenTestOptionsOf(entrypoint)
	if err != nil {
		t.Fatal(err)
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	m := &Module{
		resolveScreenTestOptionsFn: temporalutil.NewExecuteActivityFunc[resolveScreenTestOptionsArgs, screenTestOptions](
			"screentest", "resolve_screen_test_options", nil, temporalutil.DefaultFastTimeout),
	}
	env.RegisterActivityWithOptions(func(context.Context, resolveScreenTestOptionsArgs) (*screenTestOptions, error) {
		return options, nil
	}, activity.RegisterOptions{Name: "screentest/resolve_screen_test_options"})
	env.ExecuteWorkflow(func(ctx workflow.Context) (ValidatorContract, error) {
		validator, err := m.ResolveScreenTest(ctx, "validator.star", "validate")
		if err != nil {
			return "", err
		}
		return validator.Contract(), nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	var contract ValidatorContract
	if err := env.GetWorkflowResult(&contract); err != nil || contract != ContractDispatch {
		t.Fatalf("recorded contract = %q, error = %v; want %q", contract, err, ContractDispatch)
	}
}

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package ssh

import (
	"context"
	"testing"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"
)

func TestExecuteCommandPassesArgsAsData(t *testing.T) {
	tests := []struct {
		name string
		args command.ExecuteCommandArgs
		want string
	}{
		{
			name: "every arg is one literal word",
			args: command.ExecuteCommandArgs{
				Command: "printf '%s\\n'",
				Args:    []string{"$(touch /tmp/pwned)", "a;b", "two words", "", "it's"},
			},
			want: `printf '%s\n' '$(touch /tmp/pwned)' 'a;b' 'two words' '' 'it'\''s'`,
		},
		{
			name: "no args keeps the command as written",
			args: command.ExecuteCommandArgs{Command: "hostname; whoami"},
			want: "hostname; whoami ",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := executeCommandScript(t, tt.args); got != tt.want {
				t.Fatalf("Script = %q, want %q", got, tt.want)
			}
		})
	}
}

func executeCommandScript(t *testing.T, args command.ExecuteCommandArgs) string {
	t.Helper()
	module := cancellationWorkflowTestModule()
	module.featureFlags = featureflags.NewMockFeatureFlags(nil)
	environment := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	var captured bashActivityArgs
	environment.RegisterActivityWithOptions(
		func(_ context.Context, activityArgs bashActivityArgs) (*bashActivityResult, error) {
			captured = activityArgs
			return &bashActivityResult{}, nil
		},
		activity.RegisterOptions{Name: "ssh/bash"},
	)
	args.Hostname = "host.example"
	environment.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, err := module.ExecuteCommand(ctx, args)
		return err
	})
	if err := environment.GetWorkflowError(); err != nil {
		t.Fatalf("ExecuteCommand() error = %v", err)
	}
	return captured.Script
}

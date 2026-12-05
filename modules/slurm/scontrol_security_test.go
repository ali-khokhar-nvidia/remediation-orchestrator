// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"context"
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

	"github.com/dsx-ai-factory/remediation-orchestrator/mcs"
	"github.com/dsx-ai-factory/remediation-orchestrator/mcs/simcore"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm/slurmutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/commandtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/shellquote"
)

// deliveredScript builds the shell line the ssh module sends for a command:
// the command text, then each arg as one quoted word.
func deliveredScript(name string, args []string) string {
	words := []string{name}
	for _, arg := range args {
		words = append(words, shellquote.Quote(arg))
	}
	return strings.Join(words, " ")
}

// argsRecordingExecutor keeps every command the module sends.
type argsRecordingExecutor struct {
	*commandtest.MockCommandExecutor
	calls *[]command.ExecuteCommandArgs
}

func (e argsRecordingExecutor) ExecuteCommand(ctx workflow.Context, args command.ExecuteCommandArgs) (*command.ExecuteCommandResult, error) {
	*e.calls = append(*e.calls, args)
	return e.MockCommandExecutor.ExecuteCommand(ctx, args)
}

func TestReadNodeStatesCommandKeepsNodeListLiteral(t *testing.T) {
	directory := t.TempDir()
	if err := os.WriteFile(filepath.Join(directory, "node-1"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, input := range []string{
		"node-[1-2]",
		"node-1; printf injected",
		"node-$(printf injected)",
		"node-`printf injected`",
		"'quoted' \"node\"",
		"node-1\nprintf injected",
	} {
		t.Run(input, func(t *testing.T) {
			nodeList := slurmutil.ConvertToNodeListSyntax([]string{input})
			script := "scontrol() { printf '%s\\000' \"$@\"; }\n" + nodeStatesReadCommand(nodeList)
			cmd := exec.CommandContext(t.Context(), "/bin/bash", "-c", script)
			cmd.Dir = directory
			output, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("node readback command failed: %v: %s", err, output)
			}
			got := strings.Split(strings.TrimSuffix(string(output), "\x00"), "\x00")
			want := []string{"show", "node", nodeList, "--json", "--future"}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("node readback arguments = %q, want %q", got, want)
			}
		})
	}
}

func TestScontrolCommandKeepsValuesLiteral(t *testing.T) {
	for _, useSudo := range []bool{false, true} {
		t.Run(fmt.Sprintf("sudo=%v", useSudo), func(t *testing.T) {
			directory := t.TempDir()
			binary := filepath.Join(directory, "scontrol")
			if err := os.WriteFile(binary, []byte("#!/bin/sh\nprintf '%s\\000' \"$@\"\n"), 0o700); err != nil {
				t.Fatal(err)
			}
			// A file matching the hostlist would expose unintended shell glob expansion.
			if err := os.WriteFile(filepath.Join(directory, "nodename=node-1"), nil, 0o600); err != nil {
				t.Fatal(err)
			}
			reason := "quote' \"double\" \\ $HOME $(printf injected) `printf injected`\nnext"
			rawArgs := []string{"update", "nodename=node-[1-2]", "state=RESUME; printf injected", "reservation=two words", "nodes+=node-$(printf injected)", "", "--json"}
			want := append(append([]string(nil), rawArgs...), "reason="+reason)
			var commandName string
			var commandArgs []string
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			sm := &Module{useSudo: useSudo}
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				args := append(append([]string(nil), rawArgs...), "reason="+reason)
				var err error
				commandName, commandArgs, err = sm.scontrolCommand(ctx, args...)
				if !reflect.DeepEqual(args, want) {
					return fmt.Errorf("caller arguments were mutated: %q", args)
				}
				return err
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			script := "sudo() { \"$@\"; }\n" + deliveredScript(commandName, commandArgs)
			cmd := exec.CommandContext(ctx, "/bin/sh", "-c", script)
			cmd.Dir = directory
			cmd.Env = append(os.Environ(), "PATH="+directory+string(os.PathListSeparator)+os.Getenv("PATH"))
			output, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("scontrol command failed: %v: %s", err, output)
			}
			got := strings.Split(strings.TrimSuffix(string(output), "\x00"), "\x00")
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("scontrol arguments = %q, want %q", got, want)
			}
		})
	}
}

func TestScontrolCommandAcrossSudoVersions(t *testing.T) {
	for _, sudoVersion := range []workflow.Version{workflow.DefaultVersion, 1} {
		t.Run(fmt.Sprintf("sudo version=%d", sudoVersion), func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			env.OnGetVersion("slurm_call_scontrol_use_sudo", workflow.DefaultVersion, workflow.Version(1)).Return(sudoVersion)
			rawArgs := []string{"update", "nodename=node-[1-2]", "state=DRAIN"}
			wantArgs := []string{"update", "nodename=node-[1-2]", "state=DRAIN", `reason=line "quoted" $HOME`}
			wantCommand := "$(which scontrol)"
			if sudoVersion == workflow.DefaultVersion {
				wantCommand = "sudo $(which scontrol)"
			}
			sm := &Module{}
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				args := append(append([]string(nil), rawArgs...), `reason=line "quoted" $HOME`)
				commandName, commandArgs, err := sm.scontrolCommand(ctx, args...)
				if err != nil {
					return err
				}
				if commandName != wantCommand || !reflect.DeepEqual(commandArgs, wantArgs) {
					return fmt.Errorf("command = %q %q, want %q %q", commandName, commandArgs, wantCommand, wantArgs)
				}
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestScontrolCommandPreservesSimulatorReason(t *testing.T) {
	for _, reason := range []string{
		"gpu fault",
		"[M] screening failed",
		"quote' \"double\" \\ $HOME $(printf injected) `printf injected`\nnext",
		"healthcheck failed in reservation=maintenance",
	} {
		t.Run(reason, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			sm := &Module{}
			var commandLine string
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				name, args, err := sm.scontrolCommand(ctx, "update", "state=DRAIN", "nodename=node-1", "reason="+reason)
				commandLine = mcs.CommandLine(name, args)
				return err
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			cluster := mcs.NewClusterState("node-1")
			if _, err := cluster.ApplySSHCommand("node-1", simcore.CanonicalCommand(commandLine)); err != nil {
				t.Fatal(err)
			}
			node, ok := cluster.GetNode("node-1")
			if !ok || node.SlurmState != mcs.SlurmDrained || node.DrainReason != reason {
				t.Fatalf("simulator node = %+v, want drained with reason %q", node, reason)
			}
		})
	}
}

func TestGetRecentDrainEventsViaKeepsNodeFilterLiteral(t *testing.T) {
	directory := t.TempDir()
	// A matching filename makes an unquoted hostlist expand instead of reaching sacctmgr intact.
	if err := os.WriteFile(filepath.Join(directory, "Node=node-1"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, nodeID := range []string{
		"node-1",
		"node-[1-2]",
		"node-1; printf injected",
		"node-$(printf injected)",
		"node-`printf injected`",
		"'quoted' \"node\" \\ $HOME",
		"node-1\nprintf injected",
		"node with spaces",
	} {
		t.Run(nodeID, func(t *testing.T) {
			var commands []command.ExecuteCommandArgs
			executor := argsRecordingExecutor{
				MockCommandExecutor: commandtest.NewMockCommandExecutor(nil),
				calls:               &commands,
			}
			module := &Module{command: executor}
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
			end := start.Add(time.Hour)
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				_, err := module.GetRecentDrainEventsVia(ctx, &noderegistry.DatacenterNode{DatacenterNodeID: "cli-node"}, time.UTC, nodeID, start, end, 1)
				return err
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			if len(commands) != 1 {
				t.Fatalf("commands = %+v, want one sacctmgr query", commands)
			}
			script := "sacctmgr() { printf '%s\\000' \"$@\"; }\n" + deliveredScript(commands[0].Command, commands[0].Args)
			cmd := exec.CommandContext(t.Context(), "/bin/sh", "-c", script)
			cmd.Dir = directory
			output, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("drain event command failed: %v: %s", err, output)
			}
			got := strings.Split(strings.TrimSuffix(string(output), "\x00"), "\x00")
			want := []string{
				"show", "Event", "where", "--parsable2", "--noheader",
				"format=Cluster,NodeName,TimeStart,TimeEnd,State,Reason,User", "Node=" + nodeID,
				"State=DRAIN", "Start=2026-01-02T03:04:05", "End=2026-01-02T04:04:05",
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("sacctmgr arguments = %q, want %q", got, want)
			}
		})
	}
}

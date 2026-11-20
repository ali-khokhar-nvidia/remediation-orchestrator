// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pipeline

import (
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

var testScriptID = uuid.MustParse("00000000-0000-0000-0000-0000000000a1")

// resolveIn runs ResolveRunningScope inside a workflow whose context carries
// storage, recording script and workflowName into it when record is set
func resolveIn(t *testing.T, withStorage, record bool, script, workflowName, name string) (ResolvedScope, error) {
	t.Helper()
	var resolved ResolvedScope
	var resolveErr error
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		if withStorage {
			tls := scriptrt.NewThreadLocalStorage("", "")
			if record {
				tls.SetRunningWorkflow(scriptrt.RunningWorkflow{ScriptID: testScriptID, ScriptName: script, Workflow: workflowName})
			}
			ctx = scriptrt.WithThreadLocalStorageInContext(ctx, tls)
		}
		resolved, resolveErr = ResolveRunningScope(ctx, name)
		return nil
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow: %v", err)
	}
	return resolved, resolveErr
}

func TestResolveRunningScopeReadsTheRunningWorkflow(t *testing.T) {
	t.Parallel()
	for _, entry := range RegisteredPipelines() {
		want := entry.Scope
		resolved, err := resolveIn(t, true, true, want.ScriptName, want.EntrypointName, entry.RunSelectionTags[0])
		if err != nil {
			t.Fatalf("ResolveRunningScope: %v", err)
		}
		if resolved.Scope() != want || resolved.ScriptID() != testScriptID {
			t.Errorf("resolved = %+v script %s, want %+v script %s", resolved.Scope(), resolved.ScriptID(), want, testScriptID)
		}
	}
}

// a cataloged pipeline's runs carry its catalog entry's tag whatever the
// name; an uncataloged pipeline's carry its name
func TestResolvedScopeTag(t *testing.T) {
	t.Parallel()
	t.Run("cataloged pipeline", func(t *testing.T) {
		t.Parallel()
		live := TouchlessPipelineScope()
		resolved, err := resolveIn(t, true, true, live.ScriptName, live.EntrypointName, E2ETouchlessSpecPipelineTag)
		if err != nil {
			t.Fatalf("ResolveRunningScope: %v", err)
		}
		if resolved.RunSelectionTag() != E2ETouchlessPipelineTag {
			t.Errorf("tag = %q, want the catalog tag %q", resolved.RunSelectionTag(), E2ETouchlessPipelineTag)
		}
	})
	t.Run("uncataloged pipeline", func(t *testing.T) {
		t.Parallel()
		resolved, err := resolveIn(t, true, true, "new.star", "run", "new_pipeline")
		if err != nil {
			t.Fatalf("ResolveRunningScope: %v", err)
		}
		if resolved.Scope() != (PipelineScope{ScriptName: "new.star", EntrypointName: "run"}) || resolved.RunSelectionTag() != "new_pipeline" {
			t.Errorf("resolved = %+v tag %q, want new.star/run tagged new_pipeline", resolved.Scope(), resolved.RunSelectionTag())
		}
	})
}

// an uncataloged pipeline's empty name would tag every run with nothing
func TestResolveRunningScopeRefusesAnUncatalogedEmptyName(t *testing.T) {
	t.Parallel()
	_, err := resolveIn(t, true, true, "new.star", "run", "")
	if err == nil || !strings.Contains(err.Error(), "has no name") {
		t.Errorf("error = %v, want the empty name refused", err)
	}
}

// the REPL and an agent create storage but record no running workflow, and
// a bare workflow carries no storage at all. Both shapes are refused by name
func TestResolveRunningScopeRefusesAContextRunningNoScriptWorkflow(t *testing.T) {
	t.Parallel()
	for name, withStorage := range map[string]bool{"storage without a running workflow": true, "no storage": false} {
		name, withStorage := name, withStorage
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if _, err := resolveIn(t, withStorage, false, "", "", ""); !errors.Is(err, ErrNoRunningWorkflow) {
				t.Errorf("error = %v, want ErrNoRunningWorkflow", err)
			}
		})
	}
}

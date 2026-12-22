// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"fmt"
	"sync/atomic"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

const (
	registerWorkflowName = "register_workflow"
	workflowTypeName     = "workflows.Workflow"
)

// A file evaluation ends when Program.Init returns. A saved callback copies
// only owner. Neither its thread nor its declarations follow it into a run.
type fileEvaluation struct {
	thread       *starlark.Thread
	owner        callbackOwner
	script       *Script
	declarations *declarations
	validation   bool
	dependencies *dependencyScriptLoader
}

func currentEvaluation(thread *starlark.Thread) *fileEvaluation {
	if active, ok := thread.Local(evaluationKey).(*atomic.Pointer[fileEvaluation]); ok {
		return active.Load()
	}
	return nil
}

// Publish the same callable and signature to scripts, the REPL and help.
type workflowBinding struct {
	*starFn
	value *starlark.Builtin
}

func (b *workflowBinding) ToStarValue(*Runtime, string) (starlark.Value, error) {
	return b.value, nil
}

func newWorkflowBinding(rt *Runtime) *workflowBinding {
	fn := MakeStarFn(
		"Register a workflow during file evaluation. A later call stops the current invocation even with use_result. An enclosing operation can handle the callback error with its own use_result.",
		[]Param{
			{Name: "workflow_function", Doc: "The Starlark function to register as a workflow. The function must have a docstring with argument and return types."},
			{Name: "workflow_id", Doc: "The Starlark function used to generate a logical, tenant-local workflow execution ID. This should accept the same arguments as the workflow function. Tenant prefixes are applied by Remediation Orchestrator and must not be returned by this function.", Optional: true, Default: nil},
			{Name: "on_failure", Doc: "The Starlark function to call if the workflow fails, not if it is canceled. A cancel while it runs stops its retries. This should accept the same arguments as the workflow function. An additional argument, `errors` of type `list[string]` or `string` can be specified for the error history to be passed in.", Optional: true, Default: nil},
			{Name: "on_cancel", Doc: "The Starlark function to call if the workflow is canceled. This should accept the same arguments as the workflow function.", Optional: true, Default: nil},
			{Name: "query", Doc: "The Starlark function to call to query the workflow. This should accept the same arguments as the workflow function.", Optional: true, Default: nil},
			{Name: "max_concurrency", Doc: "The maximum number of concurrent workflow executions. Defaults to infinite. This is best-effort enforced due to Temporal Count queries lack of strong consistency.", Optional: true, Default: 0},
			{Name: "circuit_breaker", Doc: "DEPRECATED: Circuit breakers are now managed through the web UI, not during registration", Optional: true, Default: make(map[string]any)},
		},
		[]Return{
			{Name: "workflow", Doc: "The workflow object."},
		},
		newWorkflow, AllowDuringValidation(),
	)
	signatures, err := fn.signatures(rt, registerWorkflowName)
	if err != nil {
		// The signature is static. An error here is a bug in ScriptRT.
		panic(err)
	}
	value := starlark.NewBuiltin(registerWorkflowName, func(thread *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		active := currentEvaluation(thread)
		// Clone copies thread locals. Only the evaluating thread may register.
		if active == nil || active.thread != thread || active.owner.rt != rt {
			return starlark.None, fmt.Errorf("register_workflow requires active file evaluation")
		}
		kwargs, opts := extractMaestroOptions(kwargs)
		goArgs, bindErr := fn.bindArguments(rt, registerWorkflowName, signatures, thread, args, kwargs)
		if bindErr != nil {
			return starlark.None, bindErr
		}
		results := fn.gofn.Call(goArgs)
		wf := results[0].Interface().(*Workflow)
		// Conversion snapshots wf.script and may fail. Finish it before publication.
		if wf != nil {
			wf.Script = active.script.Name
		}
		out, callErr := makeStarOut(rt, results)
		if callErr == nil {
			callErr = active.registerWorkflow(wf)
		}
		return wrapCallResult(registerWorkflowName, out, callErr, opts)
	})
	return &workflowBinding{starFn: fn, value: value}
}

func newWorkflow(main, id, onFailure, onCancel, query *starlark.Function, maxConcurrency int, _ map[string]any) (*Workflow, error) {
	if main == nil {
		return nil, fmt.Errorf("workflow_function must be a function")
	}
	return &Workflow{
		Name:           main.Name(),
		MainFn:         main,
		IDFn:           id,
		OnErrorFn:      onFailure,
		OnCancelFn:     onCancel,
		QueryFn:        query,
		MaxConcurrency: maxConcurrency,
	}, nil
}

func (f *fileEvaluation) registerWorkflow(wf *Workflow) error {
	args, err := workflowArgTypes(f.owner.rt, wf.MainFn, f.validation, f.script, f.dependencies)
	if err != nil {
		return fmt.Errorf("invalid docstring for workflow function %s: %w", wf.Name, err)
	}
	http := newEntrypoint(f.script, wf, wf.Name, EntrypointTypeHTTP, &args, nil, nil)
	return f.declarations.addWorkflow(wf, http)
}

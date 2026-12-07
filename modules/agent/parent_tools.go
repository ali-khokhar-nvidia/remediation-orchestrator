// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

const (
	// toolCallSignalPrefix is followed by the agent workflow ID, so each
	// agent.execute call reads only the calls of its own agent workflow.
	toolCallSignalPrefix = "agent-tool-call/"
	// toolResultSignalPrefix is followed by the call ID, so a result can only
	// reach the call that asked for it.
	toolResultSignalPrefix = "agent-tool-result/"
)

// toolCallRequest asks the parent to run one function tool.
type toolCallRequest struct {
	CallID string `json:"call_id"`
	Tool   string `json:"tool"`
}

// toolCallResult is what the agent workflow needs back from a tool call: the
// output the REPL would show, or the error text.
type toolCallResult struct {
	CallID string `json:"call_id"`
	Output string `json:"output,omitempty"`
	Failed bool   `json:"failed,omitempty"`
	Error  string `json:"error,omitempty"`
}

// buildParentRunTools builds the tools of an agent.execute call whose function
// tools run in the caller. A function tool is a Starlark function value with
// no parameters and a docstring; the agent workflow gets its name and
// docstring only. A dict with "source" is an inline tool and crosses as text.
func buildParentRunTools(tools []interface{}, toolParams map[string]map[string]any) ([]RegisteredTool, map[string]*starlark.Function, error) {
	var inlineDefs []ToolDefinition
	var parentTools []RegisteredTool
	functions := make(map[string]*starlark.Function)
	seenNames := make(map[string]bool)

	for i, item := range tools {
		toolValue := item
		approvalRequired := false
		inline := false
		var toolName, source string

		if dict, ok := item.(map[string]any); ok {
			value, hasTool := dict["tool"]
			if !hasTool {
				return nil, nil, fmt.Errorf("tool dict at index %d missing 'tool' key", i)
			}
			toolValue = value
			if approval, ok := dict["approval_required"].(bool); ok {
				approvalRequired = approval
			}
			if sourceValue, hasSource := dict["source"]; hasSource {
				if source, inline = sourceValue.(string); !inline {
					return nil, nil, fmt.Errorf("tool dict at index %d has non-string 'source' value: %T", i, sourceValue)
				}
				switch v := value.(type) {
				case string:
					toolName = v
				case *starlark.Function:
					toolName = v.Name()
				default:
					return nil, nil, fmt.Errorf("tool dict at index %d has invalid 'tool' value: expected string or function, got %s", i, valueTypeName(value))
				}
			}
		}

		if !inline {
			fn, err := parentRunTool(toolValue)
			if err != nil {
				return nil, nil, fmt.Errorf("invalid tool at index %d: %w", i, err)
			}
			toolName = fn.Name()
			functions[toolName] = fn
			parentTools = append(parentTools, RegisteredTool{
				Name:             toolName,
				Docstring:        strings.TrimSpace(fn.Doc()),
				ApprovalRequired: approvalRequired,
				ToolType:         ToolTypeFunction,
				RunInParent:      true,
			})
		}

		if seenNames[toolName] {
			return nil, nil, fmt.Errorf("duplicate tool name %q at index %d", toolName, i)
		}
		seenNames[toolName] = true

		if inline {
			inlineDefs = append(inlineDefs, ToolDefinition{Name: toolName, Source: source, ApprovalRequired: approvalRequired})
		}
	}

	// Inline tools keep their parameter check; a function tool reads a missing
	// param() key as an error when it runs.
	inlineTools, err := buildAndValidateTools(inlineDefs, toolParams)
	if err != nil {
		return nil, nil, err
	}
	// Inline tools come first, as they did when function tools crossed as text.
	return append(inlineTools, parentTools...), functions, nil
}

// parentRunTool checks that value can run as a function tool.
func parentRunTool(value any) (*starlark.Function, error) {
	fn, ok := value.(*starlark.Function)
	if !ok {
		if name, isName := value.(string); isName {
			return nil, fmt.Errorf("tool %q is a name: pass the function itself, or a dict with 'source'", name)
		}
		return nil, fmt.Errorf("expected a function or a dict, got %s", valueTypeName(value))
	}
	if fn.NumParams() != 0 || fn.NumKwonlyParams() != 0 || fn.HasVarargs() || fn.HasKwargs() {
		return nil, fmt.Errorf("tool %q must be arg-free", fn.Name())
	}
	if strings.TrimSpace(fn.Doc()) == "" {
		return nil, fmt.Errorf("function %q must start with a string literal docstring", fn.Name())
	}
	return fn, nil
}

func valueTypeName(value any) string {
	if v, ok := value.(starlark.Value); ok {
		return v.Type()
	}
	return fmt.Sprintf("%T", value)
}

// awaitAgentRunningTools waits for the agent workflow and runs each function
// tool it calls. When the agent workflow ends, a tool that still runs is
// cancelled, and this returns after the tool has stopped.
func (mod *Module) awaitAgentRunningTools(ctx workflow.Context, thread *starlark.Thread, future workflow.ChildWorkflowFuture, functions map[string]*starlark.Function, toolParams map[string]map[string]any, res *AgentWorkflowResults) error {
	var child workflow.Execution
	if err := future.GetChildWorkflowExecution().Get(ctx, &child); err != nil {
		return future.Get(ctx, res)
	}
	calls := workflow.GetSignalChannel(ctx, toolCallSignalPrefix+child.ID)
	toolCtx, cancelTools := workflow.WithCancel(ctx)
	running := 0
	done := false
	var childErr error

	// A selector takes only futures the SDK made, and an interceptor can wrap
	// the agent workflow's future, so a coroutine waits on it and settles one.
	childDone, settleChildDone := workflow.NewFuture(ctx)
	workflow.Go(ctx, func(gctx workflow.Context) {
		settleChildDone.SetError(future.Get(gctx, res))
	})

	selector := workflow.NewSelector(ctx)
	selector.AddFuture(childDone, func(f workflow.Future) {
		childErr = f.Get(ctx, nil)
		done = true
	})
	selector.AddReceive(calls, func(c workflow.ReceiveChannel, _ bool) {
		var request toolCallRequest
		// A corrupt payload can be dropped by the converter; never block past this selector.
		if !c.ReceiveAsync(&request) {
			return
		}
		running++
		workflow.Go(toolCtx, func(gctx workflow.Context) {
			defer func() { running-- }()
			// The agent workflow can end in the same workflow task as this call.
			if gctx.Err() != nil {
				return
			}
			result := mod.runParentTool(gctx, thread, functions, toolParams, request)
			if gctx.Err() != nil {
				return
			}
			if err := future.SignalChildWorkflow(gctx, toolResultSignalPrefix+request.CallID, result).Get(gctx, nil); err != nil {
				workflow.GetLogger(gctx).Warn("agent.execute: tool result not delivered", "tool", request.Tool, "error", err)
			}
		})
	})
	for !done {
		selector.Select(ctx)
	}

	cancelTools()
	// Wait even when ctx is cancelled, so no tool code runs after agent.execute returns.
	waitCtx, _ := workflow.NewDisconnectedContext(ctx)
	_ = workflow.Await(waitCtx, func() bool { return running == 0 })
	return childErr
}

// runParentTool calls one function tool on a clone of the agent.execute thread.
func (mod *Module) runParentTool(ctx workflow.Context, thread *starlark.Thread, functions map[string]*starlark.Function, toolParams map[string]map[string]any, request toolCallRequest) toolCallResult {
	result := toolCallResult{CallID: request.CallID}
	fn, ok := functions[request.Tool]
	if !ok {
		result.Failed = true
		result.Error = fmt.Sprintf("unknown function tool %q", request.Tool)
		return result
	}
	toolThread := thread.Clone()
	scriptrt.WithTemporalThreadModifier(ctx)(toolThread)
	scriptrt.SetParamLookup(toolThread, func(module, key string) (starlark.Value, error) {
		return lookupParam(mod.runtime, toolParams, module, key)
	})
	val, output, err := scriptrt.CallWithREPLOutput(toolThread, fn)
	if err != nil {
		result.Failed = true
		result.Error = err.Error()
		return result
	}
	// The agent workflow shows the value's string when the output is empty.
	if output == "" && val != nil {
		output = val.String()
	}
	result.Output = output
	return result
}

// callToolInParent asks the parent to run a function tool and waits for its
// result. waitErr is set when the call cannot finish: cancellation, the
// deadline, or a failed signal.
func callToolInParent(ctx workflow.Context, tool string, iteration int, deadline time.Time) (output string, toolErr error, waitErr error) {
	if err := callExecutionError(ctx, deadline); err != nil {
		return "", nil, err
	}
	info := workflow.GetInfo(ctx)
	if info.ParentWorkflowExecution == nil {
		return "", nil, fmt.Errorf("function tool %q runs in the parent workflow, and this agent workflow has none", tool)
	}
	request := toolCallRequest{CallID: strconv.Itoa(iteration), Tool: tool}
	results := workflow.GetSignalChannel(ctx, toolResultSignalPrefix+request.CallID)
	parent := info.ParentWorkflowExecution
	if err := workflow.SignalExternalWorkflow(ctx, parent.ID, parent.RunID, toolCallSignalPrefix+info.WorkflowExecution.ID, request).Get(ctx, nil); err != nil {
		if callErr := callExecutionError(ctx, deadline); callErr != nil {
			return "", nil, callErr
		}
		return "", nil, fmt.Errorf("call function tool %q in the parent workflow: %w", tool, err)
	}

	timerCtx, cancelTimer := workflow.WithCancel(ctx)
	defer cancelTimer()
	var timer workflow.Future
	if !deadline.IsZero() {
		timer = workflow.NewTimer(timerCtx, deadline.Sub(workflow.Now(ctx)))
	}
	for {
		var result toolCallResult
		received := false
		selector := workflow.NewSelector(ctx)
		selector.AddReceive(ctx.Done(), func(workflow.ReceiveChannel, bool) {})
		selector.AddReceive(results, func(ch workflow.ReceiveChannel, _ bool) {
			var payload json.RawMessage
			// A corrupt payload can be dropped by the converter; never block past this selector.
			if !ch.ReceiveAsync(&payload) {
				return
			}
			received = json.Unmarshal(payload, &result) == nil
		})
		if timer != nil {
			selector.AddFuture(timer, func(workflow.Future) {})
		}
		selector.Select(ctx)
		// The deadline and cancellation take precedence over a simultaneous result, as for approval.
		if err := callExecutionError(ctx, deadline); err != nil {
			return "", nil, err
		}
		if received {
			if result.Failed {
				return "", errors.New(result.Error), nil
			}
			return result.Output, nil, nil
		}
	}
}

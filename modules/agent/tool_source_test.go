// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

const probeHelper = "def probe():\n    \"\"\"Probe.\"\"\"\n    return 'helper'\n"

type callbackKeeper struct{ kept *scriptrt.Callback }

func (*callbackKeeper) Doc() string { return "Keeps a callback." }

func (k *callbackKeeper) Bindings() scriptrt.StarDict {
	return scriptrt.StarDict{"keep": scriptrt.MakeStarFn("Keep.", []scriptrt.Param{{Name: "fn", Doc: "fn"}}, nil,
		func(fn *scriptrt.Callback) error { k.kept = fn; return nil })}
}

func sourceRuntime(t *testing.T) (*scriptrt.Runtime, *callbackKeeper) {
	logger := slogt.New(t)
	mod := &Module{config: ModuleConfig{WorkflowTimeout: time.Second}, logger: logger, tenantWorkflowExecutor: workflowexec.NewTenantExecutor(workflowexec.ModeSingle), agentWorkflowName: executionChildFixtureName}
	keeper := &callbackKeeper{}
	mod.runtime = scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule(ModuleName, mod), scriptrt.WithModule("keeper", keeper)))
	return mod.runtime, keeper
}

// scriptParent runs main() of a script and records the agent's choice.
func scriptParent(t *testing.T, contents string) func(workflow.Context) (string, error) {
	rt, _ := sourceRuntime(t)
	return func(ctx workflow.Context) (string, error) {
		ctx = scriptrt.WithThreadLocalStorageInContext(ctx, scriptrt.NewThreadLocalStorage("", ""))
		s, err := rt.LoadScript(&scriptrt.Script{Name: "main.star", Contents: contents}, scriptrt.WithWorkflowContext(ctx),
			scriptrt.WithDependencyScripts(map[string]*scriptrt.Script{"helper.star": {Name: "helper.star", Contents: probeHelper}}))
		if err != nil {
			return "", err
		}
		fn, err := s.GetGlobal("main")
		if err != nil {
			return "", err
		}
		h, err := s.Execute(fn, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		if err != nil {
			return "", err
		}
		return record(ctx, h.Value().(string))
	}
}

func record(ctx workflow.Context, choice string) (string, error) {
	actCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Second})
	return choice, workflow.ExecuteActivity(actCtx, "record_agent_"+strings.ToLower(choice)).Get(ctx, nil)
}

func callbackParent(t *testing.T, contents string) func(workflow.Context) (string, error) {
	rt, keeper := sourceRuntime(t)
	if _, err := rt.LoadScript(&scriptrt.Script{Name: "main.star", Contents: contents + "keeper.keep(main)\n"}, scriptrt.WithScriptSource(helperSource)); err != nil {
		t.Fatal(err)
	}
	return func(ctx workflow.Context) (string, error) {
		h, err := keeper.kept.Execute(ctx, nil)
		if err != nil {
			return "", err
		}
		return record(ctx, h.Value().(string))
	}
}

func helperSource(context.Context, string) (*scriptrt.Script, error) {
	return &scriptrt.Script{Name: "helper.star", Contents: probeHelper}, nil
}

func replParent(t *testing.T, source scriptrt.ScriptSource, commands ...string) func(workflow.Context) (string, error) {
	rt, _ := sourceRuntime(t)
	return func(ctx workflow.Context) (string, error) {
		ctx = scriptrt.WithThreadLocalStorageInContext(ctx, scriptrt.NewThreadLocalStorage("", ""))
		session := scriptrt.NewREPLSession(rt, source, scriptrt.WithTemporalThreadModifier(ctx))
		var value starlark.Value
		for _, command := range commands {
			var err error
			if value, _, err = session.Execute(command); err != nil {
				return "", err
			}
		}
		return record(ctx, string(value.(starlark.String)))
	}
}

func agentCall(tool string) string {
	return "agent.execute('x', choices={'DONE': 'Done'}, tools=[" + tool + "], tool_params={}).choice"
}

const (
	renamedTool = "load('helper.star', other = 'probe')\ndef main():\n    return agent.execute('x', choices={'DONE': 'Done'}, tools=[other], tool_params={}).choice\n"
	plainTool   = "load('helper.star', 'probe')\ndef main():\n    return agent.execute('x', choices={'DONE': 'Done'}, tools=[probe], tool_params={}).choice\n"
	ownTool     = probeHelper + "def main():\n    return agent.execute('x', choices={'DONE': 'Done'}, tools=[probe], tool_params={}).choice\n"
)

// A run that started before the change must continue.
func TestOldRunsFindTheirTool(t *testing.T) {
	started, err := executionTimeoutHistories.ReadFile("testdata/execution_timeout_v1.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name   string
		parent func(workflow.Context) (string, error)
	}{
		{"plain tool", scriptParent(t, plainTool)},
		{"saved callback, own tool", callbackParent(t, ownTool)},
		{"REPL, typed tool", replParent(t, helperSource, probeHelper, agentCall("probe"))},
	} {
		t.Run(test.name, func(t *testing.T) {
			history, err := client.HistoryFromJSON(bytes.NewReader(started), client.HistoryJSONOptions{})
			if err != nil {
				t.Fatal(err)
			}
			replayer := worker.NewWorkflowReplayer()
			replayer.RegisterWorkflowWithOptions(test.parent, workflow.RegisterOptions{Name: executionParentFixtureName})
			if err := replayer.ReplayWorkflowHistory(nil, history); err != nil {
				t.Error(err)
			}
		})
	}
}

func TestToolCarriesItsOwnSource(t *testing.T) {
	run := func(t *testing.T, parent func(workflow.Context) (string, error)) string {
		env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
		env.RegisterWorkflowWithOptions(parent, workflow.RegisterOptions{Name: "parent"})
		env.RegisterWorkflowWithOptions(func(_ workflow.Context, args AgentWorkflowArgs) (*AgentWorkflowResults, error) {
			// The child gets the text of the function that the script passed.
			if len(args.Tools) != 1 || !strings.Contains(args.Tools[0].Source, "helper") {
				return &AgentWorkflowResults{Choice: "WRONG"}, nil
			}
			return &AgentWorkflowResults{Choice: "DONE"}, nil
		}, workflow.RegisterOptions{Name: executionChildFixtureName})
		for _, choice := range []string{"error", "done", "wrong"} {
			env.RegisterActivityWithOptions(func(context.Context) error { return nil }, activity.RegisterOptions{Name: "record_agent_" + choice})
		}
		env.ExecuteWorkflow("parent")
		if err := env.GetWorkflowError(); err != nil {
			t.Fatal(err)
		}
		var choice string
		if err := env.GetWorkflowResult(&choice); err != nil {
			t.Fatal(err)
		}
		return choice
	}
	otherProbe := strings.Replace(probeHelper, "helper", "other", 1)
	for name, parent := range map[string]func(workflow.Context) (string, error){
		"script":                          scriptParent(t, plainTool),
		"script, renamed":                 scriptParent(t, renamedTool),
		"saved callback, loaded tool":     callbackParent(t, plainTool),
		"saved callback, own tool":        callbackParent(t, ownTool),
		"REPL, typed":                     replParent(t, helperSource, probeHelper, agentCall("probe")),
		"REPL, typed in the same command": replParent(t, helperSource, probeHelper+"choice = "+agentCall("probe"), "choice"),
		"REPL, typed, then name reused":   replParent(t, helperSource, probeHelper, "old = probe", otherProbe, agentCall("old")),
		"REPL without a script source":    replParent(t, nil, probeHelper, agentCall("probe")),
		"REPL, loaded":                    replParent(t, helperSource, "load('helper.star', 'probe')", agentCall("probe")),
		"REPL, loaded, renamed":           replParent(t, helperSource, "load('helper.star', other = 'probe')", agentCall("other")),
	} {
		t.Run(name, func(t *testing.T) {
			if got := run(t, parent); got != "DONE" {
				t.Errorf("choice = %q, want the tool's own text in the child workflow", got)
			}
		})
	}
}

// A dict's name can differ from the name in its source, and the agent only sees the latter.
func TestTwoToolsCannotShareAName(t *testing.T) {
	withApproval := map[string]any{"tool": "hint", "source": probeHelper, "approval_required": true}
	for name, tt := range map[string]struct{ other, source, want string }{
		"in the source": {other: "other", source: probeHelper, want: "probe"},
		"in the dict":   {other: "hint", source: "probe()", want: "hint"},
	} {
		t.Run(name, func(t *testing.T) {
			tools := []any{withApproval, map[string]any{"tool": tt.other, "source": tt.source}}
			if _, err := buildAndValidateAllTools(tools, nil); err == nil || !strings.Contains(err.Error(), fmt.Sprintf("duplicate tool name %q", tt.want)) {
				t.Errorf("err = %v, want duplicate tool name %q", err, tt.want)
			}
		})
	}
}

// A function can call a tool that the script passed as text, wherever that one is in the list.
func TestFunctionToolCallsAnInlineTool(t *testing.T) {
	rt, _ := sourceRuntime(t)
	script := scriptrt.NewREPLSession(rt, nil)
	var caller starlark.Value
	for _, command := range []string{probeHelper, "def caller():\n    \"\"\"Caller.\"\"\"\n    return probe()\n", "caller"} {
		var err error
		if caller, _, err = script.Execute(command); err != nil {
			t.Fatal(err)
		}
	}
	tools, err := buildAndValidateAllTools([]any{caller, map[string]any{"tool": "probe", "source": probeHelper}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	agent := scriptrt.NewREPLSession(rt, nil)
	if err := (&Module{}).preloadTools(agent, tools); err != nil {
		t.Fatal(err)
	}
	if got, _, err := agent.Execute("caller()"); err != nil || got != starlark.String("helper") {
		t.Errorf("caller() = %v, %v, want the inline tool's value", got, err)
	}
}

// The source in the dict counts, also when it is empty by mistake.
func TestEmptySourceIsRefused(t *testing.T) {
	rt, _ := sourceRuntime(t)
	script := scriptrt.NewREPLSession(rt, nil)
	if _, _, err := script.Execute(probeHelper); err != nil {
		t.Fatal(err)
	}
	probe, _, err := script.Execute("probe")
	if err != nil {
		t.Fatal(err)
	}
	for _, tool := range []any{probe, "probe"} {
		if tools, err := buildAndValidateAllTools([]any{map[string]any{"tool": tool, "source": ""}}, nil); err == nil {
			t.Errorf("%v with an empty source became %+v", tool, tools)
		}
	}
}

// The tools of a workflow often come from one big script.
func TestToolsOfOneScriptParseItOnce(t *testing.T) {
	var script strings.Builder
	script.WriteString("def data():\n    return [\n" + strings.Repeat("        {'a': 1, 'b': [2, 3], 'c': 'd'},\n", 3000) + "    ]\n")
	const count = 50
	for i := range count {
		fmt.Fprintf(&script, "def p%d():\n    \"\"\"Probe.\"\"\"\n    return 1\n", i)
	}
	rt, _ := sourceRuntime(t)
	s, err := rt.LoadScript(&scriptrt.Script{Name: "main.star", Contents: script.String()})
	if err != nil {
		t.Fatal(err)
	}
	tools := make([]any, count)
	for i := range tools {
		if tools[i], err = s.GetGlobal(fmt.Sprintf("p%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	allocs := func(tools []any) float64 {
		return testing.AllocsPerRun(1, func() {
			if _, err := buildAndValidateAllTools(tools, nil); err != nil {
				t.Fatal(err)
			}
		})
	}
	if one, all := allocs(tools[:1]), allocs(tools); all > 2*one {
		t.Errorf("one tool takes %.0f allocations, %d tools take %.0f", one, count, all)
	}
}

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

const (
	parentToolsChildName     = "agent-parent-tools-child"
	parentToolsArgsChildName = "agent-parent-tools-args-child"
)

// parentToolsFixture runs agent.execute from a script or a REPL with the real
// agent workflow as the child and a scripted LLM.
type parentToolsFixture struct {
	t   *testing.T
	env *testsuite.TestWorkflowEnvironment
	mod *Module

	mu       sync.Mutex
	feedback []string // the last user message the LLM saw on each call after the first

	probes      int
	toolStopped bool
	stoppedAt   time.Time

	childArgs AgentWorkflowArgs // what the args child received
}

func newParentToolsFixture(t *testing.T, codes ...string) *parentToolsFixture {
	t.Helper()
	f := &parentToolsFixture{t: t, env: (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()}
	logger := slogt.New(t)
	f.mod = &Module{
		config:                 ModuleConfig{MaxIterations: len(codes), WorkflowTimeout: time.Minute},
		logger:                 logger,
		tenantWorkflowExecutor: workflowexec.NewTenantExecutor(workflowexec.ModeSingle),
		agentWorkflowName:      parentToolsChildName,
	}
	f.mod.runtime = scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(
		scriptrt.WithModule(ModuleName, f.mod),
		scriptrt.WithBuiltin(scriptrt.ModuleFunc("parent tool test builtins", func(_ *scriptrt.Session, _ *slog.Logger) scriptrt.StarDict {
			return scriptrt.StarDict{
				"probe": scriptrt.MakeStarFn("Count calls.", nil, nil, func(_ workflow.Context) error {
					f.probes++
					return nil
				}),
				"wait_long": scriptrt.MakeStarFn("Sleep for an hour.", nil, nil, func(ctx workflow.Context) error {
					err := workflow.Sleep(ctx, time.Hour)
					f.toolStopped = true
					f.stoppedAt = workflow.Now(ctx)
					return err
				}),
			}
		})),
	))
	generate := func(_ context.Context, args generateCodeArgs) (*generateCodeResult, error) {
		iteration := (len(args.Messages) - 2) / 2
		if iteration > 0 {
			f.mu.Lock()
			f.feedback = append(f.feedback, args.Messages[len(args.Messages)-1].Content)
			f.mu.Unlock()
		}
		return &generateCodeResult{StarlarkCode: codes[iteration]}, nil
	}
	f.mod.generateCode = temporalutil.NewExecuteActivityFunc(ModuleName, "parent_tools_test_generate", generate, temporalutil.DefaultFastTimeout)
	f.env.RegisterActivityWithOptions(generate, activity.RegisterOptions{Name: ModuleName + "/parent_tools_test_generate"})
	f.env.RegisterWorkflowWithOptions(f.mod.AgentWorkflow, workflow.RegisterOptions{Name: parentToolsChildName})
	// Records its arguments in place of the agent workflow. The test suite
	// rejects a registration after a mock, so it is registered here.
	f.env.RegisterWorkflowWithOptions(func(_ workflow.Context, args AgentWorkflowArgs) (*AgentWorkflowResults, error) {
		f.childArgs = args
		return &AgentWorkflowResults{Choice: "DONE"}, nil
	}, workflow.RegisterOptions{Name: parentToolsArgsChildName})
	f.env.OnGetVersion("agent-self-indexing", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	f.env.OnGetVersion(agentAmbientFeatureFlagsVersionKey, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	return f
}

// runScript loads root.star with deps and returns what its function fn returns.
func (f *parentToolsFixture) runScript(root string, deps map[string]string, fn string) string {
	f.t.Helper()
	f.env.ExecuteWorkflow(func(ctx workflow.Context) (string, error) {
		ctx = scriptrt.WithThreadLocalStorageInContext(ctx, scriptrt.NewThreadLocalStorage("", ""))
		scripts := make(map[string]*scriptrt.Script, len(deps))
		for name, contents := range deps {
			scripts[name] = &scriptrt.Script{Name: name, Contents: contents}
		}
		session, err := f.mod.runtime.LoadScript(&scriptrt.Script{Name: "root.star", Contents: root}, scriptrt.WithWorkflowContext(ctx), scriptrt.WithDependencyScripts(scripts))
		if err != nil {
			return "", err
		}
		main, err := session.GetGlobal(fn)
		if err != nil {
			return "", err
		}
		handle, err := session.Execute(main, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		if err != nil {
			return "", err
		}
		var out string
		return out, handle.Get(&out)
	})
	if err := f.env.GetWorkflowError(); err != nil {
		f.t.Fatal(err)
	}
	var out string
	if err := f.env.GetWorkflowResult(&out); err != nil {
		f.t.Fatal(err)
	}
	return out
}

// requireToolOutputs checks the tool output the LLM saw after each call.
func (f *parentToolsFixture) requireToolOutputs(want ...string) {
	f.t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.feedback) < len(want) {
		f.t.Fatalf("LLM saw %d tool results, want at least %d: %q", len(f.feedback), len(want), f.feedback)
	}
	for i, output := range want {
		if !strings.Contains(f.feedback[i], "```console\n"+output+"\n```") {
			f.t.Fatalf("tool result %d = %q, want output %q", i, f.feedback[i], output)
		}
	}
}

// Each tool is the function value the script passed: an alias of a same-named
// function, a re-export, a closure, a struct field and a root function, all
// passed to agent.execute from a loaded file.
func TestAgentExecuteRunsEachFunctionToolValue(t *testing.T) {
	f := newParentToolsFixture(t, "check()", "deep()", "closure_tool()", "struct_tool()", "root_tool()", `choose("DONE", "done")`)
	root := `
load("dep.star", "kit", dep_check = "check")
load("dep2.star", "deep_tool")
load("helper.star", "run")

def check():
    """Root check."""
    return "root.check"

def root_tool():
    """Root tool."""
    print("root says")
    return "root"

def make(value):
    def closure_tool():
        """Closure tool."""
        return value
    return closure_tool

def main():
    return run([dep_check, deep_tool, make("captured"), kit.tool, root_tool])
`
	deps := map[string]string{
		"dep.star": `
def check():
    """Dep check."""
    return "dep.check"

def struct_tool():
    """Struct tool."""
    return "dep.struct"

kit = struct(tool = struct_tool)
`,
		"dep2.star": `
load("dep3.star", "deep")

deep_tool = deep
`,
		"dep3.star": `
def deep():
    """Deep tool."""
    return "dep3.deep"
`,
		"helper.star": `
def run(tools):
    return agent.execute("Run each tool.", choices = {"DONE": "Done"}, tools = tools, tool_params = {}).choice
`,
	}
	if choice := f.runScript(root, deps, "main"); choice != "DONE" {
		t.Fatalf("choice=%q want DONE", choice)
	}
	f.requireToolOutputs("dep.check", "dep3.deep", "captured", "dep.struct", "root says\nroot")
}

// A REPL cell's function runs with the REPL globals, and its prints are the
// tool output, not output of the cell that calls agent.execute.
func TestAgentExecuteRunsREPLCellTool(t *testing.T) {
	f := newParentToolsFixture(t, "cell_tool()", `choose("DONE", "done")`)
	f.env.ExecuteWorkflow(func(ctx workflow.Context) (string, error) {
		ctx = scriptrt.WithThreadLocalStorageInContext(ctx, scriptrt.NewThreadLocalStorage("", ""))
		repl := scriptrt.NewREPLSession(f.mod.runtime, nil, scriptrt.WithTemporalThreadModifier(ctx))
		if _, _, err := repl.Execute(`greeting = "hello from cell"`); err != nil {
			return "", err
		}
		if _, _, err := repl.Execute("def cell_tool():\n    \"\"\"Cell tool.\"\"\"\n    print(greeting)\n    return 7\n"); err != nil {
			return "", err
		}
		_, output, err := repl.Execute(`agent.execute("Run the tool.", choices = {"DONE": "Done"}, tools = [cell_tool], tool_params = {}).choice`)
		return output, err
	})
	if err := f.env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	var cellOutput string
	if err := f.env.GetWorkflowResult(&cellOutput); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(cellOutput, "hello from cell") {
		t.Fatalf("tool print reached the calling cell: %q", cellOutput)
	}
	f.requireToolOutputs("hello from cell\n7")
}

// LLM code that passes an argument to a function tool is rejected before the
// argument runs.
func TestAgentExecuteRejectsFunctionToolArguments(t *testing.T) {
	f := newParentToolsFixture(t, "check(probe())", `choose("DONE", "done")`)
	root := `
def check():
    """Check."""
    return "checked"

def main():
    return agent.execute("Check.", choices = {"DONE": "Done"}, tools = [check], tool_params = {}).choice
`
	if choice := f.runScript(root, nil, "main"); choice != "DONE" {
		t.Fatalf("choice=%q want DONE", choice)
	}
	if f.probes != 0 {
		t.Fatalf("argument code ran %d times", f.probes)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.feedback) != 1 || !strings.Contains(f.feedback[0], `function tool "check" takes no arguments`) {
		t.Fatalf("LLM feedback=%q", f.feedback)
	}
}

// When the agent workflow times out while a tool runs, the tool is cancelled
// and agent.execute returns after it stops, long before its timer would fire.
func TestAgentExecuteCancelsRunningToolWhenAgentEnds(t *testing.T) {
	f := newParentToolsFixture(t, "slow()")
	f.mod.config.WorkflowTimeout = 5 * time.Second
	var started, returned time.Time
	var stoppedBeforeReturn bool
	f.env.ExecuteWorkflow(func(ctx workflow.Context) (string, error) {
		ctx = scriptrt.WithThreadLocalStorageInContext(ctx, scriptrt.NewThreadLocalStorage("", ""))
		session, err := f.mod.runtime.LoadScript(&scriptrt.Script{Name: "root.star", Contents: `
def slow():
    """Slow."""
    wait_long()
    return "late"

def main():
    return agent.execute("Wait.", choices = {"DONE": "Done"}, tools = [slow], tool_params = {}).choice
`}, scriptrt.WithWorkflowContext(ctx))
		if err != nil {
			return "", err
		}
		main, err := session.GetGlobal("main")
		if err != nil {
			return "", err
		}
		started = workflow.Now(ctx)
		handle, err := session.Execute(main, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		returned = workflow.Now(ctx)
		stoppedBeforeReturn = f.toolStopped
		if err != nil {
			return "", err
		}
		var choice string
		return choice, handle.Get(&choice)
	})
	if err := f.env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	var choice string
	if err := f.env.GetWorkflowResult(&choice); err != nil {
		t.Fatal(err)
	}
	if choice != "TIMEOUT" {
		t.Fatalf("choice=%q want TIMEOUT", choice)
	}
	if !stoppedBeforeReturn || f.stoppedAt.After(returned) {
		t.Fatalf("tool stopped=%t at %v, agent.execute returned at %v", stoppedBeforeReturn, f.stoppedAt, returned)
	}
	if elapsed := returned.Sub(started); elapsed >= time.Hour {
		t.Fatalf("agent.execute returned after %v, want before the tool's timer", elapsed)
	}
}

// A function tool reads its params in the parent; a missing key comes back to
// the LLM as the tool's error, and param outside a tool call fails.
func TestAgentExecuteFunctionToolParams(t *testing.T) {
	f := newParentToolsFixture(t, "read_host()", "read_missing()", `choose("DONE", "done")`)
	root := `
def read_host():
    """Read the host."""
    return param("ctx", "host")

def read_missing():
    """Read a missing key."""
    return param("ctx", "missing")

def main():
    return agent.execute("Read.", choices = {"DONE": "Done"}, tools = [read_host, read_missing], tool_params = {"ctx": {"host": "h1"}}).choice

def outside():
    return param("ctx", "host")
`
	if choice := f.runScript(root, nil, "main"); choice != "DONE" {
		t.Fatalf("choice=%q want DONE", choice)
	}
	f.requireToolOutputs("h1")
	f.mu.Lock()
	missing := f.feedback[1]
	f.mu.Unlock()
	if !strings.Contains(missing, "**Code Execution Failed**") || !strings.Contains(missing, `param: key "missing" missing in module "ctx"`) {
		t.Fatalf("missing key feedback=%q", missing)
	}

	outside := newParentToolsFixture(t)
	outside.env.ExecuteWorkflow(func(ctx workflow.Context) (string, error) {
		session, err := outside.mod.runtime.LoadScript(&scriptrt.Script{Name: "root.star", Contents: root}, scriptrt.WithWorkflowContext(ctx))
		if err != nil {
			return "", err
		}
		fn, err := session.GetGlobal("outside")
		if err != nil {
			return "", err
		}
		_, err = session.Execute(fn, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		if err == nil {
			return "", nil
		}
		return err.Error(), nil
	})
	if err := outside.env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	var outsideErr string
	if err := outside.env.GetWorkflowResult(&outsideErr); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(outsideErr, "param() is only available in agent tool execution context") {
		t.Fatalf("param outside a tool: error=%q", outsideErr)
	}
}

// At the default version the agent workflow gets each function tool's source
// and preloads it; at the new version it gets the tool by name only.
func TestAgentExecuteToolsInParentGate(t *testing.T) {
	root := `
def check():
    """Check."""
    return "checked"

def main():
    return agent.execute("Check.", choices = {"DONE": "Done"}, tools = [check], tool_params = {}).choice
`
	for _, test := range []struct {
		name    string
		version workflow.Version
	}{
		{name: "default", version: workflow.DefaultVersion},
		{name: "tools in parent", version: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newParentToolsFixture(t)
			f.mod.agentWorkflowName = parentToolsArgsChildName
			f.env.OnGetVersion(scriptrt.AgentToolsInParentVersionKey, workflow.DefaultVersion, 1).Return(test.version)
			if choice := f.runScript(root, nil, "main"); choice != "DONE" {
				t.Fatalf("choice=%q want DONE", choice)
			}
			got := f.childArgs
			if len(got.Tools) != 1 || got.Tools[0].Name != "check" || got.Tools[0].Docstring != "Check." {
				t.Fatalf("tools=%+v", got.Tools)
			}
			tool := got.Tools[0]
			if test.version == workflow.DefaultVersion {
				if !strings.Contains(tool.Source, "def check():") || tool.RunInParent || got.ArgFreeToolCalls {
					t.Fatalf("default version sent tool=%+v arg-free=%t", tool, got.ArgFreeToolCalls)
				}
				return
			}
			if tool.Source != "" || !tool.RunInParent || !got.ArgFreeToolCalls {
				t.Fatalf("new version sent tool=%+v arg-free=%t", tool, got.ArgFreeToolCalls)
			}
		})
	}
}

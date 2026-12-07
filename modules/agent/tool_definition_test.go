// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"strings"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

const (
	toolDefinitionParentFixtureName = "agent-tool-definition-parent-fixture"
	toolDefinitionChildFixtureName  = "agent-tool-definition-child-fixture"
)

const (
	toolDefinitionToolsTool = `def tool():
    """Tool of tools.star."""
    return "tools"`
	toolDefinitionToolsCheck = `def check():
    """Check of tools.star."""
    return "tools check"`
	toolDefinitionSharedTool = `def shared_tool():
    """Tool of shared.star."""
    return "shared"`
	toolDefinitionRootCheck = `def check():
    """Check of root.star."""
    return "root check"`
	toolDefinitionRootTool = `def root_tool():
    """Tool of root.star."""
    return "root"`
	toolDefinitionNestedTool = `def inner():
        """Nested tool."""
        return "nested"`
)

const toolDefinitionRoot = `load("tools.star", aliased = "tool", tools_check = "check")
load("reexport.star", "exported_tool")
load("shared.star", "run", "shared")

` + toolDefinitionRootCheck + `

` + toolDefinitionRootTool + `

def call(tools):
    r = agent.execute("prompt", choices = {"DONE": "Done"}, tools = tools, tool_params = {})
    return r.choice + ": " + r.description

def alias():
    return call([aliased])

def reexport():
    return call([exported_tool])

def same_name():
    return call([tools_check])

def from_loaded_script():
    return run([root_tool])

def struct_field():
    return call([shared.tool])

def nested():
    ` + toolDefinitionNestedTool + `

    return call([inner])

def closure():
    value = "captured"

    def inner():
        """Closure tool."""
        return value

    return call([inner])

def lambda_tool():
    return call([lambda: "lambda"])

def by_name():
    return call(["root_tool"])

def by_name_dict():
    return call([{"tool": "root_tool"}])
`

func newToolDefinitionParent(t *testing.T) func(workflow.Context, string) (string, error) {
	t.Helper()
	logger := slogt.New(t)
	mod := &Module{config: ModuleConfig{WorkflowTimeout: time.Second}, logger: logger, tenantWorkflowExecutor: workflowexec.NewTenantExecutor(workflowexec.ModeSingle), agentWorkflowName: toolDefinitionChildFixtureName}
	mod.runtime = scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules(scriptrt.WithModule(ModuleName, mod)))
	return func(ctx workflow.Context, entry string) (string, error) {
		ctx = scriptrt.WithThreadLocalStorageInContext(ctx, scriptrt.NewThreadLocalStorage("", ""))
		deps := map[string]*scriptrt.Script{
			"tools.star": {Name: "tools.star", Contents: toolDefinitionToolsTool + "\n\n" + toolDefinitionToolsCheck + "\n"},
			"reexport.star": {Name: "reexport.star", Contents: `load("tools.star", "tool")

exported_tool = tool
`},
			"shared.star": {Name: "shared.star", Contents: toolDefinitionSharedTool + `

shared = struct(tool = shared_tool)

def run(tools):
    r = agent.execute("prompt", choices = {"DONE": "Done"}, tools = tools, tool_params = {})
    return r.choice + ": " + r.description
`},
		}
		session, err := mod.runtime.LoadScript(
			&scriptrt.Script{Name: "root.star", Contents: toolDefinitionRoot},
			scriptrt.WithDependencyScripts(deps),
			scriptrt.WithWorkflowContext(ctx),
		)
		if err != nil {
			return "", err
		}
		fn, err := session.GetGlobal(entry)
		if err != nil {
			return "", err
		}
		handle, err := session.Execute(fn, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx))
		if err != nil {
			return "", err
		}
		var result string
		err = handle.Get(&result)
		return result, err
	}
}

// runToolDefinitionFixture runs entry of the root script, which calls
// agent.execute, and returns its result and the tools the child agent got.
func runToolDefinitionFixture(t *testing.T, entry string, toolDefinitionVersion *workflow.Version) (string, []RegisteredTool) {
	t.Helper()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterWorkflowWithOptions(newToolDefinitionParent(t), workflow.RegisterOptions{Name: toolDefinitionParentFixtureName})
	var tools []RegisteredTool
	env.RegisterWorkflowWithOptions(func(_ workflow.Context, args AgentWorkflowArgs) (*AgentWorkflowResults, error) {
		tools = args.Tools
		return &AgentWorkflowResults{Choice: "DONE", Description: "done"}, nil
	}, workflow.RegisterOptions{Name: toolDefinitionChildFixtureName})
	if toolDefinitionVersion != nil {
		env.OnGetVersion(agentExecuteToolDefinitionVersionKey, workflow.DefaultVersion, 1).Return(*toolDefinitionVersion)
	}
	env.ExecuteWorkflow(toolDefinitionParentFixtureName, entry)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	var result string
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatal(err)
	}
	return result, tools
}

func TestAgentExecuteFindsFunctionToolByDefinition(t *testing.T) {
	for _, test := range []struct {
		entry  string
		source string
	}{
		{entry: "alias", source: toolDefinitionToolsTool},
		{entry: "reexport", source: toolDefinitionToolsTool},
		{entry: "same_name", source: toolDefinitionToolsCheck},
		{entry: "from_loaded_script", source: toolDefinitionRootTool},
		{entry: "struct_field", source: toolDefinitionSharedTool},
		{entry: "nested", source: toolDefinitionNestedTool},
	} {
		t.Run(test.entry, func(t *testing.T) {
			result, tools := runToolDefinitionFixture(t, test.entry, nil)
			if result != "DONE: done" {
				t.Fatalf("result = %q, want the child's result", result)
			}
			if len(tools) != 1 || tools[0].Source != test.source {
				t.Fatalf("tools = %+v, want one tool with source %q", tools, test.source)
			}
		})
	}
}

func TestAgentExecuteRejectsFunctionToolWithoutDefinition(t *testing.T) {
	for _, test := range []struct {
		entry string
		err   string
	}{
		{entry: "closure", err: `function "inner" uses variables of its enclosing function`},
		{entry: "lambda_tool", err: "a lambda has no def statement"},
		{entry: "by_name", err: `tool "root_tool" at index 0 is given by name`},
		{entry: "by_name_dict", err: `tool "root_tool" at index 0 is given by name`},
	} {
		t.Run(test.entry, func(t *testing.T) {
			result, tools := runToolDefinitionFixture(t, test.entry, nil)
			if !strings.HasPrefix(result, "ERROR: ") || !strings.Contains(result, test.err) {
				t.Fatalf("result = %q, want an ERROR that contains %q", result, test.err)
			}
			if tools != nil {
				t.Fatalf("child started with tools %+v", tools)
			}
		})
	}
}

// TestAgentExecuteToolDefinitionVersion checks that runs at the default version
// keep the lookup by name, which sends the calling script's function of that
// name.
func TestAgentExecuteToolDefinitionVersion(t *testing.T) {
	for _, test := range []struct {
		name    string
		version workflow.Version
		source  string
	}{
		{name: "default", version: workflow.DefaultVersion, source: toolDefinitionRootCheck},
		{name: "v1", version: 1, source: toolDefinitionToolsCheck},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, tools := runToolDefinitionFixture(t, "same_name", &test.version)
			if len(tools) != 1 || tools[0].Source != test.source {
				t.Fatalf("tools = %+v, want one tool with source %q", tools, test.source)
			}
		})
	}
}

// TestAgentExecuteToolNameVersion checks that runs at the default version keep
// the lookup of a tool given by name, which the new version rejects.
func TestAgentExecuteToolNameVersion(t *testing.T) {
	version := workflow.DefaultVersion
	result, tools := runToolDefinitionFixture(t, "by_name", &version)
	if result != "DONE: done" || len(tools) != 1 || tools[0].Source != toolDefinitionRootTool {
		t.Fatalf("default: result = %q, tools = %+v, want one tool with source %q", result, tools, toolDefinitionRootTool)
	}

	version = 1
	result, tools = runToolDefinitionFixture(t, "by_name", &version)
	if !strings.HasPrefix(result, "ERROR: ") || !strings.Contains(result, "is given by name") || tools != nil {
		t.Fatalf("v1: result = %q, tools = %+v, want an ERROR and no child", result, tools)
	}
}

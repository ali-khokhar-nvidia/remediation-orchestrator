// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"strings"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
	starlarkjson "github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/lib/json"
	starlarkmath "github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/lib/math"
	starlarktime "github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/lib/time"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlarkstruct"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/syntax"
)

// replFileOptions extends the shared fileOptions with LoadBindsGlobally so that
// load() names are written back into the REPL globals dict after execution.
var replFileOptions = &syntax.FileOptions{
	Set:               true,
	Recursion:         true,
	LoadBindsGlobally: true,
}

// replFilename stands for the code that is typed into the REPL.
const replFilename = "repl.star"

// REPLSession runs the commands of a REPL and keeps their variables. Commands can't
// declare a workflow or an entrypoint, because only a script that loads can.
type REPLSession struct {
	rt     *Runtime
	logger *slog.Logger

	output strings.Builder // everything that was printed since the last command started

	depScriptLoader *dependencyScriptLoader

	globals     starlark.StringDict
	initialized bool
}

// REPL runs code that isn't a script, such as the code that an agent writes, with the modules of a
// runtime. It doesn't give the runtime away, so its user can't load a script.
type REPL struct {
	rt *Runtime
}

func NewREPL(rt *Runtime) REPL {
	return REPL{rt: rt}
}

// NewSession starts a REPL session that can't load() scripts.
func (r REPL) NewSession() *REPLSession {
	return NewREPLSession(r.rt, nil)
}

func NewREPLSession(rt *Runtime, scriptSource ScriptSource) *REPLSession {
	s := &REPLSession{
		rt:      rt,
		logger:  rt.logger.With("session", "repl"),
		globals: make(starlark.StringDict),
	}
	if scriptSource != nil {
		s.depScriptLoader = newDependencyScriptLoader()
		s.depScriptLoader.source = scriptSource
	}
	return s
}

// initialize sets up the REPL environment with builtins and modules
func (s *REPLSession) initialize() {
	s.globals = s.constructBuiltIns()
	s.initialized = true
}

type REPLOptions struct {
	extraBuiltins map[string]ArgsFn
}

type REPLExecuteOption func(ro *REPLOptions)

func WithExtraBuiltin(name string, fn ArgsFn) REPLExecuteOption {
	return func(ro *REPLOptions) {
		if ro.extraBuiltins == nil {
			ro.extraBuiltins = make(map[string]ArgsFn)
		}
		ro.extraBuiltins[name] = fn
	}
}

// Execute runs a command and returns the last expression's value and the output of the print statements,
// also when the command fails. A command that ends with a question mark asks for help. It runs in ctx, with
// the hooks that ctx has. ctx is nil outside a workflow.
func (s *REPLSession) Execute(ctx workflow.Context, code string, reo ...REPLExecuteOption) (starlark.Value, string, error) {
	return s.execute(ctx, preprocessREPLInput(code), reo...)
}

// Define runs source that defines functions for later commands.
func (s *REPLSession) Define(ctx workflow.Context, source string, reo ...REPLExecuteOption) error {
	_, _, err := s.execute(ctx, source, reo...)
	return err
}

func (s *REPLSession) execute(ctx workflow.Context, code string, reo ...REPLExecuteOption) (starlark.Value, string, error) {
	if !s.initialized {
		s.initialize()
	}

	// Process REPL execute options
	opts := &REPLOptions{}
	for _, option := range reo {
		option(opts)
	}

	s.output.Reset()
	command := execution{ctx: ctx, hooks: hooksOf(ctx), logger: scriptLogger{Logger: s.logger, script: replFilename}}
	if s.depScriptLoader != nil {
		command.session = &Session{
			rt:              s.rt,
			script:          &Script{Name: "<repl>"},
			entrypoints:     make(map[string]*Entrypoint),
			workflows:       make(map[string]*Workflow),
			depScriptLoader: s.depScriptLoader,
			print:           starlark.NewBuiltin("print", s.print),
		}
	}
	if ctx != nil {
		// The runtime's logger would repeat the command's lines on every replay.
		command.logger.Logger = slog.New(NewWorkflowSlogHandler(workflow.GetLogger(ctx), "session", "repl"))
	}
	thread := command.newThread()

	// Add extra builtins from options
	for name, fn := range wfutil.Iterate(opts.extraBuiltins) {
		s.globals[name] = makeArgsFn(s.rt, name, fn)
	}

	file, err := replFileOptions.Parse(replFilename, code, syntax.RetainComments)
	if err != nil {
		return nil, "", fmt.Errorf("error parsing code: %w", err)
	}
	file.Source = code

	var resultVal starlark.Value
	if expr := soleExpr(file); expr != nil {
		// Single expression case:  Evaluate directly.
		resultVal, err = starlark.EvalExprOptions(replFileOptions, thread, expr, s.globals)
		if err != nil {
			return nil, s.output.String(), fmt.Errorf("error evaluating code: %w", err)
		}
	} else {
		// Multi-statement case: Use ExecREPLChunk.
		err = starlark.ExecREPLChunk(file, thread, s.globals)
		if err != nil {
			return nil, s.output.String(), fmt.Errorf("error evaluating code: %w", err)
		}
	}

	output := s.output.String()
	switch {
	case resultVal == nil: // statements have no value
	case resultVal != starlark.None:
		output += formatStarlarkValue(resultVal, 0)
	case output == "":
		output = "None"
	}
	return resultVal, output, nil
}

func soleExpr(f *syntax.File) syntax.Expr {
	if len(f.Stmts) == 1 {
		if stmt, ok := f.Stmts[0].(*syntax.ExprStmt); ok {
			return stmt.X
		}
	}
	return nil
}

// preprocessREPLInput transforms IPython-style `expr?` into `help(expr)`.
// Keywords that are not valid expressions (like `load`) are handled specially.
func preprocessREPLInput(code string) string {
	trimmed := strings.TrimSpace(code)
	if strings.HasSuffix(trimmed, "?") {
		expr := strings.TrimSpace(strings.TrimSuffix(trimmed, "?"))
		if expr == "load" {
			return `print("load(\"script.star\", \"name\") — import an exported name from an uploaded script")`
		}
		if expr != "" {
			return fmt.Sprintf("help(%s)", expr)
		}
	}
	return code
}

// constructBuiltIns creates the builtins dictionary for the REPL session
func (s *REPLSession) constructBuiltIns() starlark.StringDict {
	builtIns := make(starlark.StringDict)

	// noop param builtin for repl sessions to work with agent
	builtIns["param"] = MakeParamBuiltin()

	for _, module := range s.rt.builtinModules {
		maps.Copy(builtIns, module.values)
	}

	for name, module := range wfutil.Iterate(s.rt.namedModules) {
		builtIns[name] = starlarkstruct.FromStringDict(starlarkstruct.Default, module.values)
	}

	builtIns["print"] = starlark.NewBuiltin("print", s.print)
	builtIns["struct"] = starlark.NewBuiltin("struct", starlarkstruct.Make)
	builtIns["json"] = starlarkjson.Module
	builtIns["math"] = starlarkmath.Module
	builtIns["time"] = starlarktime.Module

	// Add Result type constructors
	builtIns["result"] = starlark.NewBuiltin("result", makeResult)
	builtIns["ok"] = starlark.NewBuiltin("ok", makeOk)
	builtIns["err"] = starlark.NewBuiltin("err", makeErr)

	// Add help() builtin for documentation
	builtIns["help"] = makeHelpBuiltin(s.rt)

	return builtIns
}

// Reset clears the session state, keeping only the builtin modules
func (s *REPLSession) Reset() {
	s.initialize()
}

// GetGlobalNames returns a list of all global names defined in the session
func (s *REPLSession) GetGlobalNames() []string {
	if !s.initialized {
		return nil
	}

	return workflow.DeterministicKeys(s.globals)
}

// GetCompletions returns the module list in JSON format for autocompletion.
// Only the builtins carry members; use GetModuleCompletions for the rest.
func (s *REPLSession) GetCompletions() (string, error) {
	if !s.initialized {
		s.initialize()
	}

	docs, err := JSONDocIndexGenerator()(s.rt, s.rt.StarModules())
	if err != nil {
		return "", fmt.Errorf("failed to generate module docs: %w", err)
	}
	return docs, nil
}

// moduleCompletionsPageBytes is half the Temporal query response limit, leaving
// room for the JSON string escaping applied to the response.
const moduleCompletionsPageBytes = 1_000_000

// GetModuleCompletions returns one page of a module's documentation in JSON
// format, starting at the item index cursor.
func (s *REPLSession) GetModuleCompletions(moduleName string, cursor int) (string, error) {
	if !s.initialized {
		s.initialize()
	}

	doc, err := JSONModuleDocPageGenerator(moduleName, cursor, moduleCompletionsPageBytes)(s.rt, s.rt.StarModules())
	if err != nil {
		return "", fmt.Errorf("failed to generate module doc: %w", err)
	}
	return doc, nil
}

// GetSessionVariables returns the current session's user-defined variables as JSON.
func (s *REPLSession) GetSessionVariables() (string, error) {
	if !s.initialized {
		s.initialize()
	}

	variables := make(map[string]interface{})

	initialBuiltins := s.constructBuiltIns()

	// Find variables that are in current globals but not in initial builtins
	for name, value := range s.globals {
		if _, wasBuiltin := initialBuiltins[name]; wasBuiltin {
			continue
		}

		// Skip built-in functions that might have been added during execution
		if value.Type() == "builtin_function_or_method" {
			continue
		}

		// Skip modules (they're structs with specific patterns)
		if _, isStruct := value.(*starlarkstruct.Struct); isStruct {
			continue
		}

		// This is a user-defined variable
		variables[name] = map[string]interface{}{
			"type":  value.Type(),
			"value": value.String(),
		}
	}

	jsonBytes, err := json.Marshal(variables)
	if err != nil {
		return "", fmt.Errorf("failed to marshal session variables: %w", err)
	}

	return string(jsonBytes), nil
}

// print writes to the output of the command that runs, also when the call is in a file that the REPL loaded.
func (s *REPLSession) print(_ *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
	var sb strings.Builder

	// Process positional arguments
	for i, arg := range args {
		if i > 0 {
			sb.WriteString(" ")
		}
		sb.WriteString(formatStarlarkValue(arg, 0)) // Use formatStarlarkValue, indent 0
	}

	// Process keyword arguments
	for i, kwarg := range kwargs {
		if i > 0 || len(args) > 0 {
			sb.WriteString(" ")
		}

		key := kwarg[0].String() // Keys are always strings
		val := kwarg[1]

		sb.WriteString(key)
		sb.WriteString("=")
		sb.WriteString(formatStarlarkValue(val, 0)) // Use formatStarlarkValue, indent 0
	}

	fmt.Fprintln(&s.output, sb.String())
	return starlark.None, nil
}

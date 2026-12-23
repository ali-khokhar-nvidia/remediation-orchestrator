// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/sourcegraph/conc/panics"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
	starlarkjson "github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/lib/json"
	starlarkmath "github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/lib/math"
	starlarktime "github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/lib/time"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlarkstruct"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/syntax"
)

// FunctionHook defines the signature for a hook executed before a Go function wrapped by MakeStarFn is called.
type FunctionHook func(
	funcName string, // The name the function is exposed as in Starlark
	thread *starlark.Thread, // The current Starlark thread
	args starlark.Tuple, // Positional arguments from Starlark
	kwargs []starlark.Tuple, // Keyword arguments from Starlark
	position string, // Position string from Starlark interpreter (filename:line:col)
) error

type FunctionReturnHook func(
	funcName string, // The name the function is exposed as in Starlark
	thread *starlark.Thread, // The current Starlark thread
	result starlark.Value, // The result of the function call (nil if error)
	err error, // The error returned by the function (nil if success)
)

var (
	temporalLocalKey             = "temporal-context"
	localStorageInWorkflowCtxKey = "workflow-context-local-storage"
	metadataValidationLocalKey   = "metadata-validation"
	loadingSessionKey            = "scriptrt.loadingSession"
	loggerKey                    = "scriptrt.logger"
)

const (
	MetricStarlarkFunctionCallsTotal   = "starlark_function_calls_total"
	MetricStarlarkFunctionCallsFailed  = "starlark_function_calls_failed"
	MetricOnFailureHandlerInvokedTotal = "maestro_on_failure_handler_invoked_total"
	metadataValidationMaxSteps         = 10_000_000
)

var fileOptions = &syntax.FileOptions{
	Set:       true,
	Recursion: true,
}

func TemporalWorkflowContextFromThread(t *starlark.Thread) (workflow.Context, bool) {
	wctx, ok := t.Local(temporalLocalKey).(workflow.Context)
	return wctx, ok
}

// GetThreadLocalStorageFromContext retrieves ThreadLocalStorage from a workflow.Context
func GetThreadLocalStorageFromContext(ctx workflow.Context) (*ThreadLocalStorage, bool) {
	localStorage, ok := ctx.Value(localStorageInWorkflowCtxKey).(*ThreadLocalStorage)
	return localStorage, ok
}

// WithThreadLocalStorageInContext stores ThreadLocalStorage in workflow.Context
func WithThreadLocalStorageInContext(ctx workflow.Context, localStorage *ThreadLocalStorage) workflow.Context {
	return workflow.WithValue(ctx, localStorageInWorkflowCtxKey, localStorage)
}

type Runtime struct {
	logger *slog.Logger

	moduleMu       sync.RWMutex
	namedModules   map[string]*loadedModule
	builtinModules []*loadedModule

	starTypes       map[string]*customStarType
	starTypesByName map[string]*customStarType
	mu              sync.RWMutex

	// programCache overrides sharedPrograms in tests that verify cache bounds
	// or isolation without mutating process-wide state.
	programCache *programCache
}

func (rt *Runtime) programs() *programCache {
	if rt.programCache != nil {
		return rt.programCache
	}
	return sharedPrograms
}

// Session is a runtime session for a script.
type Session struct {
	rt     *Runtime
	logger *slog.Logger

	script *Script

	depScriptLoader *dependencyScriptLoader

	execLock sync.Mutex

	initialized bool
	globals     starlark.StringDict

	wctx workflow.Context

	entrypoints map[string]*Entrypoint
	etLock      sync.RWMutex

	workflows map[string]*Workflow
	wfLock    sync.Mutex

	validation         bool
	metadataValidation bool
}

func NewRuntime(logger *slog.Logger) *Runtime {
	rt := &Runtime{
		logger:    logger,
		starTypes: make(map[string]*customStarType),
	}

	return rt
}

// NewRuntimeWithModules is only really used as a convenience method for testing.
// It panics when a module cannot be loaded.
func NewRuntimeWithModules(logger *slog.Logger, modules *Modules) *Runtime {
	rt := NewRuntime(logger)
	if err := rt.LoadModules(modules); err != nil {
		panic(err)
	}
	return rt
}

// LoadModules loads modules into the runtime. It overwrites any already loaded modules with the same names.
// Every script, REPL command and generated doc then uses the functions built here.
func (rt *Runtime) LoadModules(modules *Modules) error {
	// Functions name the types they take, so all types come first.
	rt.registerStarTypes(modules)

	builtins := make([]*loadedModule, 0, len(modules.builtinModules))
	for _, module := range modules.builtinModules {
		loaded, err := rt.loadModule("", module)
		if err != nil {
			return fmt.Errorf("failed to load builtin module %T: %w", module, err)
		}
		builtins = append(builtins, loaded)
	}
	named := make(map[string]*loadedModule, len(modules.namedModules))
	for name, module := range wfutil.Iterate(modules.namedModules) {
		loaded, err := rt.loadModule(name, module)
		if err != nil {
			return fmt.Errorf("failed to load module %s: %w", name, err)
		}
		named[name] = loaded
	}

	rt.moduleMu.Lock()
	defer rt.moduleMu.Unlock()
	if rt.namedModules == nil {
		rt.namedModules = make(map[string]*loadedModule)
	}
	maps.Copy(rt.namedModules, named)
	rt.builtinModules = append(rt.builtinModules, builtins...)
	return nil
}

// ModuleLoaded reports whether a named module is available for script runtime
// validation without constructing its Starlark values.
func (rt *Runtime) ModuleLoaded(moduleName string) bool {
	rt.moduleMu.RLock()
	defer rt.moduleMu.RUnlock()
	_, ok := rt.namedModules[moduleName]
	return ok
}

func (rt *Runtime) registerStarTypes(modules *Modules) {
	rt.registerStarType("", MakeStarType("File is a struct to pass file/blob like data around.", &File{}))
	rt.registerStarType("", MakeStarTypeWithName("A workflow object.", &Workflow{}, "workflows.Workflow"))

	for _, module := range modules.builtinModules {
		if hasStarTypes, ok := module.(HasStarTypes); ok {
			for _, starType := range hasStarTypes.StarTypes() {
				rt.registerStarType("", starType)
			}
		}
	}

	for moduleName, module := range modules.namedModules {
		if hasStarTypes, ok := module.(HasStarTypes); ok {
			for _, starType := range hasStarTypes.StarTypes() {
				rt.registerStarType(moduleName, starType)
			}
		}
	}
}

func (rt *Runtime) registerStarType(moduleName string, starType StarType) {
	star := starType.(*customStarType)
	registerDurableBaseType(star.reflectType)

	// The key of rt.starTypes map is a "specific" star type. Using the example of jirasm's Request,
	// we would have the following:
	// - The passed in `starType` has a star type string of "jirasm.Request".
	// - For each specific module (for example, "jirasm_cwdfw" and "jirasm_laz"), we add to the map:
	//   - "jirasm_cwdfw.Request" -> `starType`
	//   - "jirasm_laz.Request" -> `starType`
	//
	// This design allows the `rt.GetStarType` to work with either "jirasm.Request" or "jirasm_laz.Request"
	// passed in.

	// Preserve nested namespaces so sibling types with the same name do not collide.
	specificStarType := strings.SplitN(star.starType, ".", 2)[1]
	if moduleName != "" {
		specificStarType = moduleName + "." + specificStarType
	}

	rt.mu.Lock()
	defer rt.mu.Unlock()
	rt.starTypes[specificStarType] = star
	rt.starTypesByName = nil
}

func (rt *Runtime) StarModules() map[string]*StarModule {
	rt.moduleMu.RLock()
	defer rt.moduleMu.RUnlock()

	modules := make(map[string]*StarModule)

	// unified module for builtins
	modules[""] = &StarModule{
		Name:      "",
		Doc:       "Built-in functions available globally in all Starlark scripts",
		Functions: make(map[string]StarFn),
		Constants: make(map[string]StarValue),
		Types:     make(map[string]StarType),
	}

	for name, module := range wfutil.Iterate(rt.namedModules) {
		sd := module.starDict(nil, nil)

		modules[name] = &StarModule{
			Name:      name,
			Doc:       module.Doc(),
			Functions: sd.Functions(),
			Constants: sd.Constants(),
			Types:     make(map[string]StarType),
		}
	}

	for _, module := range rt.builtinModules {
		sd := module.starDict(nil, nil)

		for name, starFn := range wfutil.Iterate(sd.Functions()) {
			modules[""].Functions[name] = starFn
		}

		for name, starValue := range wfutil.Iterate(sd.Constants()) {
			modules[""].Constants[name] = starValue
		}
	}

	for starType, star := range wfutil.Iterate(rt.starTypes) {
		if !strings.Contains(starType, ".") {
			modules[""].Types[starType] = star
			continue
		}

		moduleName := strings.Split(starType, ".")[0]
		if module, ok := modules[moduleName]; ok {
			module.Types[starType] = star
		}
	}

	for name, mod := range wfutil.Iterate(coreBuiltinModuleDocs()) {
		modules[name] = mod
	}
	addDocOnlyBuiltins(modules[""])

	return modules
}

// CoreStarlarkBuiltins returns the core Starlark modules that should be available globally
func CoreStarlarkBuiltins() map[string]starlark.Value {
	return map[string]starlark.Value{
		"struct": starlark.NewBuiltin("struct", starlarkstruct.Make),
		"json":   starlarkjson.Module,
		"math":   starlarkmath.Module,
		"time":   starlarktime.Module,
	}
}

// addDocOnlyBuiltins registers documentation for builtins that are not backed by
// standard Go functions (param, result, ok, err). These builtins exist in the
// Starlark runtime but use raw starlark.Builtin instead of MakeStarFn, so they
// aren't automatically picked up by the doc generators.
func addDocOnlyBuiltins(builtinModule *StarModule) {
	builtinModule.Functions["param"] = &docStarFn{
		doc: "Retrieves a parameter value passed to an agent tool. Only available during agent tool execution context.",
		params: []ArgType{
			{Name: "module", Type: "string", Doc: "The module name to look up the parameter in"},
			{Name: "key", Type: "string", Doc: "The parameter key within the module"},
		},
		returns: []ArgType{
			{Name: "value", Type: "any", Doc: "The parameter value converted to a Starlark type"},
		},
	}

	builtinModule.Functions["help"] = &docStarFn{
		doc: "Shows documentation for modules and functions. Call with no arguments to list all modules, or pass a module/function to see its details.",
		params: []ArgType{
			{Name: "topic", Type: "module | function | string", Doc: "A module, function, or string name to get help for", Optional: true},
		},
		returns: []ArgType{
			{Name: "text", Type: "string", Doc: "Formatted help text"},
		},
	}

	builtinModule.Functions["struct"] = &docStarFn{
		doc: "Creates an immutable struct with the given keyword arguments as fields. Fields are accessible as attributes.",
		params: []ArgType{
			{Name: "kwargs", Type: "any", Doc: "Keyword arguments that become the struct's fields", Optional: true},
		},
		returns: []ArgType{
			{Name: "result", Type: "struct", Doc: "An immutable struct with the given fields"},
		},
	}

	builtinModule.Functions["result"] = &docStarFn{
		doc: "Creates a Result value with optional value and error fields.",
		params: []ArgType{
			{Name: "value", Type: "any", Doc: "The success value.", Optional: true},
			{Name: "error", Type: "any", Doc: "The error value.", Optional: true},
		},
		returns: []ArgType{
			{Name: "result", Type: "Result", Doc: "A Result value."},
		},
	}

	builtinModule.Functions["ok"] = &docStarFn{
		doc: "Creates a successful Result value.",
		params: []ArgType{
			{Name: "value", Type: "any", Doc: "The success value."},
		},
		returns: []ArgType{
			{Name: "result", Type: "Result", Doc: "A successful Result value."},
		},
	}

	builtinModule.Functions["err"] = &docStarFn{
		doc: "Creates an error Result value.",
		params: []ArgType{
			{Name: "error", Type: "any", Doc: "The error value."},
		},
		returns: []ArgType{
			{Name: "result", Type: "Result", Doc: "An error Result value."},
		},
	}

	builtinModule.Types["Result"] = MakeStarType("A value that represents either a successful value or an error value.", &Result{})
}

// parseScript parses a script and ensures it is valid.
func parseScript(script *Script) error {
	if _, err := fileOptions.Parse(script.Name, script.Contents, syntax.RetainComments); err != nil {
		var reportErr error
		var pErr syntax.Error
		if errors.As(err, &pErr) {
			splitScript := strings.Split(script.Contents, "\n")
			reportErr = fmt.Errorf("error parsing script on line %d : %q, %w", pErr.Pos.Line, splitScript[pErr.Pos.Line-1], pErr)
		} else {
			reportErr = fmt.Errorf("error parsing script: %w", err)
		}

		return reportErr
	}

	return nil
}

func (rt *Runtime) ValidateScript(contents string) error {
	script := &Script{
		ID:             uuid.New(),
		CreatedAt:      time.Now(),
		Name:           "validation.star",
		Contents:       contents,
		ContentsSHA256: ContentsToHash(contents),
	}

	if _, err := rt.LoadScript(script, WithValidationSession()); err != nil {
		return fmt.Errorf("failed to load script: %w", err)
	}

	return nil
}

type SessionOption func(*Session)

func WithWorkflowContext(ctx workflow.Context) SessionOption {
	return func(s *Session) {
		s.wctx = ctx
	}
}

// ScriptSource resolves a Starlark load() script name (from load("...")) to a script.
// This must NOT be used from within Temporal workflow code; use WithDependencyScripts instead.
type ScriptSource func(ctx context.Context, scriptName string) (*Script, error)

func WithScriptSource(source ScriptSource) SessionOption {
	return func(s *Session) {
		if s.depScriptLoader == nil {
			s.depScriptLoader = newDependencyScriptLoader()
		}
		s.depScriptLoader.source = source
	}
}

// WithDependencyScripts provides an in-memory map of load() module name -> Script used to satisfy load().
func WithDependencyScripts(scripts map[string]*Script) SessionOption {
	return func(s *Session) {
		if s.depScriptLoader == nil {
			s.depScriptLoader = newDependencyScriptLoader()
		}
		s.depScriptLoader.dependencyScripts = scripts
	}
}

func WithValidationSession() SessionOption {
	return func(s *Session) {
		s.validation = true
	}
}

// WithMetadataValidationSession prevents unapproved Go bindings from running while collecting metadata.
func WithMetadataValidationSession() SessionOption {
	return func(s *Session) {
		s.validation = true
		s.metadataValidation = true
	}
}

// LoadScript creates a new runtime session for a script and loads its globals.
func (rt *Runtime) LoadScript(script *Script, opts ...SessionOption) (*Session, error) {
	if !rt.programs().hasKey(script.Name, script.Contents) {
		if err := parseScript(script); err != nil {
			return nil, fmt.Errorf("error loading script: %w", err)
		}
	}

	s := &Session{
		rt:              rt,
		script:          script,
		entrypoints:     make(map[string]*Entrypoint),
		workflows:       make(map[string]*Workflow),
		depScriptLoader: newDependencyScriptLoader(),
	}

	for _, opt := range opts {
		opt(s)
	}

	if s.InWorkflow() {
		s.logger = slog.New(NewWorkflowSlogHandler(workflow.GetLogger(s.wctx), "script_name", s.script.Name))
	} else {
		s.logger = rt.logger.With("script_name", s.script.Name)
	}

	if err := s.executeGlobal(); err != nil {
		return nil, fmt.Errorf("error executing script: %w", err)
	}

	return s, nil
}

func (s *Session) Runtime() *Runtime {
	return s.rt
}

func (s *Session) Logger() *slog.Logger {
	return s.logger
}

func (s *Session) InWorkflow() bool {
	return s.wctx != nil
}

func (s *Session) IsValidationSession() bool {
	return s.validation
}

func (s *Session) GetScript() *Script {
	return s.script
}

// DependencyScriptsList returns the load() dependency script set as a deterministic list.
// This is primarily useful inside Temporal workflows, where load() must be satisfied
// by pre-resolved scripts. The returned slice is ordered by script name.
func (s *Session) DependencyScriptsList() []*Script {
	if s == nil || s.depScriptLoader == nil {
		return nil
	}

	deps := s.depScriptLoader.dependencyScripts

	if deps == nil {
		return nil
	}

	out := make([]*Script, 0, len(deps))
	for _, sc := range wfutil.Iterate(deps) {
		if sc != nil {
			out = append(out, sc)
		}
	}
	return out
}

func (s *Session) executeGlobal() error {
	var err error
	var globals starlark.StringDict

	defer func() {
		if s.wctx == nil || !temporal.IsCanceledError(s.wctx.Err()) {
			return
		}
		s.cleanupAndError(err)
	}()

	recovered := panics.Try(func() {
		var builtIns starlark.StringDict
		builtIns, err = s.constructBuiltIns()
		if err != nil {
			err = fmt.Errorf("error loading builtins: %w", err)
			return
		}

		admit := !s.validation
		var prog *starlark.Program
		prog, err = s.rt.programs().getOrCompile(s.script.Name, s.script.Contents, builtIns, admit)
		if err != nil {
			err = fmt.Errorf("couldn't exec file: %w", err)
			return
		}

		thread := s.getThread()
		defer setLoadingSession(thread, s)()
		globals, err = prog.Init(thread, builtIns)
		//workflowcheck:ignore freezing Starlark globals iterates a map in order-independent fashion, matching starlark.ExecFileOptions
		globals.Freeze()
		if err != nil {
			err = fmt.Errorf("couldn't exec file: %w", err)
			return
		}
	})
	if recovered.AsError() != nil {
		return s.cleanupAndError(fmt.Errorf("panic in scriptrt ExecuteGlobal: %w", recovered.AsError()))
	}

	if err = s.cleanupAndError(err); err != nil {
		return err
	}

	s.initialized = true
	s.globals = globals

	return nil
}

func (s *Session) constructBuiltIns() (starlark.StringDict, error) {
	builtIns := make(starlark.StringDict)

	s.rt.moduleMu.RLock()
	defer s.rt.moduleMu.RUnlock()

	for _, module := range s.rt.builtinModules {
		values, err := module.starValues(s.rt, s, s.logger)
		if err != nil {
			return nil, err
		}
		maps.Copy(builtIns, values)
	}

	for moduleName, module := range wfutil.Iterate(s.rt.namedModules) {
		values, err := module.starValues(s.rt, s, s.logger)
		if err != nil {
			return nil, err
		}
		builtIns[moduleName] = starlarkstruct.FromStringDict(starlarkstruct.Default, values)
	}

	// Load core Starlark builtins using deterministic iteration
	for name, module := range wfutil.Iterate(CoreStarlarkBuiltins()) {
		builtIns[name] = module
	}

	// Add Result type constructors
	builtIns["result"] = starlark.NewBuiltin("result", makeResult)
	builtIns["ok"] = starlark.NewBuiltin("ok", makeOk)
	builtIns["err"] = starlark.NewBuiltin("err", makeErr)

	// Add param builtin for passing parameters to functions used in agent workflows
	builtIns["param"] = MakeParamBuiltin()

	return builtIns, nil
}

func (s *Session) Execute(fn starlark.Value, args *Args, threadModifiers ...ThreadModifier) (*ExecuteHandle, error) {
	if !s.initialized {
		return nil, fmt.Errorf("(*Runtime).ExecuteGlobal() must be called prior to Execute")
	}

	s.execLock.Lock()
	defer s.execLock.Unlock()

	var err error
	var res starlark.Value

	defer func() {
		if s.wctx == nil || !temporal.IsCanceledError(s.wctx.Err()) {
			return
		}
		s.cleanupAndError(err)
	}()

	recovered := panics.Try(func() {
		var starArgs starlark.Tuple
		var starKwargs []starlark.Tuple
		starArgs, starKwargs, err = args.ToStarlarkTuple(s.rt)
		if err != nil {
			err = fmt.Errorf("runtime: failed to convert args for function %q: %w", fn.String(), err)
			return
		}

		t := s.getThread()
		for _, threadModifier := range threadModifiers {
			threadModifier(t)
		}

		res, err = starlark.Call(t, fn, starArgs, starKwargs)
		if err != nil {
			if evalErr, ok := err.(*starlark.EvalError); ok {
				// Access the error message and stack trace
				errorMessage := evalErr.Error()
				stackTrace := evalErr.Backtrace()

				s.logger.Error("error in script", "error", errorMessage, "stack_trace", stackTrace)
				err = fmt.Errorf("runtime: failed to call function %q %q: %w", fn.String(), errorMessage, err)
			} else {
				err = fmt.Errorf("runtime: failed to call function %q: %w", fn.String(), err)
			}
			return
		}
	})
	if recovered.AsError() != nil {
		return nil, s.cleanupAndError(fmt.Errorf("panic in scriptrt Execute: %w", recovered.AsError()))
	}

	if err = s.cleanupAndError(err); err != nil {
		return nil, err
	}

	return &ExecuteHandle{
		res: res,
	}, nil
}

// ParseArgTypes parses the argument types from the script for the given function.
func (s *Session) ParseArgTypes(functionName string) (ArgTypes, error) {
	if !s.initialized {
		return ArgTypes{}, fmt.Errorf("(*Runtime).ExecuteGlobal() must be called prior to ParseArgTypes")
	}

	// Check if the function exists in the global scope
	fnVal, exists := s.globals[functionName]
	if !exists {
		return ArgTypes{}, fmt.Errorf("function %s not found in script", functionName)
	}

	// Check if the value is indeed a function
	fn, ok := fnVal.(*starlark.Function)
	if !ok {
		return ArgTypes{}, fmt.Errorf("%s is not a function", functionName)
	}

	// Parse the docstring to create ArgTypes
	argTypes, err := NewArgTypes(s.rt, fn)
	if err != nil {
		return ArgTypes{}, fmt.Errorf("failed to create ArgTypes: %w", err)
	}

	return argTypes, nil
}

// GetGlobal is helpful for testing and debugging of *Session.
func (s *Session) GetGlobal(key string) (starlark.Value, error) {
	if !s.initialized {
		return nil, errors.New("runtime not initialized, call ExecuteGlobal() first")
	}

	return s.globals[key], nil
}

func (s *Session) GetWorkflow(name string) (*Workflow, error) {
	wf, ok := s.workflows[name]
	if !ok {
		return nil, fmt.Errorf("workflow %s not found", name)
	}

	return wf, nil
}

func (s *Session) RegisterWorkflow(
	fn *starlark.Function,
	idFn *starlark.Function,
	onErrorFn *starlark.Function,
	onCancelFn *starlark.Function,
	queryFn *starlark.Function,
	maxConcurrency int,
	cbConfig *CircuitBreaker,
) (*Workflow, error) {
	s.wfLock.Lock()
	defer s.wfLock.Unlock()

	if _, ok := s.workflows[fn.Name()]; ok {
		return nil, fmt.Errorf("workflow %s already registered", fn.Name())
	}

	wf := &Workflow{
		Name:           fn.Name(),
		Script:         s.script.Name,
		MainFn:         fn,
		IDFn:           idFn,
		OnErrorFn:      onErrorFn,
		OnCancelFn:     onCancelFn,
		QueryFn:        queryFn,
		MaxConcurrency: maxConcurrency,
		CircuitBreaker: cbConfig,
	}

	s.workflows[wf.Name] = wf
	return wf, nil
}

func (s *Session) GetEntrypoints() ([]*Entrypoint, error) {
	s.etLock.RLock()
	defer s.etLock.RUnlock()

	entrypoints := make([]*Entrypoint, 0)
	for _, e := range s.entrypoints {
		entrypoints = append(entrypoints, e)
	}

	return entrypoints, nil
}

func entrypointKey(et EntrypointType, name string) string {
	return fmt.Sprintf("%s_%s", et, name)
}

func (s *Session) GetEntrypoint(et EntrypointType, name string) (*Entrypoint, error) {
	s.etLock.RLock()
	defer s.etLock.RUnlock()

	id := entrypointKey(et, name)
	e, ok := s.entrypoints[id]
	if !ok {
		return nil, fmt.Errorf("entrypoint %s not found", name)
	}

	return e, nil
}

func (s *Session) RegisterEntrypoint(wf *Workflow, name string, et EntrypointType, args map[string]any, opts map[string]any) (*Entrypoint, error) {
	s.etLock.Lock()
	defer s.etLock.Unlock()

	argTypes, err := NewArgTypes(s.rt, wf.MainFn)
	if err != nil {
		return nil, fmt.Errorf("failed to create arg types: %w", err)
	}

	if opts == nil {
		opts = make(map[string]any)
	}

	e := &Entrypoint{
		name:         name,
		et:           et,
		workflowName: wf.MainFn.Name(),
		workflow:     wf,
		baseArgs:     args,
		argTypes:     &argTypes,
		scriptID:     s.script.ID,
		scriptName:   s.script.Name,
		opts:         opts,
	}

	// temporary ID to make sure entrypoints are unique for the same type within a script
	id := entrypointKey(et, name)

	if _, ok := s.entrypoints[id]; ok {
		return nil, fmt.Errorf("entrypoint %s already registered", id)
	}

	s.entrypoints[id] = e
	return e, nil
}

func (s *Session) removeDeclarations(workflows []*Workflow, entrypoints []*Entrypoint) {
	s.wfLock.Lock()
	defer s.wfLock.Unlock()
	for _, wf := range workflows {
		delete(s.workflows, wf.Name)
	}

	s.etLock.Lock()
	defer s.etLock.Unlock()
	for _, e := range entrypoints {
		delete(s.entrypoints, entrypointKey(e.et, e.name))
	}
}

func (s *Session) getThread() *starlark.Thread {
	printFn := func(thread *starlark.Thread, msg string) {
		s.logger.Info(msg, slog.String("script_filename", s.script.Name))
	}
	if s.validation {
		printFn = func(*starlark.Thread, string) {}
	}

	t := &starlark.Thread{
		Print: printFn,
		Load: func(thread *starlark.Thread, scriptName string) (starlark.StringDict, error) {
			if s.depScriptLoader == nil {
				return nil, errors.New("load() is not configured for this session")
			}
			return s.depScriptLoader.Load(s, thread, scriptName)
		},
	}
	if s.validation {
		t.SetLocal(loggerKey, scriptLogger{Logger: slog.New(slog.DiscardHandler), script: s.script.Name})
	} else {
		t.SetLocal(loggerKey, scriptLogger{Logger: s.logger, script: s.script.Name})
	}
	if s.metadataValidation {
		t.SetMaxExecutionSteps(metadataValidationMaxSteps)
		t.OnMaxSteps = func(thread *starlark.Thread) {
			// Bound the diagnostic so runaway recursion cannot flood the API response.
			const maxCallFrames = 10
			depth := thread.CallStackDepth()
			stack := make(starlark.CallStack, min(depth, maxCallFrames))
			for i := range stack {
				stack[len(stack)-1-i] = thread.CallFrame(i)
			}
			frame := stack.At(0)
			message := fmt.Sprintf(
				"metadata validation exceeded the %d-step limit while executing %q at %s. Check for heavy initialization, large loops, or excessive recursion.\n",
				metadataValidationMaxSteps, frame.Name, frame.Pos,
			)
			if depth > len(stack) {
				message += "Earlier call frames omitted.\n"
			}
			thread.Cancel(message + stack.String())
		}
		t.SetLocal(metadataValidationLocalKey, true)
	}
	return t
}

func isMetadataValidationThread(thread *starlark.Thread) bool {
	metadataValidation, _ := thread.Local(metadataValidationLocalKey).(bool)
	return metadataValidation
}

func (s *Session) Script() *Script {
	return s.script
}

func ExecuteFn(wctx workflow.Context, rt *Runtime, fn *starlark.Function, argsMap map[string]any) (*ExecuteHandle, error) {
	return executeFn(workflow.GetLogger(wctx), workflow.GetMetricsHandler(wctx), rt, fn, argsMap, WithTemporalThreadModifier(wctx))
}

// ExecuteFnInActivity calls fn from an activity. fn keeps the globals of the
// session that loaded it, so its script is not loaded again. threadModifiers
// apply after the activity's own, so a caller can opt into thread behaviour
// such as cancellation without changing it for every caller
func ExecuteFnInActivity(ctx context.Context, rt *Runtime, fn *starlark.Function, argsMap map[string]any, threadModifiers ...ThreadModifier) (*ExecuteHandle, error) {
	logger := activity.GetLogger(ctx)
	base := activityThreadModifier(logger, fn)
	return executeFn(logger, activity.GetMetricsHandler(ctx), rt, fn, argsMap, func(t *starlark.Thread) {
		base(t)
		for _, modify := range threadModifiers {
			modify(t)
		}
	})
}

func activityThreadModifier(logger log.Logger, fn *starlark.Function) ThreadModifier {
	return func(t *starlark.Thread) {
		t.Print = func(_ *starlark.Thread, msg string) {
			logger.Info(msg, "script_filename", fn.Position().Filename())
		}
	}
}

func executeFn(logger log.Logger, mh client.MetricsHandler, rt *Runtime, fn *starlark.Function, argsMap map[string]any, threadModifier ThreadModifier) (*ExecuteHandle, error) {
	fnArgs, err := NewArgsFromMap(rt, fn, argsMap)
	if err != nil {
		return nil, fmt.Errorf("failed to create fn args: %w", err)
	}
	var argsJSON []byte
	if argsJSON, err = json.Marshal(fnArgs); err != nil {
		return nil, fmt.Errorf("failed to marshal args: %w", err)
	}
	var args *Args
	if err = json.Unmarshal(argsJSON, &args); err != nil {
		return nil, fmt.Errorf("failed to unmarshal args: %w", err)
	}

	return callFn(logger, mh, rt, fn, args, threadModifier)
}

func callFn(logger log.Logger, mh client.MetricsHandler, rt *Runtime, fn *starlark.Function, args *Args, threadModifier ThreadModifier) (*ExecuteHandle, error) {
	fnMetrics := mh.WithTags(map[string]string{"function": fn.Name()})

	var err error
	var res starlark.Value

	recovered := panics.Try(func() {
		var starArgs starlark.Tuple
		var starKwargs []starlark.Tuple
		starArgs, starKwargs, err = args.ToStarlarkTuple(rt)
		if err != nil {
			err = fmt.Errorf("runtime: failed to convert args for function %q: %w", fn.String(), err)
			return
		}
		fnMetrics.Counter(MetricStarlarkFunctionCallsTotal).Inc(1)

		t := &starlark.Thread{}
		setScriptLogger(t, logger, fn.Position().Filename())
		threadModifier(t)

		res, err = starlark.Call(t, fn, starArgs, starKwargs)
		if err != nil {
			// Record failures for this Starlark function call
			fnMetrics.Counter(MetricStarlarkFunctionCallsFailed).Inc(1)
			if evalErr, ok := err.(*starlark.EvalError); ok {
				// Access the error message and stack trace
				errorMessage := evalErr.Error()
				stackTrace := evalErr.Backtrace()

				logger.Error("error executing function", "error", errorMessage, "stack_trace", stackTrace)
				err = fmt.Errorf("runtime: failed to call function %q %q: %w", fn.String(), errorMessage, err)
			} else {
				err = fmt.Errorf("runtime: failed to call function %q: %w", fn.String(), err)
			}
			return
		}
	})
	if recovered.AsError() != nil {
		// Record failures for panics during Starlark function execution
		fnMetrics.Counter(MetricStarlarkFunctionCallsFailed).Inc(1)
		return nil, fmt.Errorf("panic in scriptrt ExecuteFn: %w", recovered.AsError())
	}

	if err != nil {
		return nil, err
	}

	return &ExecuteHandle{
		res: res,
	}, nil
}

// scriptLogger is the logger of the script that a thread runs.
type scriptLogger struct {
	*slog.Logger
	script string
}

// forCall returns the logger for the function that thread is calling. When the call
// is written in a helper file, the logger names that file too.
func (l scriptLogger) forCall(thread *starlark.Thread) *slog.Logger {
	for depth := 1; depth < thread.CallStackDepth(); depth++ {
		// A builtin such as sorted can make the call. Look for the script's code behind it.
		caller := thread.CallFrame(depth).Pos.Filename()
		if caller == "<builtin>" {
			continue
		}
		if caller != l.script {
			return l.With("loaded_script", caller)
		}
		break
	}
	return l.Logger
}

// setScriptLogger sets the logger that ScriptRT supplies to the functions called
// on t. Outside a Session, which has its own, it is the logger of the workflow or
// activity that runs the script's function.
func setScriptLogger(t *starlark.Thread, logger log.Logger, script string) {
	t.SetLocal(loggerKey, scriptLogger{Logger: slog.New(NewWorkflowSlogHandler(logger, "script_name", script)), script: script})
}

type sessionCleaner interface {
	CleanupWorkflow(ctx workflow.Context) error
}

func (s *Session) cleanupAndError(inErr error) error {
	if s.wctx == nil {
		// no workflow context, bail out early.
		return inErr
	}
	ctx := s.wctx
	if temporal.IsCanceledError(ctx.Err()) {
		ctx, _ = workflow.NewDisconnectedContext(ctx)
	}
	cleanup := func(cleaner sessionCleaner) error {
		var err error
		recovered := panics.Try(func() {
			err = cleaner.CleanupWorkflow(ctx)
		})
		if recovered.AsError() != nil {
			return recovered.AsError()
		}
		return err
	}

	s.rt.moduleMu.RLock()
	defer s.rt.moduleMu.RUnlock()

	errlist := []error{inErr}
	for _, m := range s.rt.builtinModules {
		if cleaner, ok := m.Module.(sessionCleaner); ok {
			if err := cleanup(cleaner); err != nil {
				errlist = append(errlist, err)
			}
		}
	}
	for _, module := range wfutil.Iterate(s.rt.namedModules) {
		if cleaner, ok := module.Module.(sessionCleaner); ok {
			if err := cleanup(cleaner); err != nil {
				errlist = append(errlist, err)
			}
		}
	}
	return errors.Join(errlist...)
}

type ExecuteHandle struct {
	res starlark.Value
}

func (eh *ExecuteHandle) Get(a any) error {
	// Ensure the argument is a pointer to a string
	strPtr, ok := a.(*string)
	if !ok {
		return fmt.Errorf("Get() argument must be a pointer to a string")
	}

	goValue, err := FromStarValue(eh.res)
	if err != nil {
		return fmt.Errorf("failed to convert starlark value to go value: %w", err)
	}

	str, ok := goValue.(string)
	if !ok {
		return fmt.Errorf("starlark return value must be a string")
	}

	*strPtr = str
	return nil
}

func (eh *ExecuteHandle) Value() interface{} {
	goValue, err := FromStarValue(eh.res)
	if err != nil {
		panic(fmt.Errorf("failed to convert starlark value to go value: %w", err))
	}
	return goValue
}

type ThreadModifier func(t *starlark.Thread)

// WithFunctionHooks adds one or more hooks to the Starlark thread. Hooks execute in
// the order they are provided and run before each Starlark function invocation.
func WithFunctionHooks(hooks ...FunctionHook) ThreadModifier {
	return func(t *starlark.Thread) {
		for _, hook := range hooks {
			if hook == nil {
				continue
			}
			t.FunctionHooks = append(t.FunctionHooks, hook)
		}
	}
}

// WithFunctionReturnHooks adds one or more post-call hooks to the Starlark thread.
// Hooks execute in the order they are provided after each function returns.
func WithFunctionReturnHooks(hooks ...FunctionReturnHook) ThreadModifier {
	return func(t *starlark.Thread) {
		for _, hook := range hooks {
			if hook == nil {
				continue
			}
			t.FunctionReturnHooks = append(t.FunctionReturnHooks, hook)
		}
	}
}

func WithTemporalThreadModifier(ctx workflow.Context) ThreadModifier {
	return func(t *starlark.Thread) {
		t.SetLocal(temporalLocalKey, ctx)
		t.Name = fmt.Sprintf("run workflow - %s", workflow.GetInfo(ctx).WorkflowExecution.ID)
		starlarktime.SetNow(t, func() (time.Time, error) {
			return workflow.Now(ctx), nil
		})
	}
}

type ThreadLocalStorage struct {
	ClusterID    string
	DatacenterID string

	// the script version and workflow function this run executes; zero
	// outside a script workflow, such as in the REPL or an agent
	running RunningWorkflow

	vals                map[string]starlark.Value
	globals             starlark.StringDict
	featureFlags        map[string]bool
	workflowLockedFlags map[string]struct{} // flags locked to this workflow; batch signals skip locked flags
	anyVals             map[string]any      // arbitrary Go values for module-specific data

	functionSources map[string]string
}

func (t *ThreadLocalStorage) Get(key string) starlark.Value {
	return t.vals[key]
}

func (t *ThreadLocalStorage) Set(key string, val starlark.Value) {
	t.vals[key] = val
}

func (t *ThreadLocalStorage) GetGlobal(key string) starlark.Value {
	return t.globals[key]
}

func (t *ThreadLocalStorage) SetGlobal(key string, val starlark.Value) starlark.Value {
	t.globals[key] = val
	return val
}

func (t *ThreadLocalStorage) UnsetGlobal(key string) {
	delete(t.globals, key)
}

func (t *ThreadLocalStorage) GetFlag(key string) bool {
	return t.featureFlags[key]
}

func (t *ThreadLocalStorage) GetFlags() map[string]bool {
	out := make(map[string]bool, len(t.featureFlags))
	for _, k := range workflow.DeterministicKeys(t.featureFlags) {
		out[k] = t.featureFlags[k]
	}
	return out
}

func (t *ThreadLocalStorage) SetFlag(key string, val bool) {
	t.featureFlags[key] = val
}

// LockFlagForWorkflow locks a flag so that incoming batch signals cannot overwrite its value.
func (t *ThreadLocalStorage) LockFlagForWorkflow(key string) {
	t.workflowLockedFlags[key] = struct{}{}
}

// UnlockFlagForWorkflow unlocks a flag so that incoming batch signals can update its value again.
func (t *ThreadLocalStorage) UnlockFlagForWorkflow(key string) {
	delete(t.workflowLockedFlags, key)
}

// UnlockAllFlagsForWorkflow unlocks all flags so that incoming batch signals can update them again.
func (t *ThreadLocalStorage) UnlockAllFlagsForWorkflow() {
	t.workflowLockedFlags = make(map[string]struct{})
}

// IsFlagLockedForWorkflow reports whether a flag is locked for this workflow.
func (t *ThreadLocalStorage) IsFlagLockedForWorkflow(key string) bool {
	_, ok := t.workflowLockedFlags[key]
	return ok
}

func (t *ThreadLocalStorage) GetAny(key string) any {
	return t.anyVals[key]
}

func (t *ThreadLocalStorage) SetAny(key string, val any) {
	t.anyVals[key] = val
}

// RunningWorkflow is the script version and workflow function a script
// workflow run executes
type RunningWorkflow struct {
	ScriptID   uuid.UUID
	ScriptName string
	Workflow   string
}

// SetRunningWorkflow records the script version and workflow function this run executes
func (t *ThreadLocalStorage) SetRunningWorkflow(running RunningWorkflow) {
	t.running = running
}

// RunningWorkflow reports the script version and workflow function this run
// executes, and whether a script workflow recorded all of them
func (t *ThreadLocalStorage) RunningWorkflow() (RunningWorkflow, bool) {
	return t.running, t.running.ScriptID != uuid.Nil && t.running.ScriptName != "" && t.running.Workflow != ""
}

// GetFunctionSources returns all cached function definitions
func (t *ThreadLocalStorage) GetFunctionSources() map[string]string {
	return t.functionSources
}

// SetFunctionSource stores a function definition
func (t *ThreadLocalStorage) SetFunctionSource(name, source string) {
	t.functionSources[name] = source
}

// HasFunctionSources checks if any functions are cached
func (t *ThreadLocalStorage) HasFunctionSources() bool {
	return len(t.functionSources) > 0
}

func NewThreadLocalStorage(clusterID, datacenterID string) *ThreadLocalStorage {
	return &ThreadLocalStorage{
		ClusterID:           clusterID,
		DatacenterID:        datacenterID,
		vals:                make(map[string]starlark.Value),
		globals:             make(starlark.StringDict),
		featureFlags:        make(map[string]bool),
		workflowLockedFlags: make(map[string]struct{}),
		anyVals:             make(map[string]any),
		functionSources:     make(map[string]string),
	}
}

// ClusterID returns the cluster ID for the current thread
func ClusterID(t *starlark.Thread) string {
	vals, ok := GetThreadLocalStorage(t)
	if !ok || vals.ClusterID == "" {
		return ""
	}
	return vals.ClusterID
}

// DatacenterID returns the datacenter ID for the current thread
func DatacenterID(t *starlark.Thread) string {
	vals, ok := GetThreadLocalStorage(t)
	if !ok || vals.DatacenterID == "" {
		return ""
	}
	return vals.DatacenterID
}

func GetThreadLocalStorage(t *starlark.Thread) (*ThreadLocalStorage, bool) {
	ctx, ok := TemporalWorkflowContextFromThread(t)
	if !ok {
		return nil, false
	}

	return GetThreadLocalStorageFromContext(ctx)
}

// MakeParamBuiltin creates a stub param() builtin for parsing compatibility.
// This allows scripts using param() to parse without errors.
// The actual implementation is provided by the agent module at execution time.
func MakeParamBuiltin() *starlark.Builtin {
	return starlark.NewBuiltin("param", func(thread *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		return nil, fmt.Errorf("param() is only available in agent tool execution context")
	})
}

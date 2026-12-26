// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"encoding/json"
	"fmt"
	"iter"
	"log/slog"
	"reflect"
	"runtime"
	"strings"
	"sync"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type StarDict map[string]StarValue

func (d StarDict) Functions() map[string]StarFn {
	functions := make(map[string]StarFn)
	for name, value := range wfutil.Iterate(d) {
		if fn, ok := value.(StarFn); ok {
			functions[name] = fn
		}
	}
	return functions
}

func (d StarDict) Constants() map[string]StarValue {
	values := make(map[string]StarValue)
	for name, value := range wfutil.Iterate(d) {
		if _, ok := value.(StarFn); !ok {
			values[name] = value
		}
	}
	return values
}

// StarValue is a wrapped Starlark value interface that is used to
// generate both the API documentation and the Starlark values at
// runtime. Use MakeStarFn() and MakeStarValue() to generate
// StarValue implementations.
type StarValue interface {
	// StarType returns the Starlark type name.
	StarType(rt *Runtime) (string, error)

	// ReflectType returns the Go reflection type.
	ReflectType() reflect.Type

	// Doc returns the docstring for this Starlark value.
	Doc() string

	// ToStarValue returns the Starlark value.
	ToStarValue(rt *Runtime, name string) (starlark.Value, error)

	json.Marshaler
}

// HasAttrs is the interface that modules must implement for custom
// Starlark struct types.
type HasAttrs interface {
	Attrs() StarDict
}

type StarType interface {
	StarValue
	HasAttrs
}

type StarFn interface {
	StarValue
	Params(rt *Runtime) ([]ArgType, error)
	Returns(rt *Runtime) ([]ArgType, error)
}

type StarModule struct {
	Name      string
	Doc       string
	Functions map[string]StarFn
	Constants map[string]StarValue
	Types     map[string]StarType
}

// SourceLocation represents a source code location for IDE/LSP integration.
type SourceLocation struct {
	File string `json:"file"`
	Line int    `json:"line"`
}

// HasSourceLocation is an optional interface that StarValue implementations
// can implement to provide source location metadata.
type HasSourceLocation interface {
	SourceLocation() SourceLocation
}

// Param describes a function parameter.
type Param struct {
	Name     string
	Doc      string
	Optional bool
	Default  any
	// Deprecated supports only cluster_id to preserve legacy calls during its removal.
	Deprecated bool
	// ClusterIDFilter names an optional cluster_id filter in the warning that ScriptRT
	// writes when a script sets it, until such filters are removed.
	ClusterIDFilter string
}

// Return describes a function return type.
type Return struct {
	Name string
	Doc  string
}

type starFn struct {
	doc                     string
	params                  []Param
	returns                 []Return
	gofn                    reflect.Value
	inputs                  starFnInputs
	allowedDuringValidation bool
}

// StarFnOption configures a Starlark function binding.
type StarFnOption func(*starFn)

// AllowDuringValidation marks a binding as safe while collecting script metadata.
func AllowDuringValidation() StarFnOption {
	return func(fn *starFn) {
		fn.allowedDuringValidation = true
	}
}

// AllowOutsideWorkflow lets a function that lists workflow.Context also run where there is
// none, such as in an activity. The function gets a nil context there and has to check for it.
//
// A script never has a workflow.Context while it loads, even when it loads inside a workflow.
// What the function reads then is not recorded, and a replay reads it again. The configuration
// of the default tenant can be a newer one by then. That of any other tenant is recorded.
//
// To run while a script is only validated, the function needs AllowDuringValidation too.
func AllowOutsideWorkflow() StarFnOption {
	return func(fn *starFn) {
		fn.inputs.workflowOptional = true
	}
}

func (s *starFn) SourceLocation() SourceLocation {
	pc := s.gofn.Pointer()
	fn := runtime.FuncForPC(pc)
	if fn == nil {
		return SourceLocation{}
	}
	file, line := fn.FileLine(pc)
	return SourceLocation{File: file, Line: line}
}

func (s *starFn) StarType(rt *Runtime) (string, error) {
	return "function", nil
}

func (s *starFn) ReflectType() reflect.Type {
	return s.gofn.Type()
}

func (s *starFn) Doc() string {
	return s.doc
}

// starFnInputs separates the parameters supplied by ScriptRT from those
// supplied by the script. Only the latter have Starlark names and defaults.
type starFnInputs struct {
	workflow bool
	// workflowOptional hands over a nil context instead of refusing the call.
	workflowOptional bool
	thread           bool
	declarer         bool
	logger           bool
	explicit         []reflect.Type
}

func parseStarFnInputs(fn reflect.Type) starFnInputs {
	var inputs starFnInputs
	i := 0
	if i < fn.NumIn() && fn.In(i) == reflect.TypeFor[workflow.Context]() {
		inputs.workflow = true
		i++
	}
	if i < fn.NumIn() && fn.In(i) == reflect.TypeFor[*starlark.Thread]() {
		inputs.thread = true
		i++
	}
	if i < fn.NumIn() && fn.In(i) == reflect.TypeFor[*Declarer]() {
		inputs.declarer = true
		i++
	}
	if i < fn.NumIn() && fn.In(i) == reflect.TypeFor[*slog.Logger]() {
		inputs.logger = true
		i++
	}
	inputs.explicit = make([]reflect.Type, fn.NumIn()-i)
	for j := range inputs.explicit {
		inputs.explicit[j] = fn.In(i + j)
	}
	return inputs
}

func (s *starFn) Params(rt *Runtime) ([]ArgType, error) {
	if s.gofn.IsNil() || s.gofn.Type().IsVariadic() {
		return nil, fmt.Errorf("expected a non-nil, non-variadic Go function")
	}

	if s.inputs.workflowOptional && (!s.inputs.workflow || s.inputs.declarer) {
		return nil, fmt.Errorf("AllowOutsideWorkflow is for a function that lists workflow.Context and no *Declarer")
	}

	nDeprecated := 0
	names := make(map[string]bool, len(s.params))
	for _, p := range s.params {
		if names[p.Name] {
			return nil, fmt.Errorf("duplicate parameter name %q", p.Name)
		}
		names[p.Name] = true
		if p.Deprecated {
			nDeprecated++
		}
	}

	// Keep one compatibility parameter so callers only need to distinguish the
	// original signature from one shortened signature.
	if nDeprecated > 1 {
		return nil, fmt.Errorf("at most one Deprecated param is allowed, got %d", nDeprecated)
	}

	if len(s.params)-nDeprecated != len(s.inputs.explicit) {
		return nil, fmt.Errorf("expected %d non-deprecated params, got %d", len(s.inputs.explicit), len(s.params)-nDeprecated)
	}

	paramTypes := make([]ArgType, 0, len(s.params))
	seenOptional := false
	goIndex := 0
	for _, param := range s.params {
		if param.Doc == "" {
			return nil, fmt.Errorf("param %s must have a doc string", param.Name)
		}
		if param.Deprecated {
			if param.Optional {
				return nil, fmt.Errorf("param %s: Deprecated and Optional are mutually exclusive", param.Name)
			}
			if param.Name != "cluster_id" {
				return nil, fmt.Errorf("param %s: Deprecated is only supported for cluster_id", param.Name)
			}
			paramTypes = append(paramTypes, ArgType{
				Name:       param.Name,
				Type:       "any",
				Doc:        param.Doc,
				Deprecated: true,
			})
			continue
		}

		t := s.inputs.explicit[goIndex]
		goIndex++
		if t == reflect.TypeFor[*starlark.Thread]() || t == reflect.TypeFor[workflow.Context]() {
			return nil, fmt.Errorf("implicit parameter %s must precede script arguments", t)
		}
		if canHoldFunction(t) && (!s.inputs.workflow || s.inputs.workflowOptional || s.inputs.declarer) {
			return nil, fmt.Errorf("param %s: a %s only works in a workflow, so the function must list workflow.Context and no *Declarer, without AllowOutsideWorkflow. Use *Callback for a function that runs later", param.Name, t)
		}
		if param.Optional {
			seenOptional = true
			if param.Default == nil {
				if t == reflect.TypeFor[*starlark.Function]() || isFunctionParam(t) || t == reflect.TypeFor[FuncOrValue]() {
					param.Default = reflect.Zero(t).Interface()
				} else if t != reflect.TypeFor[starlark.Callable]() {
					return nil, fmt.Errorf("optional param %s must have a default value", param.Name)
				}
			} else if defaultType := reflect.TypeOf(param.Default); !defaultType.AssignableTo(t) {
				return nil, fmt.Errorf("default value for param %s with type %s is not assignable to function param type %s", param.Name, defaultType, t)
			} else if isFunctionParam(t) && !reflect.ValueOf(param.Default).IsNil() {
				return nil, fmt.Errorf("function param %s can only default to nil", param.Name)
			}
		} else if seenOptional {
			return nil, fmt.Errorf("optional params must come after required params")
		}
		if param.ClusterIDFilter != "" && (!param.Optional || t != reflect.TypeFor[string]() && t != reflect.TypeFor[[]string]()) {
			return nil, fmt.Errorf("param %s: ClusterIDFilter is only supported for an optional string or []string", param.Name)
		}

		starType, err := toStarType(rt, scriptParamType(t).String())
		if err != nil {
			return nil, fmt.Errorf("couldn't convert param %s with type %s to starlark type: %w", param.Name, t.String(), err)
		}

		paramTypes = append(paramTypes, ArgType{
			Name:        param.Name,
			Type:        starType,
			Doc:         param.Doc,
			Optional:    param.Optional,
			ReflectType: t,
			Default:     param.Default,

			clusterIDFilter: param.ClusterIDFilter,
		})
	}

	return paramTypes, nil
}

// isFunctionParam reports whether a script passes a function for a parameter of type t.
func isFunctionParam(t reflect.Type) bool {
	return t == reflect.TypeFor[*Callback]() || t == reflect.TypeFor[Function]()
}

// canHoldFunction reports whether a parameter of type t can hold a Function.
func canHoldFunction(t reflect.Type) bool {
	return t == reflect.TypeFor[Function]() || t == reflect.TypeFor[FuncOrValue]() || t == reflect.TypeFor[Dict]()
}

func (s *starFn) validateReturnSignature() error {
	fn := s.gofn.Type()
	n := fn.NumOut()
	if n == 0 {
		return fmt.Errorf("expected at least 1 output in go function for the error, got %d", n)
	}
	if last := fn.Out(n - 1); last != reflectErrType {
		return fmt.Errorf("expected last output in go function to be an error type, got %s", last)
	}
	return nil
}

func (s *starFn) Returns(rt *Runtime) ([]ArgType, error) {
	if err := s.validateReturnSignature(); err != nil {
		return nil, err
	}

	if len(s.returns) != s.gofn.Type().NumOut()-1 {
		return nil, fmt.Errorf("expected %d output params, got %d", s.gofn.Type().NumOut()-1, len(s.returns))
	}

	for i, ret := range s.returns {
		if ret.Name == "" {
			return nil, fmt.Errorf("output %d must have a name", i)
		}

		if ret.Doc == "" {
			return nil, fmt.Errorf("output %s must have a doc string", ret.Name)
		}
	}

	returnTypes := make([]ArgType, 0)
	for i, ret := range s.returns {
		t := s.gofn.Type().Out(i)

		starType, err := toStarType(rt, t.String())
		if err != nil {
			return nil, fmt.Errorf("couldn't convert output %s with type %s to starlark type: %w", ret.Name, t.String(), err)
		}

		returnTypes = append(returnTypes, ArgType{
			Name:        ret.Name,
			Doc:         ret.Doc,
			Type:        starType,
			ReflectType: t,
		})
	}

	return returnTypes, nil
}

func (s *starFn) MarshalJSON() ([]byte, error) {
	return nil, fmt.Errorf("starFn is not serializable")
}

func (s *starFn) ToStarValue(rt *Runtime, name string) (starlark.Value, error) {
	paramTypes, err := s.Params(rt)
	if err != nil {
		return nil, fmt.Errorf("couldn't get param types for %s: %w", name, err)
	}
	if err := s.validateReturnSignature(); err != nil {
		return nil, fmt.Errorf("invalid return signature for %s: %w", name, err)
	}

	requiredParams := make([]ArgType, 0)
	optionalParams := make([]ArgType, 0)

	for _, param := range paramTypes {
		if param.Optional {
			optionalParams = append(optionalParams, param)
		} else {
			requiredParams = append(requiredParams, param)
		}
	}

	return makeStarFnWithKwargs(rt, name, s.gofn, s.inputs, requiredParams, optionalParams, s.allowedDuringValidation), nil
}

// MakeStarFn creates a builtin Starlark function from a Go function.
//
//   - A pure function needs only its script arguments and may take no arguments.
//   - A function that works in a workflow requests workflow.Context as its first parameter.
//     With AllowOutsideWorkflow it also works without one, such as while a script loads.
//   - Some older functions request *starlark.Thread instead, or as the second parameter. Do not
//     copy them.
//   - A function that declares a workflow or a trigger requests *Declarer before its script
//     arguments. Scripts can only call it while they load.
//   - A function that logs requests *slog.Logger as the last parameter before its script
//     arguments. The logger belongs to the script that is loading, or to the workflow or
//     activity that is running, and writes nothing while a script is only validated.
//   - The Go function must return an error type.
//   - Document the script arguments in order, omitting the implicit parameters.
//   - Optional parameters must come after required parameters.
//   - Use Function for a script's function that is called right away. Use FuncOrValue or Dict
//     when a script can pass functions and plain values. All three need workflow.Context, and
//     none works with AllowOutsideWorkflow.
//   - Use *Callback for functions registered during file evaluation and invoked later.
//   - An optional Function or *Callback defaults to nil and accepts None.
//   - Optional parameters must provide default values except for functions, FuncOrValue and starlark.Callable.
//     Use immutable values or containers of such values. Each call gets private copies of
//     mutable Go maps and slices and Starlark lists, dictionaries and sets. Frozen containers
//     stay read-only. Slice copies include only visible elements. Identical slice views share
//     one copy within a call. Distinct overlapping views are copied independently.
//   - Return docs must be provided for all returns, excluding the error, and in the order that they are defined.
func MakeStarFn(doc string, params []Param, out []Return, fn interface{}, opts ...StarFnOption) *starFn {
	gofn := reflect.ValueOf(fn)

	if gofn.Kind() != reflect.Func {
		panic(fmt.Errorf("fn is not a function"))
	}

	// Validate parameter names to ensure they're not Python reserved keywords
	if err := ValidateParams(params); err != nil {
		panic(fmt.Errorf("invalid parameter name in function definition: %w", err))
	}

	starFn := &starFn{
		doc:     doc,
		gofn:    gofn,
		inputs:  parseStarFnInputs(gofn.Type()),
		params:  params,
		returns: out,
	}
	for _, opt := range opts {
		opt(starFn)
	}
	return starFn
}

// docStarFn is a StarFn implementation for documentation-only builtins
// that don't have a backing Go function (e.g., param).
type docStarFn struct {
	doc     string
	params  []ArgType
	returns []ArgType
}

func (d *docStarFn) StarType(_ *Runtime) (string, error)   { return "function", nil }
func (d *docStarFn) ReflectType() reflect.Type             { return nil }
func (d *docStarFn) Doc() string                           { return d.doc }
func (d *docStarFn) Params(_ *Runtime) ([]ArgType, error)  { return d.params, nil }
func (d *docStarFn) Returns(_ *Runtime) ([]ArgType, error) { return d.returns, nil }
func (d *docStarFn) MarshalJSON() ([]byte, error) {
	return nil, fmt.Errorf("docStarFn is not serializable")
}

func (d *docStarFn) ToStarValue(_ *Runtime, _ string) (starlark.Value, error) {
	return starlark.None, nil
}

// docStarValue is a StarValue implementation for documentation-only constants
// that don't have a backing Go value (e.g., core Starlark module constants like time.second).
type docStarValue struct {
	doc      string
	starType string
}

func (d *docStarValue) StarType(_ *Runtime) (string, error) { return d.starType, nil }
func (d *docStarValue) ReflectType() reflect.Type           { return nil }
func (d *docStarValue) Doc() string                         { return d.doc }
func (d *docStarValue) ToStarValue(_ *Runtime, _ string) (starlark.Value, error) {
	return starlark.None, nil
}

func (d *docStarValue) MarshalJSON() ([]byte, error) {
	return nil, fmt.Errorf("docStarValue is not serializable")
}

type genericStarValue struct {
	reflectType reflect.Type
	value       reflect.Value
	doc         string
	srcLoc      SourceLocation
}

func (s *genericStarValue) SourceLocation() SourceLocation {
	return s.srcLoc
}

func (s *genericStarValue) StarType(rt *Runtime) (string, error) {
	if s.reflectType == reflect.TypeOf(starlark.None) {
		return "none", nil
	}
	return toStarType(rt, s.reflectType.String())
}

func (s *genericStarValue) ReflectType() reflect.Type {
	return s.reflectType
}

func (s *genericStarValue) Doc() string {
	return s.doc
}

func (s *genericStarValue) ToStarValue(rt *Runtime, name string) (starlark.Value, error) {
	return toStarValueWithName(rt, s.value, name)
}

func (s *genericStarValue) MarshalJSON() ([]byte, error) {
	return marshalStarJSON(s.value.Interface())
}

// Cache source locations to avoid resolving caller file and line for every value binding.
// Entries are bounded by compiled Go call sites and remain valid for the process lifetime.
var sourceLocationsByPC sync.Map

// MakeStarValue creates a Starlark value for non-function types.
func MakeStarValue(doc string, value any) *genericStarValue {
	var srcLoc SourceLocation
	var pcs [1]uintptr
	if runtime.Callers(2, pcs[:]) > 0 {
		if cached, ok := sourceLocationsByPC.Load(pcs[0]); ok {
			srcLoc = cached.(SourceLocation)
		} else {
			frame, _ := runtime.CallersFrames([]uintptr{pcs[0]}).Next()
			srcLoc = SourceLocation{File: frame.File, Line: frame.Line}
			sourceLocationsByPC.Store(pcs[0], srcLoc)
		}
	}

	v := reflect.ValueOf(value)
	if !v.IsValid() {
		return &genericStarValue{doc: doc, reflectType: reflect.TypeOf(starlark.None), value: v, srcLoc: srcLoc}
	}
	t := v.Type()

	if t.Kind() == reflect.Func {
		panic(fmt.Errorf("cannot use MakeStarValue() for functions. use MakeStarFn() instead."))
	}

	return &genericStarValue{doc: doc, reflectType: t, value: v, srcLoc: srcLoc}
}

type customStarType struct {
	starType     string
	realStarType string // this is used when renaming the star type, since we need to map the real star type to the star type
	reflectType  reflect.Type
	doc          string
	attrs        map[string]StarValue
	srcLoc       SourceLocation
}

func (s *customStarType) SourceLocation() SourceLocation {
	return s.srcLoc
}

func (s *customStarType) StarType(rt *Runtime) (string, error) {
	return s.starType, nil
}

func (s *customStarType) ReflectType() reflect.Type {
	return s.reflectType
}

func (s *customStarType) Doc() string {
	return s.doc
}

func (s *customStarType) ToStarValue(rt *Runtime, name string) (starlark.Value, error) {
	// This is only used to capture information about the type and is never used to
	// store the value.
	return starlark.None, fmt.Errorf("customStarType does not implement ToStarValue()")
}

func (s *customStarType) MarshalJSON() ([]byte, error) {
	// This is only used to capture information about the type and is never used to
	// store the value.
	return nil, fmt.Errorf("customStarType is not serializable")
}

func (s *customStarType) Attrs() StarDict {
	return s.attrs
}

func MakeStarType(doc string, star any) *customStarType {
	return makeStarTypeInternal(doc, star, 2)
}

func MakeStarTypeWithName(doc string, star any, name string) *customStarType {
	st := makeStarTypeInternal(doc, star, 2)
	st.starType = name
	return st
}

func makeStarTypeInternal(doc string, star any, callerSkip int) *customStarType {
	reflectType := reflect.TypeOf(star)
	if reflectType.Kind() == reflect.Ptr {
		reflectType = reflectType.Elem()
	}

	if reflectType.Kind() == reflect.Func {
		panic(fmt.Errorf("cannot use MakeStarType() for functions. use MakeStarFn() instead."))
	}

	typeStr := reflectType.String()
	pkgName := strings.Split(typeStr, ".")[0]
	starType := strings.Split(typeStr, ".")[1]
	starType = pkgName + "." + strings.ToUpper(starType[:1]) + starType[1:]

	attrs := StarDict{}
	if hasAttrs, ok := star.(HasAttrs); ok {
		attrs = hasAttrs.Attrs()
	}

	var srcLoc SourceLocation
	if _, file, line, ok := runtime.Caller(callerSkip); ok {
		srcLoc = SourceLocation{File: file, Line: line}
	}

	return &customStarType{
		starType:     starType,
		realStarType: starType,
		reflectType:  reflectType,
		doc:          doc,
		attrs:        attrs,
		srcLoc:       srcLoc,
	}
}

// GetStarType gets the StarType associated with the passed in `starType` string. The passed in
// `starType` string can either be:
// - The "general" type, such as "jirasm.Request".
// - The "specific" type, such as "jirasm_laz.Request".
// - The "real" type, such as "integration.MockRequest". (currently only used in mocked modules)
// All of the above will return the same StarType.
func (rt *Runtime) GetStarType(starType string) (StarType, error) {
	if star, ok := rt.starTypesByName[starType]; ok {
		return star, nil
	}

	return nil, fmt.Errorf("unknown or unregistered star type %q. register with MakeStarType().", starType)
}

// indexStarTypes makes every type available under all its names.
func (rt *Runtime) indexStarTypes() {
	rt.starTypesByName = make(map[string]*customStarType, 3*len(rt.starTypes))
	for specificName, star := range wfutil.Iterate(rt.starTypes) {
		for _, name := range [...]string{specificName, star.starType, star.realStarType} {
			if _, exists := rt.starTypesByName[name]; !exists {
				rt.starTypesByName[name] = star
			}
		}
	}
}

type hasSequence interface {
	Sequence() iter.Seq[reflect.Value]
}

type ListIterator[T any] struct {
	seq iter.Seq[reflect.Value]
}

func (li *ListIterator[T]) Sequence() iter.Seq[reflect.Value] {
	return li.seq
}

func NewListIterator[T any](seq iter.Seq[T]) *ListIterator[T] {
	var newSeq iter.Seq[reflect.Value] = func(yield func(reflect.Value) bool) {
		for val := range seq {
			if !yield(reflect.ValueOf(val)) {
				break
			}
		}
	}
	return &ListIterator[T]{seq: newSeq}
}

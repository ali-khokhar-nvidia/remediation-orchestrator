// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"maps"
	"math/big"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/telemetry"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"

	startime "github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/lib/time"
)

var reflectErrType = reflect.TypeOf((*error)(nil)).Elem()

var (
	_ starlark.Value    = (*wrappedStarStruct)(nil)
	_ starlark.HasAttrs = (*wrappedStarStruct)(nil)
	_ starlark.Iterable = (*wrappedListIterator)(nil)
)

// starFnSignature keeps the binding rules for one accepted form independent of
// the caller's values, including deprecated parameters accepted by name but ignored.
type starFnSignature struct {
	requiredParams   []ArgType
	requiredNames    []string
	optionalParams   []ArgType
	deprecatedParams []ArgType
}

// starFnArgs retains ignored values for telemetry without forwarding
// them to the Go callback.
type starFnArgs struct {
	requiredValues   starlark.Tuple
	optionalKeywords []starFnKeyword
	deprecatedValues []starlark.Value
}

// Keep the caller's keyword order for conversion errors and the declared
// position for passing the value to Go.
type starFnKeyword struct {
	index int
	value starlark.Value
}

// starFnBindingFailure retains signature context until all alternatives have
// failed, when their explanations can be compared and reported together.
type starFnBindingFailure struct {
	signature starFnSignature
	err       error
}

func newWrapperStruct(strct interface{}, starType string, attrs map[string]starlark.Value) *wrappedStarStruct {
	val := reflect.ValueOf(strct)
	return &wrappedStarStruct{v: val, starType: starType, attrs: attrs}
}

// DoNotCompare is an embedded zero-sized struct used to disallow comparison operations (== and !=) on the containing struct.
type DoNotCompare [0]func()

// wrappedStarStruct is a wrapper used to convert arbitrary struct types to Starlark values.
type wrappedStarStruct struct {
	DoNotCompare

	// Keep the Starlark path so REPL help can identify nested bindings.
	name     string
	starType string
	attrs    map[string]starlark.Value
	v        reflect.Value
}

func (s *wrappedStarStruct) String() string {
	return s.starType
}

func (s *wrappedStarStruct) Type() string {
	return s.starType
}

func (s *wrappedStarStruct) Freeze() {
	//workflowcheck:ignore freezing the attributes does not depend on their order
	starlark.StringDict(s.attrs).Freeze()
}

func (s *wrappedStarStruct) Truth() starlark.Bool {
	return starlark.Bool(s.v.IsValid())
}

func (s *wrappedStarStruct) Hash() (uint32, error) {
	if s.v.IsValid() {
		o := s.v.Interface()
		if hsv, ok := o.(HashableStarValue); ok {
			return hsv.Hash()
		}
	}
	return 0, fmt.Errorf("wrappedStarStruct does not support hashing")
}

func (s *wrappedStarStruct) AttrNames() []string {
	return workflow.DeterministicKeys(s.attrs)
}

func (s *wrappedStarStruct) Attr(name string) (starlark.Value, error) {
	attr, ok := s.attrs[name]
	if !ok {
		return nil, fmt.Errorf("attr %s not found for type %s", name, s.starType)
	}
	return attr, nil
}

// StructFields returns the fields of a value converted from a Go struct,
// leaving out its methods; ok is false for any other value.
func StructFields(value starlark.Value) (fields starlark.StringDict, ok bool) {
	wrapped, ok := value.(*wrappedStarStruct)
	if !ok {
		return nil, false
	}
	fields = starlark.StringDict{}
	for name, attr := range wrapped.attrs {
		if _, method := attr.(starlark.Callable); !method {
			fields[name] = attr
		}
	}
	return fields, true
}

type HashableStarValue interface {
	Hash() (uint32, error)
}

type wrappedListIterator struct {
	starType string
	seq      iter.Seq[starlark.Value]
	stop     func()
	next     func() (starlark.Value, bool)
	done     bool
}

func (w *wrappedListIterator) String() string {
	return w.starType
}

func (w *wrappedListIterator) Type() string {
	return w.starType
}

func (w *wrappedListIterator) Freeze() {}

func (w *wrappedListIterator) Truth() starlark.Bool {
	return starlark.Bool(!w.done)
}

func (w *wrappedListIterator) Hash() (uint32, error) {
	return 0, fmt.Errorf("wrappedListIterator does not support hashing")
}

// Iterate gives the values to the first loop that asks. Any other loop gets nothing. So a script
// function that the sequence runs or waits for can't take values from that loop or end it.
func (w *wrappedListIterator) Iterate() starlark.Iterator {
	if w.next != nil {
		return starlark.Tuple{}.Iterate()
	}
	w.next, w.stop = iter.Pull(w.seq)
	return w
}

func (w *wrappedListIterator) Next(p *starlark.Value) bool {
	val, ok := w.next()
	if !ok {
		return false
	}

	*p = val
	return true
}

func (w *wrappedListIterator) Done() {
	w.done = true
	w.stop()
}

func makeListIterator(rt *Runtime, seq iter.Seq[reflect.Value], starType string) (*wrappedListIterator, error) {
	return &wrappedListIterator{starType: starType, seq: func(yield func(starlark.Value) bool) {
		for val := range seq {
			starVal, err := toStarValue(rt, val)
			if err != nil || !yield(starVal) {
				return
			}
		}
	}}, nil
}

// clusterIDLogFunctions allowlists bindings for run-scoped cluster_id tracing,
// keyed by the maestro_cluster_id_usage_total "function" label. Update manually.
var clusterIDLogFunctions = map[string]bool{
	"noderegistry.get_node_by_hostname":                true,
	"noderegistry.get_node_by_system_node_id":          true,
	"noderegistry.list_nodes.cluster_id_filter":        true,
	"noderegistry.list_nodes.exact_cluster_ids_filter": true,
	"slurm.add_node_to_reservation":                    true,
	"slurm.add_tag_to_drain_reason":                    true,
	"slurm.get_node_by_key":                            true,
	"slurm.get_scontrol_node":                          true,
	"slurm.remove_all_and_add_new_reservation":         true,
	"slurm.remove_all_reservations":                    true,
	"slurm.set_slurm_state":                            true,
	"slurm.wait_for_node_state":                        true,
}

const clusterIDLogMinInterval = 15 * time.Minute

type clusterIDLogRateKey struct {
	function string
	state    string
	isReplay bool
}

var clusterIDLogRateGate = struct {
	sync.Mutex
	next map[clusterIDLogRateKey]time.Time
}{
	next: make(map[clusterIDLogRateKey]time.Time),
}

//workflowcheck:ignore wall-clock sampling affects diagnostics only
func shouldLogClusterIDTrace(function, state string, isReplay bool) bool {
	now := time.Now()
	key := clusterIDLogRateKey{function: function, state: state, isReplay: isReplay}

	clusterIDLogRateGate.Lock()
	defer clusterIDLogRateGate.Unlock()
	if next := clusterIDLogRateGate.next[key]; now.Before(next) {
		return false
	}
	clusterIDLogRateGate.next[key] = now.Add(clusterIDLogMinInterval)
	return true
}

// logClusterIDUsage emits a rate-limited trace for allowlisted bindings. It also
// traces replays, so it uses the runtime's logger: a workflow's logger drops them.
func (rt *Runtime) logClusterIDUsage(thread *starlark.Thread, function, clusterID string) {
	wctx, ok := TemporalWorkflowContextFromThread(thread)
	if !ok || rt == nil || rt.logger == nil || !clusterIDLogFunctions[function] {
		return
	}
	state := "set"
	if clusterID == "" {
		state = "empty"
	}
	isReplay := workflow.IsReplaying(wctx)
	if !shouldLogClusterIDTrace(function, state, isReplay) {
		return
	}
	info := workflow.GetInfo(wctx)
	rt.logger.Warn("cluster_id received at starlark binding",
		"function", function,
		"state", state,
		"cluster_id", clusterID,
		"is_replay", isReplay,
		"workflow_id", info.WorkflowExecution.ID,
		"run_id", info.WorkflowExecution.RunID,
		"workflow_type", info.WorkflowType.Name,
	)
}

// logClusterIDFilters traces the cluster_id filters that a call sets. The optional
// arguments come last in goArguments.
func (rt *Runtime) logClusterIDFilters(thread *starlark.Thread, optionalParams []ArgType, goArguments []reflect.Value) {
	optional := goArguments[len(goArguments)-len(optionalParams):]
	for i, param := range optionalParams {
		if param.clusterIDFilter == "" {
			continue
		}
		switch value := optional[i].Interface().(type) {
		case string:
			if value != "" {
				rt.logClusterIDUsage(thread, param.clusterIDFilter, value)
			}
		case []string:
			if len(value) > 0 {
				rt.logClusterIDUsage(thread, param.clusterIDFilter, strings.Join(value, ","))
			}
		}
	}
}

// makeStarFnWithKwargs keeps execution separate from binding so accepted
// signatures share conversion, execution context, and result handling.
func makeStarFnWithKwargs(rt *Runtime, name string, gofn reflect.Value, inputs starFnInputs, requiredParams, optionalParams []ArgType, allowedDuringValidation bool) *starlark.Builtin {
	signatures := starFnSignatures(requiredParams, optionalParams)
	return starlark.NewBuiltin(name, func(thread *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		if isMetadataValidationThread(thread) && !allowedDuringValidation {
			return starlark.None, fmt.Errorf("%s is not allowed while collecting script metadata", name)
		}

		kwargs, maestroOptions := extractMaestroOptions(kwargs)
		matchedStarFnSignature, boundStarFnArgs, err := bindStarFnArgs(name, signatures, args, kwargs)
		if err != nil {
			return starlark.None, err
		}

		recordDeprecatedArguments(rt, thread, name, boundStarFnArgs.deprecatedValues)

		goArguments, err := toGoFnArguments(rt, thread, name, inputs.explicit, matchedStarFnSignature, boundStarFnArgs)
		if err != nil {
			return starlark.None, err
		}
		rt.logClusterIDFilters(thread, matchedStarFnSignature.optionalParams, goArguments)

		goArguments, declarer, err := inputs.prependContext(name, thread, goArguments)
		if err != nil {
			return starlark.None, err
		}

		value, err := makeStarOut(rt, gofn.Call(goArguments))
		if declarer != nil {
			declarer.finish(err != nil)
		}

		return fromGoFnResult(name, value, err, maestroOptions)
	})
}

// newStarFnSignature gives each binding attempt complete lookup rules without
// relying on its position in the compatibility sequence.
func newStarFnSignature(requiredParams, optionalParams, deprecatedParams []ArgType) starFnSignature {
	signature := starFnSignature{
		requiredParams:   requiredParams,
		requiredNames:    make([]string, len(requiredParams)),
		optionalParams:   optionalParams,
		deprecatedParams: deprecatedParams,
	}
	for index, param := range requiredParams {
		signature.requiredNames[index] = param.Name
	}
	return signature
}

// Prepare both forms once when the binding accepts a deprecated argument.
func starFnSignatures(required, optional []ArgType) []starFnSignature {
	original := newStarFnSignature(required, optional, nil)
	for i, param := range required {
		if param.Deprecated {
			current := slices.Concat(required[:i], required[i+1:])
			return []starFnSignature{original, newStarFnSignature(current, optional, required[i:i+1])}
		}
	}
	return []starFnSignature{original}
}

// bindStarFnArgs prefers the original signature so deprecating a parameter
// does not invalidate mixed calls. Only binding failures try the shortened signature;
// conversion and side effects happen after selection and cannot trigger a retry.
func bindStarFnArgs(name string, signatures []starFnSignature, args starlark.Tuple, kwargs []starlark.Tuple) (starFnSignature, starFnArgs, error) {
	var failures []starFnBindingFailure
	for _, signature := range signatures {
		bound, err := bindArguments(name, signature, args, kwargs)
		if err == nil {
			return signature, bound, nil
		}
		failures = append(failures, starFnBindingFailure{signature: signature, err: err})
	}

	return starFnSignature{}, starFnArgs{}, formatStarFnBindingError(name, failures)
}

// formatStarFnBindingError preserves ordinary errors when signatures agree on
// the failure, and adds signature context only when their explanations differ.
func formatStarFnBindingError(name string, failures []starFnBindingFailure) error {
	if len(failures) == 1 {
		return failures[0].err
	}

	seenErrors := make(map[string]bool)
	var reasons []string
	prefix := fmt.Sprintf("error in %s: ", name)
	for _, failure := range failures {
		message := failure.err.Error()
		if seenErrors[message] {
			continue
		}
		seenErrors[message] = true
		label := "with deprecated parameters"
		if len(failure.signature.deprecatedParams) > 0 {
			label = "without deprecated parameters"
		}
		reasons = append(reasons, fmt.Sprintf("%s (%s): %s", label,
			strings.Join(failure.signature.requiredNames, ", "), strings.TrimPrefix(message, prefix)))
	}
	if len(reasons) == 1 {
		return failures[0].err
	}
	return fmt.Errorf("%sarguments match neither signature; %s", prefix, strings.Join(reasons, "; "))
}

// extractMaestroOptions keeps the reserved execution options out of ordinary
// parameter binding without changing how malformed options are currently handled.
func extractMaestroOptions(kwargs []starlark.Tuple) ([]starlark.Tuple, map[string]interface{}) {
	var maestroOpts map[string]interface{}
	var keywords []starlark.Tuple
	for _, kwarg := range kwargs {
		if string(kwarg[0].(starlark.String)) != "maestro" {
			keywords = append(keywords, kwarg)
			continue
		}

		if maestroDict, ok := kwarg[1].(*starlark.Dict); ok {
			maestroOpts = make(map[string]interface{})
			for _, kv := range maestroDict.Items() {
				key, _ := starlark.AsString(kv[0])
				value, _ := FromStarValue(kv[1])
				maestroOpts[key] = value
			}
		}
	}
	return keywords, maestroOpts
}

// bindArguments inspects one explicit signature without conversion, logging, or
// mutation of the caller's values, so another signature can inspect the same input.
func bindArguments(functionName string, signature starFnSignature, args starlark.Tuple, kwargs []starlark.Tuple) (starFnArgs, error) {
	var bound starFnArgs
	if len(args) > len(signature.requiredParams) {
		return bound, fmt.Errorf("error in %s: expected at most %d positional %s, got %d", functionName,
			len(signature.requiredParams), argumentNoun(len(signature.requiredParams)), len(args))
	}

	requiredValues := make(starlark.Tuple, len(signature.requiredParams))
	providedArgs := make([]bool, len(signature.requiredParams))
	for index, value := range args {
		requiredValues[index] = value
		providedArgs[index] = true
		if signature.requiredParams[index].Deprecated {
			bound.deprecatedValues = append(bound.deprecatedValues, value)
		}
	}

	providedOptionalArgs := make([]bool, len(signature.optionalParams))
	for _, kwarg := range kwargs {
		kwargName := string(kwarg[0].(starlark.String))
		if slices.ContainsFunc(signature.deprecatedParams, func(param ArgType) bool { return param.Name == kwargName }) {
			bound.deprecatedValues = append(bound.deprecatedValues, kwarg[1])
			continue
		}
		index := slices.Index(signature.requiredNames, kwargName)
		if index < 0 {
			optionalIndex := slices.IndexFunc(signature.optionalParams, func(p ArgType) bool { return p.Name == kwargName })
			if optionalIndex < 0 {
				return bound, fmt.Errorf("error in %s: unknown kwarg %q", functionName, kwargName)
			}
			if providedOptionalArgs[optionalIndex] {
				return bound, fmt.Errorf("error in %s: multiple values for argument %q", functionName, kwargName)
			}
			providedOptionalArgs[optionalIndex] = true
			bound.optionalKeywords = append(bound.optionalKeywords, starFnKeyword{index: optionalIndex, value: kwarg[1]})
			continue
		}
		if providedArgs[index] {
			return bound, fmt.Errorf("error in %s: multiple values for argument %q", functionName, kwargName)
		}
		requiredValues[index] = kwarg[1]
		providedArgs[index] = true
		if signature.requiredParams[index].Deprecated {
			bound.deprecatedValues = append(bound.deprecatedValues, kwarg[1])
		}
	}

	if err := validateRequiredArguments(functionName, signature.requiredNames, providedArgs); err != nil {
		return bound, err
	}
	bound.requiredValues = make(starlark.Tuple, 0, len(requiredValues))
	for index, value := range requiredValues {
		if !signature.requiredParams[index].Deprecated {
			bound.requiredValues = append(bound.requiredValues, value)
		}
	}
	return bound, nil
}

// recordDeprecatedArguments keeps existing usage telemetry outside binding
// attempts, which must remain safe to repeat against different signatures.
func recordDeprecatedArguments(rt *Runtime, thread *starlark.Thread, functionName string, values []starlark.Value) {
	for _, value := range values {
		valueString, _ := starlark.AsString(value)
		telemetry.RecordClusterIDUsageWorkflow(functionName, valueString)
		rt.logClusterIDUsage(thread, functionName, valueString)
	}
}

func convertStarArgument(rt *Runtime, thread *starlark.Thread, value starlark.Value, target reflect.Type) (reflect.Value, error) {
	// A callback can request the concrete Starlark value itself. Converting
	// it to Go first would turn a *starlark.Dict into a map, for example.
	if reflect.TypeOf(value) == target {
		return reflect.ValueOf(value), nil
	}
	switch target {
	case reflect.TypeFor[*Callback]():
		fn, ok := value.(*starlark.Function)
		if !ok {
			return reflect.Value{}, fmt.Errorf("expected function, got %s", value.Type())
		}
		if fn == nil {
			return reflect.Value{}, fmt.Errorf("expected function, got a nil function pointer")
		}
		s := loadingSession(thread)
		if s == nil {
			return reflect.Value{}, fmt.Errorf("binding a callback requires active file evaluation")
		}
		return reflect.ValueOf(&Callback{fn: fn, owner: callbackOwner{rt: s.rt, name: s.script.Name}}), nil
	case reflect.TypeFor[starlark.Value](), reflect.TypeFor[starlark.IterableMapping](), reflect.TypeFor[starlark.Iterable]():
		// A Go slice or map would lose the original Starlark interfaces.
		return convertReflectValue(reflect.ValueOf(value), target)
	}
	if v, ok, err := convertFunctions(rt, thread, value, target); ok {
		if err != nil || v == nil {
			return reflect.Zero(target), err
		}
		return reflect.ValueOf(v), nil
	}
	v, err := FromStarValue(value)
	if err != nil {
		return reflect.Value{}, err
	}
	return convertReflectValue(reflect.ValueOf(v), target)
}

// toGoFnArguments runs only after binding so conversion cannot influence
// which Starlark signature is accepted.
func toGoFnArguments(rt *Runtime, thread *starlark.Thread, functionName string, paramTypes []reflect.Type, signature starFnSignature, bound starFnArgs) ([]reflect.Value, error) {
	// Leave room for the arguments that prependContext adds after conversion.
	rvs := make([]reflect.Value, len(paramTypes), len(paramTypes)+4)
	for i, arg := range bound.requiredValues {
		value, err := convertStarArgument(rt, thread, arg, paramTypes[i])
		if err != nil {
			return nil, fmt.Errorf("error in %s: couldn't convert arg %d: %w", functionName, i, err)
		}
		rvs[i] = value
	}

	optional := rvs[len(bound.requiredValues):]
	for _, kwarg := range bound.optionalKeywords {
		param := signature.optionalParams[kwarg.index]
		if isFunctionParam(param.ReflectType) && kwarg.value == starlark.None {
			// The only valid default for a function is nil.
			continue
		}
		value, err := convertStarArgument(rt, thread, kwarg.value, param.ReflectType)
		if err != nil {
			return nil, fmt.Errorf("error in %s: couldn't convert reflect value for kwarg %q: %w", functionName, param.Name, err)
		}
		optional[kwarg.index] = value
	}

	copies := make(defaultCopies)
	for i, param := range signature.optionalParams {
		if optional[i].IsValid() {
			continue
		}
		if param.Default == nil {
			optional[i] = reflect.Zero(param.ReflectType)
		} else {
			optional[i] = copies.clone(reflect.ValueOf(param.Default))
		}
	}
	return rvs, nil
}

// defaultCopies belongs to one call. Remember a container before visiting
// its elements so repeated references and cycles point to the same copy.
type defaultCopies map[defaultRef]reflect.Value

type defaultRef struct {
	typ reflect.Type
	ptr uintptr
	len int // slices with the same start may have different lengths
}

func (copies defaultCopies) clone(v reflect.Value) reflect.Value {
	switch v.Kind() {
	case reflect.Interface:
		if v.IsNil() {
			return v
		}
		return copies.clone(v.Elem())
	case reflect.Map, reflect.Slice, reflect.Pointer:
		if v.IsNil() {
			return v
		}
	default:
		return v
	}

	ref := defaultRef{typ: v.Type(), ptr: v.Pointer()}
	if v.Kind() == reflect.Slice {
		ref.len = v.Len()
	}
	if dst, ok := copies[ref]; ok {
		return dst
	}
	switch v.Kind() {
	case reflect.Map:
		dst := reflect.MakeMapWithSize(v.Type(), v.Len())
		copies[ref] = dst
		for it := v.MapRange(); it.Next(); {
			dst.SetMapIndex(copies.clone(it.Key()), copies.clone(it.Value()))
		}
		return dst
	case reflect.Slice:
		dst := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
		copies[ref] = dst
		for i := range v.Len() {
			dst.Index(i).Set(copies.clone(v.Index(i)))
		}
		return dst
	}

	switch src := v.Interface().(type) {
	case *starlark.List:
		if src.IsFrozen() {
			return v
		}
		items := make([]starlark.Value, src.Len())
		copies[ref] = reflect.ValueOf(starlark.NewList(items))
		for i := range items {
			items[i] = copies.cloneStarValue(src.Index(i))
		}
	case *starlark.Dict:
		if src.IsFrozen() {
			return v
		}
		dst := starlark.NewDict(src.Len())
		copies[ref] = reflect.ValueOf(dst)
		for _, item := range src.Items() {
			// The source dictionary has already checked that the key is hashable.
			_ = dst.SetKey(item[0], copies.cloneStarValue(item[1]))
		}
	case *starlark.Set:
		if src.IsFrozen() {
			return v
		}
		copies[ref] = reflect.ValueOf(src.Clone())
	default:
		return v
	}
	return copies[ref]
}

func (copies defaultCopies) cloneStarValue(value starlark.Value) starlark.Value {
	return copies.clone(reflect.ValueOf(value)).Interface().(starlark.Value)
}

// prependContext adds the arguments that ScriptRT supplies. It also returns the
// Declarer, if the function takes one, because the caller has to finish it.
func (inputs starFnInputs) prependContext(name string, thread *starlark.Thread, args []reflect.Value) ([]reflect.Value, *Declarer, error) {
	if inputs.logger {
		logger, ok := thread.Local(loggerKey).(scriptLogger)
		if !ok {
			return nil, nil, fmt.Errorf("%s was called on a thread without a logger", name)
		}
		args = slices.Insert(args, 0, reflect.ValueOf(logger.forCall(thread)))
	}
	var declarer *Declarer
	if inputs.declarer {
		s := loadingSession(thread)
		if s == nil {
			return nil, nil, fmt.Errorf("%s can only be called while a script loads", name)
		}
		declarer = &Declarer{call: &declaringCall{session: s}}
		args = slices.Insert(args, 0, reflect.ValueOf(declarer))
	}
	if inputs.thread {
		args = slices.Insert(args, 0, reflect.ValueOf(thread))
	}
	if inputs.workflow {
		ctx, ok := TemporalWorkflowContextFromThread(thread)
		if !ok && !inputs.workflowOptional {
			return nil, nil, fmt.Errorf("cannot call %s from outside temporal workflow", name)
		}
		// Through a pointer, because reflect.ValueOf(nil) has no type.
		args = slices.Insert(args, 0, reflect.ValueOf(&ctx).Elem())
	}
	return args, declarer, nil
}

// fromGoFnResult keeps function errors eligible for Result wrapping without
// wrapping argument-binding or conversion failures.
func fromGoFnResult(functionName string, outVal starlark.Value, err error, maestroOpts map[string]interface{}) (starlark.Value, error) {
	// Check if we should wrap in Result type
	if maestroOpts != nil {
		if useResult, ok := maestroOpts["use_result"].(bool); ok && useResult {
			if err != nil {
				// Return Err(error)
				return Err(starlark.String(err.Error())), nil
			}
			// Return Ok(value)
			return Ok(outVal), nil
		}
	}

	if err != nil {
		return outVal, fmt.Errorf("error in %s: %w", functionName, err)
	}

	return outVal, nil
}

// validateRequiredArguments runs before conversion so callers see all missing
// required arguments together, regardless of whether they used positional or named arguments.
func validateRequiredArguments(functionName string, requiredArgNames []string, providedArgs []bool) error {
	missingArgNames := make([]string, 0, len(requiredArgNames))
	for index, argName := range requiredArgNames {
		if !providedArgs[index] {
			missingArgNames = append(missingArgNames, fmt.Sprintf("%q", argName))
		}
	}
	if len(missingArgNames) == 0 {
		return nil
	}

	missingNames := missingArgNames[0]
	if len(missingArgNames) > 1 {
		missingNames = strings.Join(missingArgNames[:len(missingArgNames)-1], ", ") + " and " + missingArgNames[len(missingArgNames)-1]
	}
	return fmt.Errorf("error in %s: expected %d required %s, got %d: missing required %s %s",
		functionName, len(requiredArgNames), argumentNoun(len(requiredArgNames)), len(requiredArgNames)-len(missingArgNames), argumentNoun(len(missingArgNames)), missingNames)
}

// argumentNoun keeps singular/plural wording consistent for the total required
// count and the missing count, which can differ in the same error message.
func argumentNoun(count int) string {
	if count == 1 {
		return "argument"
	}
	return "arguments"
}

// makeStarOut is adapted from starlight/convert.makeOut.
func makeStarOut(rt *Runtime, out []reflect.Value) (starlark.Value, error) {
	if len(out) == 0 {
		return starlark.None, nil
	}
	last := out[len(out)-1]
	var err error
	if last.Type() == reflectErrType {
		if v := last.Interface(); v != nil {
			err = v.(error)
		}
		out = out[:len(out)-1]
	}
	// A failed call's other results are unset, and converting one can panic.
	if len(out) == 0 || err != nil {
		return starlark.None, err
	}
	if len(out) == 1 {
		v, err2 := toStarValue(rt, out[0])
		if err2 != nil {
			return starlark.None, fmt.Errorf("couldn't convert return value to starlark value: %w", err2)
		}
		return v, err
	}
	// tuple-up multiple values
	res := make([]starlark.Value, 0, len(out))
	for i := range out {
		val, err3 := toStarValue(rt, out[i])
		if err3 != nil {
			return starlark.None, fmt.Errorf("couldn't convert return value %d to starlark value: %w", i, err3)
		}
		res = append(res, val)
	}
	return starlark.Tuple(res), err
}

// marshalStarJSON marshals Starlark-compatible values to JSON.
// Note that this is not actually used for starlark.Value types
// but rather for basic, StarValue, and HasAttrs types.
func marshalStarJSON(value any) ([]byte, error) {
	if value == nil {
		return json.Marshal(value)
	}
	val := reflect.ValueOf(value)
	if val.Kind() == reflect.Pointer && val.IsNil() {
		return json.Marshal(nil)
	}
	t := val.Type()

	if jsonMarshaler, ok := value.(json.Marshaler); ok {
		// type implements json.Marshaler, so we should let it do the marshaling.
		return jsonMarshaler.MarshalJSON()
	}

	// Check if this is a custom Starlark type. HasAttrs can be implemented by
	// a struct or a pointer to a struct, so we do not want to dereference the
	// pointer as doing so would make it no longer implement HasAttrs.
	if hasAttrs, ok := value.(HasAttrs); ok {
		m := make(map[string]StarValue)
		for k, v := range hasAttrs.Attrs() {
			m[k] = v
		}
		return json.Marshal(m)
	}

	switch t.Kind() {
	case reflect.Ptr:
		return marshalStarJSON(val.Elem().Interface())
	case reflect.Slice:
		vals := make([]json.RawMessage, 0)
		for i := range val.Len() {
			jsonVal, err := marshalStarJSON(val.Index(i).Interface())
			if err != nil {
				return nil, fmt.Errorf("couldn't marshal slice item %d: %w", i, err)
			}
			vals = append(vals, jsonVal)
		}
		return json.Marshal(vals)
	case reflect.Map:
		vals := make(map[string]json.RawMessage)
		for _, key := range val.MapKeys() {
			jsonVal, err := marshalStarJSON(val.MapIndex(key).Interface())
			if err != nil {
				return nil, fmt.Errorf("couldn't marshal map value for key %s: %w", key, err)
			}
			vals[key.String()] = jsonVal
		}
		return json.Marshal(vals)
	default:
		return json.Marshal(value)
	}
}

// toStarValue is adapted from starlight/convert.ToValue.
func toStarValue(rt *Runtime, val reflect.Value) (starlark.Value, error) {
	return toStarValueWithName(rt, val, "")
}

func toStarValueWithName(rt *Runtime, val reflect.Value, name string) (starlark.Value, error) {
	if !val.IsValid() {
		return starlark.None, nil
	}

	// Check if this is a custom Starlark type. HasAttrs can be implemented by
	// a struct or a pointer to a struct, so we do not want to dereference the
	// pointer as doing so would make it no longer implement HasAttrs.
	withAttrs, ok := val.Interface().(HasAttrs)
	if ok && (val.Kind() == reflect.Struct || !val.IsNil()) {
		attrs := make(map[string]starlark.Value)

		foundAttrs := withAttrs.Attrs()

		for k, attr := range wfutil.Iterate(foundAttrs) {
			attrName := ""
			if name != "" {
				attrName = name + "." + k
			} else if _, isFunction := attr.(StarFn); isFunction {
				attrName = fmt.Sprintf("(%s).%s", val.Type().String(), k)
			}
			starVal, err := attr.ToStarValue(rt, attrName)
			if err != nil {
				return starlark.None, fmt.Errorf("couldn't convert attr %s to starlark value: %w", k, err)
			}
			attrs[k] = starVal
		}

		starType, err := toStarType(rt, val.Type().String())
		if err != nil {
			return starlark.None, fmt.Errorf("couldn't convert type %s to starlark type: %w", val.Type().String(), err)
		}

		wrapped := newWrapperStruct(val.Interface(), starType, attrs)
		wrapped.name = name
		return wrapped, nil
	}

	if strings.HasPrefix(val.Type().String(), "*scriptrt.ListIterator") {
		starType, err := toStarType(rt, val.Type().String())
		if err != nil {
			return starlark.None, fmt.Errorf("couldn't convert type %s to starlark type: %w", val.Type().String(), err)
		}
		seq, ok := val.Interface().(hasSequence)
		if !ok {
			return starlark.None, fmt.Errorf("type %s does not implement hasSequence", val.Type().String())
		}
		iter, err := makeListIterator(rt, seq.Sequence(), starType)
		if err != nil {
			return starlark.None, fmt.Errorf("couldn't make starlark list iterator from go iterator: %w", err)
		}
		return iter, nil
	}

	if val.Type() == reflect.TypeFor[time.Time]() {
		return startime.Time(val.Interface().(time.Time)), nil
	}

	if starval, ok := val.Interface().(starlark.Value); ok {
		return starval, nil
	}
	if integer, ok := val.Interface().(*big.Int); ok {
		if integer == nil {
			return starlark.None, nil
		}
		return starlark.MakeBigInt(integer), nil
	}

	switch val.Kind() {
	case reflect.Ptr:
		// a nil optional reads as None, not a conversion error
		if val.IsNil() {
			return starlark.None, nil
		}
		return toStarValue(rt, val.Elem())
	case reflect.Bool:
		return starlark.Bool(val.Bool()), nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return starlark.MakeInt64(val.Int()), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return starlark.MakeUint64(val.Uint()), nil
	case reflect.Float32, reflect.Float64:
		return starlark.Float(val.Float()), nil
	case reflect.String:
		return starlark.String(val.String()), nil
	case reflect.Slice:
		values := make([]starlark.Value, 0)
		for i := range val.Len() {
			starVal, err := toStarValue(rt, val.Index(i))
			if err != nil {
				return starlark.None, fmt.Errorf("couldn't convert slice item %d to starlark value: %w", i, err)
			}
			values = append(values, starVal)
		}
		return starlark.NewList(values), nil
	case reflect.Map:
		mapKeys := val.MapKeys()
		dict := starlark.NewDict(len(mapKeys))

		slices.SortFunc(mapKeys, func(a, b reflect.Value) int {
			return strings.Compare(a.String(), b.String())
		})

		for i, key := range mapKeys {
			starKey, err := toStarValue(rt, key)
			if err != nil {
				return starlark.None, fmt.Errorf("couldn't convert map key %d to starlark value: %w", i, err)
			}

			starVal, err := toStarValue(rt, val.MapIndex(key))
			if err != nil {
				return starlark.None, fmt.Errorf("couldn't convert map value %d to starlark value: %w", i, err)
			}

			err = dict.SetKey(starKey, starVal)
			if err != nil {
				return starlark.None, fmt.Errorf("couldn't set map key %s=%s: %w", starKey, starVal, err)
			}
		}

		return dict, nil
	case reflect.Interface:
		if val.CanInterface() {
			return toStarValue(rt, reflect.ValueOf(val.Interface()))
		}
	}

	return starlark.None, fmt.Errorf("type %s is not a supported starlark type", val.Type())
}

// FromStarValue is adapted from starlight/convert.FromValue.
func FromStarValue(v starlark.Value) (interface{}, error) {
	switch v := v.(type) {
	case starlark.Bool:
		return bool(v), nil
	case starlark.Int:
		// starlark ints can be signed or unsigned
		if i, ok := v.Int64(); ok {
			return i, nil
		}
		if i, ok := v.Uint64(); ok {
			return i, nil
		}
		return v.BigInt(), nil
	case starlark.Float:
		return float64(v), nil
	case starlark.String:
		return string(v), nil
	case starlark.Bytes:
		return []byte(v), nil
	case starlark.NoneType:
		return nil, nil
	case startime.Time:
		return time.Time(v), nil
	case starlark.Tuple:
		return fromTuple(v)
	case *wrappedStarStruct:
		return v.v.Interface(), nil
	case *starlark.List:
		values := make([]interface{}, 0)
		for i := range v.Len() {
			val, err := FromStarValue(v.Index(i))
			if err != nil {
				return nil, fmt.Errorf("couldn't convert starlark list item %d to go type: %w", i, err)
			}
			values = append(values, val)
		}
		return values, nil
	case *starlark.Dict:
		values := make(map[interface{}]interface{})
		allStringKeys := true

		// Get all keys in a deterministic order
		keys := v.Keys()
		slices.SortFunc(keys, func(a, b starlark.Value) int {
			return strings.Compare(a.String(), b.String())
		})

		for i, key := range keys {
			keyVal, err := FromStarValue(key)
			if err != nil {
				return nil, fmt.Errorf("couldn't convert starlark dict key %d to go type: %w", i, err)
			}

			// Check if all keys are strings for possible string map conversion
			if _, isString := keyVal.(string); !isString {
				allStringKeys = false
			}

			starVal, found, err := v.Get(key)
			if err != nil || !found {
				return nil, fmt.Errorf("couldn't get starlark value for dict key %s: %w", key, err)
			}
			val, err := FromStarValue(starVal)
			if err != nil {
				return nil, fmt.Errorf("couldn't convert starlark dict value for key %s to go type: %w", key, err)
			}

			values[keyVal] = val
		}

		// If all keys are strings, also return a map[string]interface{} for easier use in Go functions
		if allStringKeys {
			stringValues := make(map[string]interface{}, len(values))
			for k := range maps.Keys(values) {
				stringValues[k.(string)] = values[k]
			}
			return stringValues, nil
		}

		return values, nil
	case *wrappedListIterator:
		// Do not consume iterators - return a placeholder string instead
		return "iterators_cannot_be_indexed", nil
	case starlark.Iterable:
		// Do not consume iterators - return a placeholder string instead
		return "iterators_cannot_be_indexed", nil
	default:
		return v, nil
	}
}

// fromTuple is adapted from starlight/convert.FromTuple.
func fromTuple(v starlark.Tuple) ([]interface{}, error) {
	ret := make([]interface{}, len(v))
	for i := range v {
		fromVal, err := FromStarValue(v[i])
		if err != nil {
			return nil, err
		}
		ret[i] = fromVal
	}
	return ret, nil
}

// MakeTuple is adapted from starlight/convert.MakeTuple.
func MakeTuple(rt *Runtime, v []interface{}) (starlark.Tuple, error) {
	tuple := make(starlark.Tuple, len(v))
	for i, val := range v {
		item, err := toStarValue(rt, reflect.ValueOf(val))
		if err != nil {
			return nil, err
		}
		tuple[i] = item
	}
	return tuple, nil
}

// convertReflectValue is adapted from starlight/convert.convertReflectValue.
func convertReflectValue(val reflect.Value, argT reflect.Type) (reflect.Value, error) {
	if !val.IsValid() {
		return reflect.Zero(argT), nil
	}
	if val.Type().AssignableTo(argT) {
		return val, nil
	}
	if val.Type().ConvertibleTo(argT) {
		return val.Convert(argT), nil
	}
	if val.Kind() == reflect.Slice && argT.Kind() == reflect.Slice {
		return convertSlice(val, argT)
	}
	if val.Kind() == reflect.Map && argT.Kind() == reflect.Map {
		// Special case: if we have a map[interface{}]interface{} and need map[string]interface{},
		// try to convert keys to strings if possible
		if val.Type() == reflect.TypeOf(map[interface{}]interface{}{}) &&
			argT == reflect.TypeOf(map[string]interface{}{}) {
			return convertMapToStringKeys(val)
		}
		return convertMap(val, argT)
	}
	return reflect.Value{}, fmt.Errorf("expected type %v got %v", argT, val.Type())
}

// errNoneInList marks a None among the items of a list whose item type has no None.
var errNoneInList = errors.New("the list can't hold None")

// convertSlice is adapted from starlight/convert.convertSlice.
func convertSlice(val reflect.Value, argT reflect.Type) (reflect.Value, error) {
	argElem := argT.Elem()
	valLen := val.Len()
	newSlice := reflect.MakeSlice(argT, valLen, valLen)

	for i := 0; i < valLen; i++ {
		item := val.Index(i)
		if item.Kind() == reflect.Interface && item.IsNil() && !item.Type().AssignableTo(argElem) {
			return reflect.Value{}, fmt.Errorf("list item %d is None, want %v: %w", i, argElem, errNoneInList)
		}
		elem, err := convertElemValue(item, argElem)
		if err != nil {
			return reflect.Value{}, fmt.Errorf("list item %d conversion failed: %w", i, err)
		}
		newSlice.Index(i).Set(elem)
	}

	return newSlice, nil
}

// convertMap is adapted from starlight/convert.convertMap.
func convertMap(val reflect.Value, argT reflect.Type) (reflect.Value, error) {
	argKey := argT.Key()
	argElem := argT.Elem()
	newMap := reflect.MakeMapWithSize(argT, val.Len())

	for _, key := range val.MapKeys() {
		newKey, err := convertElemValue(key, argKey)
		if err != nil {
			return reflect.Value{}, fmt.Errorf("map key conversion failed: %v", err)
		}

		valElem := val.MapIndex(key)
		newElem, err := convertElemValue(valElem, argElem)
		if err != nil {
			return reflect.Value{}, fmt.Errorf("map value conversion failed: %v", err)
		}

		newMap.SetMapIndex(newKey, newElem)
	}

	return newMap, nil
}

// convertMapToStringKeys converts a map[interface{}]interface{} to map[string]interface{}
// by attempting to convert all keys to strings in a deterministic way
func convertMapToStringKeys(val reflect.Value) (reflect.Value, error) {
	if val.Type() != reflect.TypeOf(map[interface{}]interface{}{}) {
		return reflect.Value{}, fmt.Errorf("expected map[interface{}]interface{}, got %v", val.Type())
	}

	result := reflect.MakeMap(reflect.TypeOf(map[string]interface{}{}))

	// Get all keys and convert to strings
	mapKeys := val.MapKeys()
	stringKeys := make([]string, 0, len(mapKeys))
	keyToOriginal := make(map[string]reflect.Value)

	for _, k := range mapKeys {
		keyInterface := k.Interface()
		keyString, ok := keyInterface.(string)
		if !ok {
			return reflect.Value{}, fmt.Errorf("map key %v of type %T cannot be converted to string", keyInterface, keyInterface)
		}
		stringKeys = append(stringKeys, keyString)
		keyToOriginal[keyString] = k
	}

	// Sort the string keys for deterministic order
	slices.Sort(stringKeys)

	// Add values in deterministic order
	for _, k := range stringKeys {
		originalKey := keyToOriginal[k]
		value := val.MapIndex(originalKey)
		result.SetMapIndex(reflect.ValueOf(k), value)
	}

	return result, nil
}

// convertElemValue is adapted from starlight/convert.convertElemValue.
func convertElemValue(val reflect.Value, targetType reflect.Type) (reflect.Value, error) {
	if val.Type().AssignableTo(targetType) || val.Type().ConvertibleTo(targetType) {
		return val.Convert(targetType), nil
	} else if val.Kind() == reflect.Ptr || val.Kind() == reflect.Interface {
		if val.IsNil() {
			return reflect.Value{}, fmt.Errorf("nil value cannot be converted to type %v", targetType)
		}
		if val.Elem().Type().ConvertibleTo(targetType) {
			return val.Elem().Convert(targetType), nil
		} else if val.Type().Kind() == reflect.Interface {
			unwrapped := val.Elem()
			if unwrapped.Type().ConvertibleTo(targetType) {
				return unwrapped.Convert(targetType), nil
			} else if sv, ok := unwrapped.Interface().(starlark.Value); ok {
				goVal, err := FromStarValue(sv)
				if err != nil {
					return reflect.Value{}, fmt.Errorf("failed to convert starlark value to go value: %w", err)
				}
				goVal = convertNumericTypes(goVal, targetType)
				if reflect.TypeOf(goVal) != targetType {
					return reflect.Value{}, fmt.Errorf("expected type %v got %v", targetType, reflect.TypeOf(goVal))
				}
				return reflect.ValueOf(goVal), nil
			}
		}
	}
	return reflect.Value{}, fmt.Errorf("expected type %v got %v", targetType, val.Type())
}

// convertNumericTypes is adapted from starlight/convert.convertNumericTypes.
func convertNumericTypes(value interface{}, targetType reflect.Type) interface{} {
	// If the value is an integer, convert it to the appropriate integer type.
	switch st := value.(type) {
	case int64:
		switch targetType.Kind() {
		case reflect.Int:
			return int(st)
		case reflect.Int32:
			return int32(st)
		case reflect.Int16:
			return int16(st)
		case reflect.Int8:
			return int8(st)
		case reflect.Uint:
			return uint(st)
		case reflect.Uint64:
			return uint64(st)
		case reflect.Uint32:
			return uint32(st)
		case reflect.Uint16:
			return uint16(st)
		case reflect.Uint8:
			return uint8(st)
		}
	// If the value is a float, convert it to the appropriate float type.
	case float64:
		if targetType.Kind() == reflect.Float32 {
			return float32(st)
		}
	}
	return value
}

func toStarType(rt *Runtime, t string) (string, error) {
	if strings.HasPrefix(t, "*") {
		return toStarType(rt, t[1:])
	}

	if strings.HasPrefix(t, "[]") {
		innerType, err := toStarType(rt, t[len("[]"):])
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("list[%s]", innerType), nil
	}

	if strings.HasPrefix(t, "map[") {
		idx := strings.Index(t, "]")
		if idx == -1 {
			return "", fmt.Errorf("invalid type: %s", t)
		}
		mapKeyType := t[len("map["):idx]
		mapValueType := t[idx+1:]

		fromType, err := toStarType(rt, mapKeyType)
		if err != nil {
			return "", fmt.Errorf("couldn't convert map key type %s to starlark type: %w", mapKeyType, err)
		}
		toType, err := toStarType(rt, mapValueType)
		if err != nil {
			return "", fmt.Errorf("couldn't convert map value type %s to starlark type: %w", mapValueType, err)
		}
		return fmt.Sprintf("dict[%s:%s]", fromType, toType), nil
	}

	if strings.HasPrefix(t, "scriptrt.ListIterator[") {
		idx := strings.Index(t, "]")
		if idx == -1 {
			return "", fmt.Errorf("invalid type: %s", t)
		}
		innerType, err := toStarType(rt, t[len("scriptrt.ListIterator["):idx])
		if err != nil {
			return "", fmt.Errorf("couldn't convert list iterator type %s to starlark type: %w", t, err)
		}
		return fmt.Sprintf("iterator[%s]", innerType), nil
	}

	// Type parameters sometimes include the full Go module path, so we strip it.
	// i.e. github.com/dsx-ai-factory/remediation-orchestrator/...
	if strings.Contains(t, "/") {
		split := strings.Split(t, "/")
		return toStarType(rt, split[len(split)-1])
	}

	if strings.Contains(t, ".") {
		split := strings.Split(t, ".")

		switch split[0] {
		case "starlark":
			switch split[1] {
			case "Function", "Callable", "Int", "Float", "Bool", "String", "Bytes", "IterableMapping", "Iterable":
				return strings.ToLower(split[1]), nil
			case "Dict":
				return "dict[any:any]", nil
			case "Value":
				return "any", nil
			}
		case "startime", "time":
			return "time", nil
		default:
			// Normalize the module and leaf type while preserving intermediate namespaces.
			split[0] = strings.ToLower(split[0])
			last := len(split) - 1
			split[last] = strings.ToUpper(split[last][:1]) + split[last][1:]
			starType := strings.Join(split, ".")

			star, err := rt.GetStarType(starType)
			if err != nil {
				return "", fmt.Errorf("unknown or unregistered type: %s", starType)
			}

			realStarType, err := star.StarType(rt)
			if err != nil {
				return "", fmt.Errorf("couldn't get star type for %s: %w", starType, err)
			}

			return realStarType, nil
		}
	}

	if t == "interface {}" {
		return "any", nil
	}

	if strings.HasSuffix(t, "64") || strings.HasSuffix(t, "32") || strings.HasSuffix(t, "16") {
		return toStarType(rt, t[:len(t)-2])
	}

	if strings.HasSuffix(t, "8") {
		return toStarType(rt, strings.TrimSuffix(t, "8"))
	}

	if strings.HasPrefix(t, "u") {
		return toStarType(rt, strings.TrimPrefix(t, "u"))
	}

	switch t {
	case "int", "float", "string", "bool":
		return t, nil
	}

	return "", fmt.Errorf("unknown type: %s", t)
}

func toReflectType(rt *Runtime, starType string) (reflect.Type, error) {
	starType = strings.TrimSpace(starType)

	switch starType {
	case "function":
		return reflect.TypeFor[starlark.Function](), nil
	case "string":
		return reflect.TypeFor[string](), nil
	case "int":
		return reflect.TypeFor[int](), nil
	case "float":
		return reflect.TypeFor[float64](), nil
	case "bool":
		return reflect.TypeFor[bool](), nil
	case "time":
		return reflect.TypeFor[time.Time](), nil
	case "any":
		return reflect.TypeFor[any](), nil
	}

	if strings.HasPrefix(starType, "list[") {
		idx := strings.LastIndex(starType, "]")
		if idx == -1 {
			return nil, fmt.Errorf("invalid type: %s", starType)
		}
		sliceType, err := toReflectType(rt, starType[len("list["):idx])
		if err != nil {
			return nil, err
		}
		return reflect.SliceOf(sliceType), nil
	}

	if strings.HasPrefix(starType, "dict[") {
		idx := strings.LastIndex(starType, "]")
		if idx == -1 {
			return nil, fmt.Errorf("invalid type: %s", starType)
		}
		// Keys are scalar, so the first colon ends the key type.
		splitType := strings.SplitN(starType[len("dict["):idx], ":", 2)
		if len(splitType) != 2 {
			return nil, fmt.Errorf("invalid type: %s", starType)
		}
		fromType, err := toReflectType(rt, splitType[0])
		if err != nil {
			return nil, err
		}
		toType, err := toReflectType(rt, splitType[1])
		if err != nil {
			return nil, err
		}
		return reflect.MapOf(fromType, toType), nil
	}

	starVal, err := rt.GetStarType(starType)
	if err != nil {
		return nil, fmt.Errorf("unknown or unregistered type: %s", starType)
	}

	return starVal.ReflectType(), nil
}

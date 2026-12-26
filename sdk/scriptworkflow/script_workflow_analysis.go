// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptworkflow

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalcodec"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalstorage"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	sdkworker "github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// safeGetString safely retrieves a string value from a map, returning the value and
// a boolean indicating whether the key exists and the value is a string.
func safeGetString(details map[string]any, key string) (string, bool) {
	val, ok := details[key]
	if !ok {
		return "", false
	}
	strVal, ok := val.(string)
	return strVal, ok
}

// safeGetSlice safely retrieves a slice of any ([]any) from a map, returning the slice
// and a boolean indicating whether the key exists and the value is a []any slice.
func safeGetSlice(details map[string]any, key string) ([]any, bool) {
	val, ok := details[key]
	if !ok {
		return nil, false
	}
	sliceVal, ok := val.([]any)
	return sliceVal, ok
}

// safeGetMap safely retrieves a map[string]any from a map, returning the nested map
// and a boolean indicating whether the key exists and the value is a map[string]any.
func safeGetMap(details map[string]any, key string) (map[string]any, bool) {
	val, ok := details[key]
	if !ok {
		return nil, false
	}
	mapVal, ok := val.(map[string]any)
	return mapVal, ok
}

func normalizeEventValue(value any) any {
	switch v := value.(type) {
	case starlark.Callable:
		return summarizeCallable(v)
	case starlark.Value:
		return map[string]any{
			"starlark_type": v.Type(),
			"repr":          v.String(),
		}
	case []any:
		for i := range v {
			v[i] = normalizeEventValue(v[i])
		}
		return v
	case map[string]any:
		for key, val := range v {
			v[key] = normalizeEventValue(val)
		}
		return v
	case map[any]any:
		converted := make(map[string]any, len(v))
		for key, val := range v {
			converted[fmt.Sprint(key)] = normalizeEventValue(val)
		}
		return converted
	default:
		return value
	}
}

func summarizeCallable(callable starlark.Callable) map[string]any {
	summary := map[string]any{"name": callable.Name()}

	if doc := getCallableDoc(callable); doc != "" {
		summary["doc"] = doc
	}

	return summary
}

func getCallableDoc(callable starlark.Callable) string {
	type docProvider interface {
		Doc() string
	}

	if provider, ok := callable.(docProvider); ok {
		return strings.TrimSpace(provider.Doc())
	}

	return ""
}

// EventType defines the type of event captured during analysis.
type EventType string

const (
	EventTypeFunctionCall          EventType = "FunctionCall"
	EventTypeFunctionReturn        EventType = "FunctionReturn"
	EventTypeFunctionError         EventType = "FunctionError"
	EventTypeActivityStart         EventType = "ActivityStart"
	EventTypeActivityComplete      EventType = "ActivityComplete"
	EventTypeActivityFail          EventType = "ActivityFail"
	EventTypeChildWorkflowStart    EventType = "ChildWorkflowStart"
	EventTypeChildWorkflowComplete EventType = "ChildWorkflowComplete"
	EventTypeChildWorkflowFail     EventType = "ChildWorkflowFail"

	OnFailureHandlerStarted EventType = "OnFailureHandlerStarted"
)

// TemporalTimingInfo records when an event occurred during workflow execution.
type TemporalTimingInfo struct {
	Timestamp time.Time `json:"timestamp"` // When this event occurred in the workflow
}

// AnalysisLog collects ordered events during workflow analysis.
// Events are captured during replay and correlated with workflow history
// to provide timing and execution insights.
type AnalysisLog struct {
	mu              sync.Mutex
	sealed          bool
	sequenceCounter int
	eventCount      int
	spool           *analysisEventSpool
	spoolDir        string
	maxSpoolBytes   int64
	appendErr       error
	scriptCaptured  bool
	childUpdates    map[int]childWorkflowExecutionInfo

	// Workflow metadata
	ScriptID              string         `json:"script_id,omitempty"`
	ScriptName            string         `json:"script_name,omitempty"`
	ScriptBody            string         `json:"script_body,omitempty"`
	WorkflowName          string         `json:"workflow_name,omitempty"`
	WorkflowStatus        string         `json:"workflow_status,omitempty"`
	WorkflowStartTime     time.Time      `json:"workflow_start_time,omitempty"`
	WorkflowCloseTime     time.Time      `json:"workflow_close_time,omitempty"`
	WorkflowExecutionInfo map[string]any `json:"workflow_execution_info,omitempty"`
}

// UnmarshalJSON implements custom JSON unmarshalling for AnalysisLog
func (al *AnalysisLog) UnmarshalJSON(data []byte) error {
	var temp struct {
		Events                []json.RawMessage `json:"events"`
		ScriptID              string            `json:"script_id,omitempty"`
		ScriptName            string            `json:"script_name,omitempty"`
		ScriptBody            string            `json:"script_body,omitempty"`
		WorkflowName          string            `json:"workflow_name,omitempty"`
		WorkflowStatus        string            `json:"workflow_status,omitempty"`
		WorkflowStartTime     time.Time         `json:"workflow_start_time,omitempty"`
		WorkflowCloseTime     time.Time         `json:"workflow_close_time,omitempty"`
		WorkflowExecutionInfo map[string]any    `json:"workflow_execution_info,omitempty"`
	}

	if err := json.Unmarshal(data, &temp); err != nil {
		return err
	}
	if err := al.Close(); err != nil {
		return err
	}
	al.mu.Lock()
	al.sealed = false
	al.sequenceCounter = 0
	al.eventCount = 0
	al.appendErr = nil
	al.childUpdates = nil
	al.maxSpoolBytes = DefaultAnalysisMaxSpoolBytes
	al.ScriptID = temp.ScriptID
	al.ScriptName = temp.ScriptName
	al.ScriptBody = temp.ScriptBody
	al.scriptCaptured = temp.ScriptID != "" || temp.ScriptName != "" || temp.ScriptBody != ""
	al.WorkflowName = temp.WorkflowName
	al.WorkflowStatus = temp.WorkflowStatus
	al.WorkflowStartTime = temp.WorkflowStartTime
	al.WorkflowCloseTime = temp.WorkflowCloseTime
	al.WorkflowExecutionInfo = temp.WorkflowExecutionInfo
	if al.WorkflowExecutionInfo == nil {
		al.WorkflowExecutionInfo = make(map[string]any)
	}
	al.mu.Unlock()
	for _, eventData := range temp.Events {
		event, err := UnmarshalEventJSON(eventData)
		if err != nil {
			return errors.Join(err, al.Close())
		}
		if appendErr := al.appendExistingEvent(event, eventData); appendErr != nil {
			return errors.Join(appendErr, al.Close())
		}
	}

	return nil
}

type FunctionError struct {
	Error string `json:"error"`
}

type FunctionCall struct {
	FunctionName string         `json:"function_name"`
	Args         []any          `json:"args"`
	Kwargs       map[string]any `json:"kwargs,omitempty"`
	Timestamp    time.Time      `json:"timestamp,omitempty"`
	Position     string         `json:"position,omitempty"`

	ReturnValues []any          `json:"return_values,omitempty"`
	Error        *FunctionError `json:"error,omitempty"`
}

// FunctionCalls returns all function calls with their correlated returns/errors.
// Uses two-pass correlation: first collect calls, then match returns and errors
// using sequence IDs established during the replay.
func (al *AnalysisLog) FunctionCalls() ([]FunctionCall, error) {
	var calls []*FunctionCall
	callMap := make(map[int]*FunctionCall) // Map sequence ID to call for correlation

	// First pass: collect calls and build sequence ID map
	if err := al.ForEachEvent(func(event Event, _ json.RawMessage) error {
		if event.GetType() == EventTypeFunctionCall {
			if fcEvent, ok := event.(*FunctionCallEvent); ok {
				call := &FunctionCall{
					FunctionName: fcEvent.Details.FunctionName,
					Args:         fcEvent.Details.Args,
					Kwargs:       fcEvent.Details.Kwargs,
					Position:     fcEvent.Details.Position,
					Timestamp:    fcEvent.Details.Timestamp,
				}

				// Fall back to timing if available and timestamp wasn't set
				if call.Timestamp.IsZero() && fcEvent.Timing != nil {
					call.Timestamp = fcEvent.Timing.Timestamp
				}

				callMap[fcEvent.GetSequenceID()] = call
				calls = append(calls, call)
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}

	// Second pass: attach returns and errors to their originating calls
	if err := al.ForEachEvent(func(event Event, _ json.RawMessage) error {
		switch event.GetType() {
		case EventTypeFunctionReturn:
			if retEvent, ok := event.(*FunctionReturnEvent); ok {
				if retEvent.Details.FunctionCallSequenceID > 0 {
					if call, exists := callMap[retEvent.Details.FunctionCallSequenceID]; exists {
						call.ReturnValues = retEvent.Details.Result
					}
				}
			}
		case EventTypeFunctionError:
			if errEvent, ok := event.(*FunctionErrorEvent); ok {
				if errEvent.Details.FunctionCallSequenceID > 0 {
					if call, exists := callMap[errEvent.Details.FunctionCallSequenceID]; exists {
						call.Error = &FunctionError{Error: errEvent.Details.Error}
					}
				}
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}

	// Convert to value slice to maintain API compatibility
	result := make([]FunctionCall, len(calls))
	for i, call := range calls {
		result[i] = *call
	}
	return result, nil
}

func (al *AnalysisLog) GetScriptID() (string, error) {
	if al.ScriptID == "" {
		return "", fmt.Errorf("script id not found in analysis log")
	}
	return al.ScriptID, nil
}

func (al *AnalysisLog) GetScriptName() (string, error) {
	if al.ScriptName == "" {
		return "", fmt.Errorf("script name not found in analysis log")
	}
	return al.ScriptName, nil
}

func (al *AnalysisLog) GetScriptBody() (string, error) {
	if al.ScriptBody == "" {
		return "", fmt.Errorf("script body not found in analysis log")
	}
	return al.ScriptBody, nil
}

func NewAnalysisLog() *AnalysisLog {
	return &AnalysisLog{
		WorkflowExecutionInfo: make(map[string]any),
		maxSpoolBytes:         DefaultAnalysisMaxSpoolBytes,
	}
}

func (al *AnalysisLog) AppendTypedEvent(event Event) {
	al.mu.Lock()
	defer al.mu.Unlock()
	if al.sealed {
		return
	}
	event.SetSequenceID(al.reserveSequenceIDLocked())
	data, err := json.Marshal(event)
	if err != nil {
		al.recordAppendErrorLocked(fmt.Errorf("failed to serialize %s event: %w", event.GetType(), err))
		return
	}
	if err := al.appendRawEventLocked(event, data); err != nil {
		al.recordAppendErrorLocked(err)
	}
}

func (al *AnalysisLog) reserveSequenceID() int {
	al.mu.Lock()
	defer al.mu.Unlock()
	if al.sealed {
		return 0
	}
	return al.reserveSequenceIDLocked()
}

func (al *AnalysisLog) reserveSequenceIDLocked() int {
	al.sequenceCounter++
	return al.sequenceCounter
}

// seal prevents analysis hooks from appending after replay has completed.
// FilterByTimeRange returns a shallow copy of this AnalysisLog containing only
// events whose timing timestamp falls within [start, end] (inclusive).
// Events without timing information are excluded.
// WorkflowStatus is hardcoded to COMPLETED: the filtered view is a closed execution
// interval, not the live session status.
func (al *AnalysisLog) FilterByTimeRange(ctx context.Context, start, end time.Time) (*AnalysisLog, error) {
	filtered := NewAnalysisLog()
	filtered.WorkflowStatus = "COMPLETED"
	filtered.WorkflowStartTime = start
	filtered.WorkflowCloseTime = end
	err := al.ForEachEventContext(ctx, func(event Event, data json.RawMessage) error {
		timing := event.GetTiming()
		if timing == nil || timing.Timestamp.IsZero() {
			return nil
		}
		t := timing.Timestamp
		if !t.Before(start) && !t.After(end) {
			return filtered.appendExistingEvent(event, data)
		}
		return nil
	})
	if err != nil {
		_ = filtered.Close()
		return nil, err
	}
	if err := filtered.finalize(); err != nil {
		_ = filtered.Close()
		return nil, err
	}
	return filtered, nil
}

// Typed append methods for better developer experience

func (al *AnalysisLog) AppendFunctionCall(fnName string, args []any, kwargs map[string]any, position string) *FunctionCallEvent {
	event := NewFunctionCallEvent(fnName, args, kwargs, position)
	al.AppendTypedEvent(event)
	return event
}

func (al *AnalysisLog) AppendFunctionReturn(fnName string, result []any) *FunctionReturnEvent {
	event := NewFunctionReturnEvent(fnName, result)
	al.AppendTypedEvent(event)
	return event
}

func (al *AnalysisLog) AppendFunctionError(fnName string, err string) *FunctionErrorEvent {
	event := NewFunctionErrorEvent(fnName, err)
	al.AppendTypedEvent(event)
	return event
}

func (al *AnalysisLog) AppendActivityStart(activityType string, args []any) *ActivityStartEvent {
	event := NewActivityStartEvent(activityType, args)
	al.AppendTypedEvent(event)
	return event
}

func (al *AnalysisLog) AppendActivityComplete(activityType string, result map[string]any) *ActivityCompleteEvent {
	event := NewActivityCompleteEvent(activityType, result)
	al.AppendTypedEvent(event)
	return event
}

func (al *AnalysisLog) AppendActivityFail(activityType string, err string) *ActivityFailEvent {
	event := NewActivityFailEvent(activityType, err)
	al.AppendTypedEvent(event)
	return event
}

func (al *AnalysisLog) AppendOnFailureHandlerStarted(errorHistory []string, err string, attempt int, bailoutTime time.Time) *OnFailureHandlerStartedEvent {
	event := NewOnFailureHandlerStartedEvent(errorHistory, err, attempt, bailoutTime)
	al.AppendTypedEvent(event)
	return event
}

// ReplayAndAnalyze replays a workflow history and analyzes its execution,
// capturing Starlark function calls and activity executions.
// It requires the main runtime (already loaded with modules) and the live worker
// (which has all necessary activities registered).
//
// Use WithCutoff to truncate history at a point in time — useful for REPL cell
// timelines where later cells must not interfere with an earlier cell's replay.
// Use WithExternalLog to supply a pre-created AnalysisLog that is shared with
// hooks injected into a custom workflow runner, so function call and activity
// events land in the same log.
func ReplayAndAnalyze(
	ctx context.Context,
	temporalClient client.Client,
	logger log.Logger,
	mainRuntime *scriptrt.Runtime,
	workflowID string,
	runID string,
	opts ...ReplayerOption,
) (*AnalysisLog, error) {
	cfg := applyReplayerOptions(opts)
	cfg.originalExecution = workflow.Execution{ID: workflowID, RunID: runID}
	cfg.storageContext = ctx

	historyEvents, err := fetchWorkflowHistory(ctx, temporalClient, workflowID, runID)
	if err != nil {
		return nil, err
	}
	return replayAndAnalyzeHistoryEvents(
		logger, temporalClient, mainRuntime, historyEvents, fmt.Sprintf("%s/%s", workflowID, runID), cfg,
	)
}

func replayAndAnalyzeHistoryEvents(
	logger log.Logger,
	temporalClient client.Client,
	mainRuntime *scriptrt.Runtime,
	historyEvents []*history.HistoryEvent,
	historySource string,
	cfg *replayConfig,
) (*AnalysisLog, error) {
	if !cfg.cutoff.IsZero() {
		// Events recorded after the cutoff belong to later cells and are the source
		// of non-determinism when replaying an earlier cell's history.
		truncated := make([]*history.HistoryEvent, 0, len(historyEvents))
		for _, event := range historyEvents {
			if event.EventTime != nil && event.EventTime.AsTime().After(cfg.cutoff) {
				break
			}
			truncated = append(truncated, event)
		}
		if len(truncated) == 0 {
			return nil, fmt.Errorf("no history events at or before cutoff %v for %s", cfg.cutoff, historySource)
		}
		historyEvents = truncated
	}

	analysisLog := cfg.externalLog
	if analysisLog == nil {
		analysisLog = NewAnalysisLog()
	}
	if configErr := analysisLog.configureSpool(cfg.spoolDir, cfg.maxSpoolBytes); configErr != nil {
		return nil, configErr
	}

	err := replayFromHistoryEventsIntoLog(logger, historyEvents, mainRuntime, temporalClient, analysisLog, cfg)
	err = errors.Join(err, analysisLog.appendErr)
	return analysisLog, err
}

// ReplayAndAnalyzeFromJSON replays a workflow history exported as Temporal JSON
// and captures the same analysis events as ReplayAndAnalyze. It is intended for
// offline diagnosis of histories that are unsafe or too expensive to repeatedly
// fetch from a live Temporal cluster.
func ReplayAndAnalyzeFromJSON(
	logger log.Logger,
	temporalClient client.Client,
	mainRuntime *scriptrt.Runtime,
	jsonPath string,
	opts ...ReplayerOption,
) (*AnalysisLog, error) {
	f, err := os.Open(jsonPath)
	if err != nil {
		return nil, fmt.Errorf("failed to open event history file: %w", err)
	}
	defer f.Close()

	h, err := client.HistoryFromJSON(f, client.HistoryJSONOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to parse history from JSON: %w", err)
	}
	if h == nil || len(h.Events) == 0 {
		return nil, fmt.Errorf("workflow history is empty in %s", jsonPath)
	}

	cfg := applyReplayerOptions(opts)
	if err := populateOriginalExecutionFromHistory(cfg, h, jsonPath); err != nil {
		return nil, err
	}
	return replayAndAnalyzeHistoryEvents(logger, temporalClient, mainRuntime, h.Events, jsonPath, cfg)
}

// fetchWorkflowHistory fetches all history events for a workflow from Temporal.
func fetchWorkflowHistory(ctx context.Context, temporalClient client.Client, workflowID, runID string) ([]*history.HistoryEvent, error) {
	historyIterator := temporalClient.GetWorkflowHistory(ctx, workflowID, runID, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var historyEvents []*history.HistoryEvent
	for historyIterator.HasNext() {
		event, err := historyIterator.Next()
		if err != nil {
			return nil, fmt.Errorf("failed to get workflow history event: %w", err)
		}
		historyEvents = append(historyEvents, event)
	}
	if len(historyEvents) == 0 {
		return nil, fmt.Errorf("workflow history is empty for %s/%s", workflowID, runID)
	}
	return historyEvents, nil
}

// NewAnalysisHooks creates the FunctionHook and FunctionReturnHook that capture
// function call/return events into the given AnalysisLog during replay. Both hooks
// share a call-stack that links return events back to their originating call event.
//
// Exported so callers that run a custom workflow during replay (e.g. the REPL cell
// timeline) can inject the same hooks into their own workflow runner, achieving parity
// with the main script timeline which wires these via GetScriptWorkflowDefinition.
func NewAnalysisHooks(analysisLog *AnalysisLog) (scriptrt.FunctionHook, scriptrt.FunctionReturnHook) {
	return newAnalysisHooks(analysisLog, &replayConfig{})
}

type analysisCallFrame struct {
	sequenceID int
	name       string
	ignored    bool
}

func newAnalysisHooks(analysisLog *AnalysisLog, cfg *replayConfig) (scriptrt.FunctionHook, scriptrt.FunctionReturnHook) {
	callStack := make([]analysisCallFrame, 0)

	loggingHook := scriptrt.FunctionHook(func(ctx workflow.Context, fnName string, args starlark.Tuple, kwargs []starlark.Tuple, position string) error {
		if cfg.ignoredFunctions[fnName] {
			callStack = append(callStack, analysisCallFrame{
				sequenceID: analysisLog.reserveSequenceID(),
				name:       fnName,
				ignored:    true,
			})
			return nil
		}

		goArgs, err := scriptrt.FromStarValue(args)
		if err != nil {
			goArgs = fmt.Sprintf("<error converting args: %v>", err)
		}

		argsSlice := []any{}
		if goArgs != nil {
			if slice, ok := goArgs.([]any); ok {
				argsSlice = slice
			} else {
				argsSlice = []any{goArgs}
			}
		}

		goKwargs := make(map[string]any)
		for _, kwargTuple := range kwargs {
			if len(kwargTuple) < 2 {
				goKwargs["no kwargs in tuple"] = "this should never happen"
			}

			if len(kwargTuple) != 2 {
				goKwargs[kwargTuple[0].String()] = "did not see 2 elements in kwarg tuple"
			}

			goVal, err := scriptrt.FromStarValue(kwargTuple[1])
			if err != nil {
				goKwargs[kwargTuple[0].String()] = fmt.Sprintf("<error converting kwarg: %v>", err)
			} else {
				goKwargs[kwargTuple[0].String()] = goVal
			}
		}

		for i := range argsSlice {
			argsSlice[i] = normalizeEventValue(argsSlice[i])
		}
		for key, val := range goKwargs {
			goKwargs[key] = normalizeEventValue(val)
		}

		event := NewFunctionCallEvent(fnName, argsSlice, goKwargs, position)

		now := workflow.Now(ctx)
		event.Details.Timestamp = now
		event.SetTiming(&TemporalTimingInfo{
			Timestamp: now,
		})

		analysisLog.AppendTypedEvent(event)
		callStack = append(callStack, analysisCallFrame{
			sequenceID: event.GetSequenceID(),
			name:       fnName,
		})
		return nil
	})

	postCallHook := scriptrt.FunctionReturnHook(func(ctx workflow.Context, fnName string, result starlark.Value, funcErr error) {
		timestamp := workflow.Now(ctx)

		// Find the matching call on the stack (LIFO - last in, first out)
		var frame analysisCallFrame
		var foundFrame bool
		if len(callStack) > 0 {
			for i := len(callStack) - 1; i >= 0; i-- {
				if callStack[i].name != fnName {
					continue
				}
				frame = callStack[i]
				foundFrame = true
				callStack = append(callStack[:i], callStack[i+1:]...)
				break
			}
		}

		if foundFrame && frame.ignored {
			analysisLog.reserveSequenceID()
			return
		}
		callSequenceID := frame.sequenceID

		if funcErr != nil {
			event := NewFunctionErrorEvent(fnName, funcErr.Error())
			event.Details.FunctionCallSequenceID = callSequenceID
			if !timestamp.IsZero() {
				event.SetTiming(&TemporalTimingInfo{
					Timestamp: timestamp,
				})
			}
			analysisLog.AppendTypedEvent(event)
			return
		}

		res, err := scriptrt.FromStarValue(result)
		if err != nil {
			res = fmt.Sprintf("<error converting result: %v>", err)
		}

		var resultSlice []any
		if res == nil {
			resultSlice = []any{nil}
		} else if slice, ok := res.([]any); ok {
			resultSlice = slice
		} else {
			resultSlice = []any{res}
		}

		event := NewFunctionReturnEvent(fnName, resultSlice)
		event.Details.FunctionCallSequenceID = callSequenceID
		if !timestamp.IsZero() {
			event.SetTiming(&TemporalTimingInfo{
				Timestamp: timestamp,
			})
		}
		analysisLog.AppendTypedEvent(event)
	})

	return loggingHook, postCallHook
}

// replayFromHistoryEventsIntoLog replays history events and writes all analysis data
// into the provided AnalysisLog. The log is also used to create FunctionHook and
// FunctionReturnHook for the script workflow runner (registered as ScriptWorkflowName),
// so call/return events and activity events share the same log and sequence counter.
//
// When replaying a non-script workflow (e.g. a REPL session), callers should also call
// NewAnalysisHooks and inject the returned hooks into their own workflow runner before
// passing it via WithWorkflow. This function always creates hooks for the script
// workflow runner regardless — those hooks are harmless no-ops if the script workflow
// is never executed during the replay.
func replayFromHistoryEventsIntoLog(
	logger log.Logger,
	historyEvents []*history.HistoryEvent,
	mainRuntime *scriptrt.Runtime,
	temporalClient client.Client,
	analysisLog *AnalysisLog,
	cfg *replayConfig,
) error {
	hist := &history.History{Events: historyEvents}
	if err := temporalstorage.ResolveHistory(cfg.storageContext, hist, cfg.storage); err != nil {
		return err
	}

	if err := extractWorkflowMetadataFromHistory(analysisLog, historyEvents); err != nil {
		return err
	}

	loggingHook, postCallHook := newAnalysisHooks(analysisLog, cfg)

	runnerOpts := []WorkflowRunnerOption{
		WithFunctionReturnHooks(postCallHook),
		WithFunctionHooks(loggingHook),
		WithAnalysisLog(analysisLog),
	}
	if cfg.runtimeBuilder != nil {
		runnerOpts = append(runnerOpts, withRuntimeBuilder(cfg.runtimeBuilder))
	}
	wfRunner, err := NewWorkflowRunnerForReplayer(mainRuntime, temporalClient, runnerOpts...)
	if err != nil {
		return fmt.Errorf("failed to create workflow runner for replayer: %w", err)
	}

	replayer, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{
		DataConverter:            temporalcodec.NewHistoryDataConverter(),
		EnableLoggingInReplay:    cfg.enableLoggingInReplay,
		DisableDeadlockDetection: true,
		ContextPropagators:       replayContextPropagators(),
		Interceptors: append([]interceptor.WorkerInterceptor{
			NewAnalysisInterceptor(analysisLog),
		}, sdkworker.ModuleInterceptors()...),
	})
	if err != nil {
		return fmt.Errorf("failed to create workflow replayer: %w", err)
	}

	replayer.RegisterWorkflowWithOptions(wfRunner.GetScriptWorkflowDefinition(), workflow.RegisterOptions{Name: core.ScriptWorkflowName})
	for _, wf := range cfg.workflows {
		replayer.RegisterWorkflowWithOptions(wf.fn, wf.opts)
	}
	err = replayWorkflowHistory(replayer, logger, hist, cfg.originalExecution)
	if err != nil {
		// If the replay fails, it's often due to non-determinism or an error in the original workflow.
		// We'll log this as a function error event and still return the log for partial analysis.
		analysisLog.AppendFunctionError("replay", err.Error())
		// Do not return here; continue to extract metadata before returning the error.
	}

	if scriptID, scriptErr := analysisLog.GetScriptID(); scriptErr == nil {
		analysisLog.ScriptID = scriptID
	}
	if scriptName, scriptErr := analysisLog.GetScriptName(); scriptErr == nil {
		analysisLog.ScriptName = scriptName
	}
	if scriptBody, scriptErr := analysisLog.GetScriptBody(); scriptErr == nil {
		analysisLog.ScriptBody = scriptBody
	}
	if finalizeErr := analysisLog.finalize(); finalizeErr != nil {
		err = errors.Join(err, finalizeErr)
	}

	return err
}

// workflowRegistration holds a workflow function and its registration options.
type workflowRegistration struct {
	fn   any
	opts workflow.RegisterOptions
}

// replayConfig carries the optional parameters for ReplayAndAnalyze.
type replayConfig struct {
	storage               *converter.ExternalStorage
	storageContext        context.Context
	cutoff                time.Time    // zero = replay full history
	externalLog           *AnalysisLog // nil = allocate a new log
	workflows             []workflowRegistration
	originalExecution     workflow.Execution
	enableLoggingInReplay bool
	runtimeBuilder        RuntimeBuilder
	ignoredFunctions      map[string]bool
	spoolDir              string
	maxSpoolBytes         int64
	interceptors          []interceptor.WorkerInterceptor
}

func applyReplayerOptions(opts []ReplayerOption) *replayConfig {
	cfg := &replayConfig{
		maxSpoolBytes:  DefaultAnalysisMaxSpoolBytes,
		storageContext: context.Background(),
	}
	for _, opt := range opts {
		opt(cfg)
	}
	return cfg
}

// ReplayerOption configures a ReplayAndAnalyze call.
type ReplayerOption func(*replayConfig)

// WithExternalStorage allows exported histories to resolve stored payloads before
// analysis reads their metadata. Supply current deployment credentials, never
// credentials or endpoints recorded in workflow history.
func WithExternalStorage(ctx context.Context, storage *converter.ExternalStorage) ReplayerOption {
	return func(cfg *replayConfig) { cfg.storageContext, cfg.storage = ctx, storage }
}

// WithCutoff truncates the workflow history at the given time before replaying.
// Events after the cutoff are discarded, preventing later activity from causing
// non-determinism errors when replaying an earlier slice of the history.
func WithCutoff(t time.Time) ReplayerOption {
	return func(cfg *replayConfig) { cfg.cutoff = t }
}

// WithExternalLog directs ReplayAndAnalyze to write into the provided AnalysisLog
// instead of allocating a new one. Use this when the same log must be shared with
// hooks injected into a custom workflow runner so that function call events and
// activity events share a single sequence counter.
func WithExternalLog(log *AnalysisLog) ReplayerOption {
	return func(cfg *replayConfig) { cfg.externalLog = log }
}

// WithAnalysisIgnoredFunctions skips configured function events before their
// arguments are converted while reserving their original sequence IDs.
func WithAnalysisIgnoredFunctions(functions map[string]bool) ReplayerOption {
	return func(cfg *replayConfig) {
		if cfg.ignoredFunctions == nil {
			cfg.ignoredFunctions = make(map[string]bool, len(functions))
		}
		for name, ignored := range functions {
			if ignored {
				cfg.ignoredFunctions[name] = true
			}
		}
	}
}

// WithAnalysisSpoolDirectory selects the disk-backed directory for temporary event spools.
func WithAnalysisSpoolDirectory(dir string) ReplayerOption {
	return func(cfg *replayConfig) { cfg.spoolDir = dir }
}

// WithAnalysisSpoolLimit bounds the disk retained by one analysis result.
func WithAnalysisSpoolLimit(maxSpoolBytes int64) ReplayerOption {
	return func(cfg *replayConfig) {
		cfg.maxSpoolBytes = maxSpoolBytes
	}
}

// WithWorkflow registers an additional workflow with the replayer. Use this when
// replaying a non-script workflow (e.g. a REPL session).
func WithWorkflow(w any, opts workflow.RegisterOptions) ReplayerOption {
	return func(cfg *replayConfig) {
		cfg.workflows = append(cfg.workflows, workflowRegistration{fn: w, opts: opts})
	}
}

// WithReplayInterceptors adds worker interceptors to the replayer. Their
// workflow calls run before its history check, so the check sees the commands
// the original worker's interceptors produced.
func WithReplayInterceptors(interceptors ...interceptor.WorkerInterceptor) ReplayerOption {
	return func(cfg *replayConfig) {
		cfg.interceptors = append(cfg.interceptors, interceptors...)
	}
}

// WithOriginalExecution prevents workflow code from observing the synthetic
// execution IDs that Temporal assigns during history replay.
func WithOriginalExecution(workflowID, runID string) ReplayerOption {
	return func(cfg *replayConfig) {
		cfg.originalExecution = workflow.Execution{ID: workflowID, RunID: runID}
	}
}

// WithReplayLogging controls whether the workflow logger is connected
// to the replayer's logger events or is just a no-op.
// Defaults to false (no logs).
func WithReplayLogging(enabled bool) ReplayerOption {
	return func(cfg *replayConfig) { cfg.enableLoggingInReplay = enabled }
}

// WithReplayRuntimeBuilder uses the production dynamic runtime builder during
// replay, so tenant-scoped workflow histories rebuild the same module set that
// originally generated their Temporal commands.
func WithReplayRuntimeBuilder(runtimeBuilder RuntimeBuilder) ReplayerOption {
	return func(cfg *replayConfig) { cfg.runtimeBuilder = runtimeBuilder }
}

// Replay replays a workflow history and returns a summary of the first history mismatch
// encountered if the replay errors.
func Replay(
	ctx context.Context,
	tc client.Client,
	logger log.Logger,
	rt *scriptrt.Runtime,
	workflowID string,
	runID string,
	opts ...ReplayerOption,
) (string, error) {
	historyIterator := tc.GetWorkflowHistory(ctx, workflowID, runID, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	historyEvents := make([]*history.HistoryEvent, 0)

	for historyIterator.HasNext() {
		event, err := historyIterator.Next()
		if err != nil {
			return "", fmt.Errorf("failed to get workflow history event: %w", err)
		}
		historyEvents = append(historyEvents, event)
	}

	if len(historyEvents) == 0 {
		return "", fmt.Errorf("workflow history is empty for %s/%s", workflowID, runID)
	}

	cfg := applyReplayerOptions(opts)
	cfg.originalExecution = workflow.Execution{ID: workflowID, RunID: runID}
	return replayFromHistory(ctx, logger, rt, &history.History{Events: historyEvents}, tc, cfg)
}

func ReplayFromJSON(ctx context.Context, temporalClient client.Client, logger log.Logger, rt *scriptrt.Runtime, jsonPath string, opts ...ReplayerOption) (string, error) {
	f, err := os.Open(jsonPath)
	if err != nil {
		return "", fmt.Errorf("failed to open event history file: %w", err)
	}
	defer f.Close()

	h, err := client.HistoryFromJSON(f, client.HistoryJSONOptions{})
	if err != nil {
		return "", fmt.Errorf("failed to parse history from JSON: %w", err)
	}

	cfg := applyReplayerOptions(opts)
	if err := populateOriginalExecutionFromHistory(cfg, h, jsonPath); err != nil {
		return "", err
	}
	return replayFromHistory(ctx, logger, rt, h, temporalClient, cfg)
}

func replayFromHistory(ctx context.Context, logger log.Logger, rt *scriptrt.Runtime, h *history.History, temporalClient client.Client, cfg *replayConfig) (string, error) {
	if h == nil || len(h.Events) == 0 {
		return "", fmt.Errorf("history is empty")
	}

	if err := temporalstorage.ResolveHistory(ctx, h, cfg.storage); err != nil {
		return "", err
	}

	runnerOpts := []WorkflowRunnerOption{}
	if cfg.runtimeBuilder != nil {
		runnerOpts = append(runnerOpts, withRuntimeBuilder(cfg.runtimeBuilder))
	}
	wfRunner, err := NewWorkflowRunnerForReplayer(rt, temporalClient, runnerOpts...)
	if err != nil {
		return "", fmt.Errorf("failed to create workflow runner for replayer: %w", err)
	}

	out := &strings.Builder{}
	wi, err := NewReplayInterceptor(out, h)
	if err != nil {
		return "", fmt.Errorf("failed to create replay interceptor: %w", err)
	}

	replayer, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{
		DataConverter:            temporalcodec.NewHistoryDataConverter(),
		EnableLoggingInReplay:    cfg.enableLoggingInReplay,
		DisableDeadlockDetection: true,
		ContextPropagators:       replayContextPropagators(),
		Interceptors:             slices.Concat([]interceptor.WorkerInterceptor{wi}, cfg.interceptors, sdkworker.ModuleInterceptors()),
	})
	if err != nil {
		return "", fmt.Errorf("failed to create workflow replayer: %w", err)
	}

	for _, wf := range cfg.workflows {
		replayer.RegisterWorkflowWithOptions(wf.fn, wf.opts)
	}

	replayer.RegisterWorkflowWithOptions(wfRunner.GetScriptWorkflowDefinition(), workflow.RegisterOptions{Name: core.ScriptWorkflowName})

	err = replayWorkflowHistory(replayer, logger, h, cfg.originalExecution)
	if err != nil {
		return out.String(), err
	}

	return "", nil
}

func replayWorkflowHistory(
	replayer worker.WorkflowReplayer,
	logger log.Logger,
	h *history.History,
	originalExecution workflow.Execution,
) error {
	if originalExecution.ID == "" {
		return replayer.ReplayWorkflowHistory(logger, h)
	}
	return replayer.ReplayWorkflowHistoryWithOptions(logger, h, worker.ReplayWorkflowHistoryOptions{
		OriginalExecution: originalExecution,
	})
}

// WorkflowHistoryFilename keeps cache paths bounded because current Temporal
// run IDs are UUIDs and the workflow ID is stored in the history itself.
func WorkflowHistoryFilename(runID string) string {
	return fmt.Sprintf("history-%s.json", runID)
}

func originalExecutionFromHistoryPath(path string) (workflow.Execution, bool) {
	name := strings.TrimSuffix(filepath.Base(path), filepath.Ext(path))
	if runID, found := strings.CutPrefix(name, "history-"); found {
		if _, err := uuid.Parse(runID); err != nil {
			return workflow.Execution{}, false
		}
		return workflow.Execution{RunID: runID}, true
	}

	separator := strings.LastIndexByte(name, '_')
	if separator <= 0 {
		return workflow.Execution{}, false
	}

	runID := name[separator+1:]
	if _, err := uuid.Parse(runID); err != nil {
		return workflow.Execution{}, false
	}

	workflowID := name[:separator]
	if encodedWorkflowID, found := strings.CutPrefix(workflowID, "workflow-"); found {
		decodedWorkflowID, err := base64.RawURLEncoding.DecodeString(encodedWorkflowID)
		if err != nil {
			return workflow.Execution{}, false
		}
		workflowID = string(decodedWorkflowID)
	} else if strings.Contains(workflowID, "_") {
		// The original cache writer replaced every unsafe character with "_", so
		// a legacy stem containing one cannot recover the exact workflow ID.
		workflowID = ""
	}

	return workflow.Execution{ID: workflowID, RunID: runID}, true
}

func populateOriginalExecutionFromHistory(cfg *replayConfig, h *history.History, path string) error {
	if cfg.originalExecution.ID != "" && cfg.originalExecution.RunID != "" {
		return nil
	}

	pathExecution, _ := originalExecutionFromHistoryPath(path)
	if cfg.originalExecution.ID == "" && h != nil && len(h.Events) > 0 {
		if started := h.Events[0].GetWorkflowExecutionStartedEventAttributes(); started != nil {
			cfg.originalExecution.ID = started.GetWorkflowId()
		}
	}
	if cfg.originalExecution.ID == "" {
		cfg.originalExecution.ID = pathExecution.ID
	}
	if cfg.originalExecution.RunID == "" {
		cfg.originalExecution.RunID = pathExecution.RunID
	}

	if cfg.originalExecution.ID == "" {
		return fmt.Errorf("workflow ID is missing from history %s; provide WithOriginalExecution", path)
	}
	if cfg.originalExecution.RunID == "" {
		return fmt.Errorf("current run ID is missing from history filename %s; preserve the cache filename or provide WithOriginalExecution", path)
	}
	return nil
}

func replayContextPropagators() []workflow.ContextPropagator {
	return []workflow.ContextPropagator{tenantcontext.NewPropagator(), identity.NewPropagator()}
}

// extractWorkflowMetadataFromHistory extracts workflow status and timing information from history events
func extractWorkflowMetadataFromHistory(analysisLog *AnalysisLog, historyEvents []*history.HistoryEvent) error {
	if len(historyEvents) == 0 {
		return nil
	}
	if analysisLog.WorkflowExecutionInfo == nil {
		analysisLog.WorkflowExecutionInfo = make(map[string]any)
	}

	// Find WorkflowExecutionStarted event for start time and extract workflow function name
	for _, event := range historyEvents {
		if event.EventType == enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED {
			analysisLog.WorkflowStartTime = event.EventTime.AsTime()

			// Extract workflow function name from the workflow arguments
			if startedAttrs := event.GetWorkflowExecutionStartedEventAttributes(); startedAttrs != nil {
				if previousRunID := startedAttrs.GetContinuedExecutionRunId(); previousRunID != "" {
					analysisLog.WorkflowExecutionInfo["previous_run_id"] = previousRunID
				}
				if firstRunID := startedAttrs.GetFirstExecutionRunId(); firstRunID != "" {
					analysisLog.WorkflowExecutionInfo["first_run_id"] = firstRunID
				}
				if startedAttrs.Input != nil && len(startedAttrs.Input.Payloads) > 0 {
					// The workflow arguments are in the first payload
					payload := startedAttrs.Input.Payloads[0]
					if payload.Data != nil {
						decoded, err := temporalcodec.DecodePayload(payload)
						if err != nil {
							return fmt.Errorf("decode workflow metadata: %w", err)
						}
						// Non-script workflows may have a different argument shape.
						var args core.ScriptWorkflowArgs
						if err := json.Unmarshal(decoded.Data, &args); err == nil {
							analysisLog.WorkflowName = args.FunctionName
						}
					}
				}
			}
			break
		}
	}

	// Look for completion events - check the last event first for efficiency
	lastEvent := historyEvents[len(historyEvents)-1]

	switch lastEvent.EventType {
	case enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED:
		analysisLog.WorkflowStatus = "COMPLETED"
		analysisLog.WorkflowCloseTime = lastEvent.EventTime.AsTime()

	case enums.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED:
		analysisLog.WorkflowStatus = "FAILED"
		analysisLog.WorkflowCloseTime = lastEvent.EventTime.AsTime()

	case enums.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED:
		analysisLog.WorkflowStatus = "TERMINATED"
		analysisLog.WorkflowCloseTime = lastEvent.EventTime.AsTime()

	case enums.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED:
		analysisLog.WorkflowStatus = "CANCELED"
		analysisLog.WorkflowCloseTime = lastEvent.EventTime.AsTime()

	case enums.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT:
		analysisLog.WorkflowStatus = "TIMED_OUT"
		analysisLog.WorkflowCloseTime = lastEvent.EventTime.AsTime()

	case enums.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW:
		analysisLog.WorkflowStatus = "CONTINUED_AS_NEW"
		analysisLog.WorkflowCloseTime = lastEvent.EventTime.AsTime()

	default:
		// If the last event is not a completion event, workflow is likely still running
		analysisLog.WorkflowStatus = "RUNNING"
	}
	return nil
}

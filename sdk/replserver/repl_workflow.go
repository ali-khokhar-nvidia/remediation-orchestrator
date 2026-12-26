// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package replserver

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

const (
	messageSignalName = "message_signal"
	cancelSignalName  = "cancel_signal"

	// Timeouts
	sessionTimeout  = 24 * time.Hour // Max time for session inactivity
	workflowTimeout = 48 * time.Hour // Max total workflow time
)

// Special commands
const (
	cmdHelp  = "!help"
	cmdClear = "!clear"
	cmdExit  = "!exit"
	cmdEnv   = "!env"
)

// errExitRequested is a sentinel error to signal a clean exit request
var errExitRequested = fmt.Errorf("exit requested")

// REPLWorkflowArgs contains the arguments for the REPL workflow
type REPLWorkflowArgs struct {
	UserID       string // ID of the user who owns this session
	ClusterID    string `json:"cluster_id,omitempty"`    // Optional cluster ID
	DatacenterID string `json:"datacenter_id,omitempty"` // Optional datacenter ID
	TenantUUID   string `json:"tenant_uuid,omitempty"`   // Optional tenant UUID to propagate to activities
	SessionName  string `json:"session_name,omitempty"`  // Optional session name
	ConfigTOML   string `json:"config_toml,omitempty"`   // Optional tenant module config, fetched before workflow start
	// IsMTSession indicates this session belongs to a non-default tenant.
	// When true, the REPL session runs against a per-tenant runtime built from
	// ConfigTOML (via the workflow runner's RuntimeBuilder) instead of the
	// global runtime, so the tenant cannot reach modules that aren't in its
	// own config. An empty ConfigTOML still produces an isolated runtime —
	// just one with no tenant-defined modules.
	IsMTSession bool `json:"is_mt_session,omitempty"`
	// InitialFeatureFlags provides the initial ambient feature flags to seed the REPL session.
	// This is expected to be populated by the caller at workflow start.
	InitialFeatureFlags map[string]bool `json:"initial_feature_flags,omitempty"`
}

// CancelSignal represents a cancellation request for a specific message
type CancelSignal struct {
	MessageID string `json:"message_id"`
}

// MessageSignal carries a message along with the ID of the user who sent it.
type MessageSignal struct {
	Message  string `json:"message"`
	SenderID string `json:"sender_id"`
}

// SendMessageSignal sends a message to the workflow with sender information.
func SendMessageSignal(ctx context.Context, c client.Client, workflowID string, message string, senderID string) error {
	return c.SignalWorkflow(ctx, workflowID, "", messageSignalName, MessageSignal{
		Message:  message,
		SenderID: senderID,
	})
}

// SendCancelSignal sends a cancel signal to the workflow for a specific message
func SendCancelSignal(ctx context.Context, c client.Client, workflowID string, messageID string) error {
	return c.SignalWorkflow(ctx, workflowID, "", cancelSignalName, CancelSignal{MessageID: messageID})
}

// GetREPLWorkflow returns a workflow function for handling REPL sessions.
// It uses the dependencies configured in the REPLRunner.
func GetREPLWorkflow(rr *REPLRunner) func(ctx workflow.Context, args REPLWorkflowArgs) error {
	return func(ctx workflow.Context, args REPLWorkflowArgs) error {
		info := workflow.GetInfo(ctx)
		workflowID := info.WorkflowExecution.ID
		runID := info.WorkflowExecution.RunID
		startTime := info.WorkflowStartTime

		// Set workflow timeouts
		ctx = workflow.WithScheduleToCloseTimeout(ctx, workflowTimeout)
		if args.TenantUUID != "" {
			ctx = tenantcontext.WithTenantUUID(ctx, args.TenantUUID)
		}
		id := identity.FromWorkflowContext(ctx)
		if !id.Valid() && !id.IsZero() {
			return fmt.Errorf("invalid propagated identity for REPL workflow")
		}
		if id.IsZero() && args.UserID != "" {
			id = identity.ForUser(args.UserID, workflowID)
		}
		if id.Valid() {
			ctx = identity.WithIdentityInWorkflow(ctx, id.WithMissingTenantFields(identity.TenantIdentity{
				TenantUUID: args.TenantUUID,
			}))
		}

		// Get Temporal's logger directly and use tags for user ID
		logger := workflow.GetLogger(ctx)
		logger.Info("Starting REPL workflow", "user_id", args.UserID)

		// Helper to update status at end
		updateFinalStatus := func(status string) {
			disconnectedCtx, _ := workflow.NewDisconnectedContext(ctx)
			now := workflow.Now(ctx)
			if _, err := rr.updateREPLSessionStatusFn(disconnectedCtx, updateREPLSessionStatusArgs{
				WorkflowID:  workflowID,
				RunID:       runID,
				Status:      status,
				CompletedAt: &now,
			}).Get(disconnectedCtx); err != nil {
				workflow.GetLogger(ctx).Warn("Session tracking error",
					"operation", "update_repl_session_status",
					"error", err)
			}
		}

		// Initialize the chat data model with user ID
		replChat := NewChat(args.UserID)

		// Add thread local storage to the workflow context to support global variables
		ctx = scriptrt.WithThreadLocalStorageInContext(ctx, scriptrt.NewThreadLocalStorage(args.ClusterID, args.DatacenterID))

		// Setup thread modifiers for the REPL session
		threadModifiers := []scriptrt.ThreadModifier{
			scriptrt.WithTemporalThreadModifier(ctx),
			scriptrt.WithFunctionHooks(scriptworkflow.CreateAmbientFeatureFlagHook()),
		}

		if err := scriptworkflow.SetupAmbientFeatureFlags(ctx, args.InitialFeatureFlags); err != nil {
			updateFinalStatus(SessionStatusFailed)
			return fmt.Errorf("failed to setup ambient feature flags: %w", err)
		}

		if err := scriptworkflow.RegisterAmbientFeatureFlagQueries(ctx); err != nil {
			updateFinalStatus(SessionStatusFailed)
			return fmt.Errorf("failed to register ambient feature flag queries: %w", err)
		}

		// Default tenant uses the global runtime as-is. Non-default-tenant MT
		// sessions always get a per-tenant runtime built from their TOML config
		// so the tenant cannot reach modules it didn't configure. An empty
		// ConfigTOML still produces an isolated runtime with no tenant modules.
		//
		// Gated by GetVersion because repl_session workflows live up to 48h and
		// this branch reorders activity calls (a runtimeBuilder failure now
		// triggers update_repl_session_status before insert_repl_session). In-flight
		// sessions started before the rollout replay through the DefaultVersion
		// path and keep using rr.Runtime; they lose tenant isolation for the
		// remainder of their run, but that's better than non-deterministic replay.
		runtime := rr.Runtime
		if v := workflow.GetVersion(ctx, "mt-runtime-builder", workflow.DefaultVersion, 1); v != workflow.DefaultVersion && args.IsMTSession {
			if rr.runtimeBuilder == nil {
				updateFinalStatus(SessionStatusFailed)
				return fmt.Errorf("MT session requires a runtime builder but none is configured")
			}
			tenantRuntime, err := rr.runtimeBuilder(args.ConfigTOML)
			if err != nil {
				updateFinalStatus(SessionStatusFailed)
				return fmt.Errorf("failed to build tenant runtime: %w", err)
			}
			runtime = tenantRuntime
		}

		// loadedScripts caches scripts fetched during this session. Scripts are
		// fetched via activity in the main workflow coroutine before execution,
		// so the fetch is recorded in history and replay always uses the same
		// version — not whatever is "latest" at replay time.
		loadedScripts := make(map[string]*scriptrt.Script)
		repl := scriptrt.NewREPLSession(runtime, func(_ context.Context, scriptName string) (*scriptrt.Script, error) {
			// By the time Starlark calls load(), the script must already be in
			// loadedScripts — fetched by prefetchLoadDeps before executeCode ran.
			// Calling an activity here would panic: Starlark runs inside a
			// workflow.Go goroutine and cannot block on the outer ctx.
			if cached, ok := loadedScripts[scriptName]; ok {
				return cached, nil
			}
			return nil, fmt.Errorf("script %q not found; ensure it is accessible via load()", scriptName)
		}, threadModifiers...)

		// Setup query handler for getting chat messages
		err := workflow.SetQueryHandler(ctx, "messages", func() ([]ChatMessage, error) {
			return replChat.GetAllMessages(), nil
		})
		if err != nil {
			updateFinalStatus(SessionStatusFailed)
			return fmt.Errorf("failed to set query handler: %w", err)
		}

		// Setup query handler for getting session variables
		err = workflow.SetQueryHandler(ctx, "variables", func() (string, error) {
			return repl.GetSessionVariables()
		})
		if err != nil {
			updateFinalStatus(SessionStatusFailed)
			return fmt.Errorf("failed to set variables query handler: %w", err)
		}

		// Setup query handler for completions — includes tenant-specific modules
		// that are not visible through the global runtime.
		err = workflow.SetQueryHandler(ctx, "completions", func() (string, error) {
			return repl.GetCompletions()
		})
		if err != nil {
			updateFinalStatus(SessionStatusFailed)
			return fmt.Errorf("failed to set completions query handler: %w", err)
		}

		// Module members are fetched one page at a time to keep each query
		// response under the Temporal size limit.
		err = workflow.SetQueryHandler(ctx, "module_completions", func(moduleName string, cursor int) (string, error) {
			return repl.GetModuleCompletions(moduleName, cursor)
		})
		if err != nil {
			updateFinalStatus(SessionStatusFailed)
			return fmt.Errorf("failed to set module completions query handler: %w", err)
		}

		// Self-insert session after query handlers are registered so queries are immediately available.
		if _, err := rr.insertREPLSessionFn(ctx, insertREPLSessionArgs{
			WorkflowID:   workflowID,
			RunID:        runID,
			UserID:       args.UserID,
			ClusterID:    args.ClusterID,
			DatacenterID: args.DatacenterID,
			SessionName:  args.SessionName,
			StartedAt:    startTime,
		}).Get(ctx); err != nil {
			workflow.GetLogger(ctx).Warn("Session tracking error",
				"operation", "insert_repl_session",
				"error", err)
		}

		// Signal channels for receiving messages and cancellation
		messageChannel := workflow.GetSignalChannel(ctx, messageSignalName)
		cancelChannel := workflow.GetSignalChannel(ctx, cancelSignalName)
		// Session timeout timer
		sessionTimer := workflow.NewTimer(ctx, sessionTimeout)
		// Track exit reason for final status
		var exitReason string
		// Main workflow loop with session timeout
		for {
			var cancel workflow.CancelFunc
			ctx, cancel = workflow.WithCancel(ctx)

			selector := workflow.NewSelector(ctx)

			// Handle incoming messages
			selector.AddReceive(messageChannel, func(c workflow.ReceiveChannel, more bool) {
				var raw json.RawMessage
				c.Receive(ctx, &raw)
				// Try to unmarshal as MessageSignal first (new format)
				var signal MessageSignal
				if err := json.Unmarshal(raw, &signal); err == nil && signal.Message != "" {
				} else {
					// Fall back to plain string (old format from replayed workflows)
					var message string
					if err := json.Unmarshal(raw, &message); err == nil && message != "" {
						signal = MessageSignal{
							Message:  message,
							SenderID: args.UserID,
						}
					} else {
						logger.Error("Failed to unmarshal message signal", "raw", string(raw))
						return
					}
				}

				// Add user message to chat
				replChat.AddUserMessage(signal.Message, signal.SenderID, workflow.Now(ctx))

				// Handle special commands
				if strings.HasPrefix(signal.Message, "!") {
					if err := handleCommand(ctx, logger, signal.Message, replChat, repl); err != nil {
						if err == errExitRequested {
							// Clean exit requested, end the workflow
							exitReason = SessionStatusCompleted
							cancel()
							return
						}
						// Log other errors but continue the REPL
						logger.Error("Error handling command", "error", err)
					}
				} else {
					// Pre-fetch any scripts referenced by top-level load() calls.
					// This must happen here — in the main workflow coroutine with ctx —
					// before executeCode spawns a workflow.Go goroutine. Calling an
					// activity inside that goroutine would block on the wrong context.
					prefetchLoadDeps(ctx, signal.Message, loadedScripts, rr, logger)
					executeCode(ctx, signal.Message, replChat, repl, logger, cancelChannel, rr)
				}
			})

			// Handle session timeout
			var timedOut bool
			selector.AddFuture(sessionTimer, func(f workflow.Future) {
				err := f.Get(ctx, nil)
				if err == nil {
					timedOut = true
					exitReason = SessionStatusTimedOut
					replChat.AddREPLMessage("Session timed out due to inactivity. Your environment state has been preserved. Send a message to continue.", workflow.Now(ctx))
					return
				}
			})

			// Wait for either message or timeout
			selector.Select(ctx)

			if ctx.Err() != nil || timedOut {
				break
			}
		}

		// Determine final status
		if exitReason == "" {
			if ctx.Err() != nil {
				exitReason = SessionStatusCancelled
			} else {
				exitReason = SessionStatusCompleted
			}
		}
		updateFinalStatus(exitReason)

		return nil
	}
}

// ExecutionResult represents the result of code execution
type ExecutionResult struct {
	Output  string                     `json:"output"`
	IsError bool                       `json:"is_error"`
	Events  []scriptworkflow.CellEvent `json:"events,omitempty"`
}

// prefetchLoadDeps parses code for top-level load() calls and resolves the full
// transitive dependency closure for each named script not already cached.
// Must be called from the main workflow coroutine so activities run with the
// correct ctx and are recorded in history.
func prefetchLoadDeps(ctx workflow.Context, code string, loadedScripts map[string]*scriptrt.Script, rr *REPLRunner, logger log.Logger) {
	names, err := scriptrt.ExtractLoadScriptNames("<input>", code)
	if err != nil {
		return
	}
	for _, name := range names {
		if _, ok := loadedScripts[name]; ok {
			continue
		}
		result, err := rr.resolveTransitiveLoadDepsFn(ctx, resolveTransitiveLoadDepsArgs{ScriptName: name}).Get(ctx)
		if err != nil {
			logger.Warn("Failed to resolve load() dependencies", "script", name, "error", err)
			continue
		}
		for _, s := range result.Scripts {
			loadedScripts[s.Name] = s
		}
	}
}

// handleCommand processes special commands
func handleCommand(
	ctx workflow.Context,
	logger log.Logger,
	command string,
	replChat *Chat,
	repl *scriptrt.REPLSession,
) error {
	switch command {
	case cmdHelp:
		helpText := `Available commands:
!help  - Show this help message
!clear - Clear the REPL environment (variables will be reset)
!exit  - Exit the REPL session
!env   - List all defined variables and functions

You can enter Starlark code directly to execute it.
Multiple statements are supported.`
		replChat.AddREPLMessage(helpText, workflow.Now(ctx))

	case cmdClear:
		repl.Reset()
		replChat.AddREPLMessage("Environment has been reset. All variables have been cleared.", workflow.Now(ctx))
	case cmdEnv:
		globals := repl.GetGlobalNames()
		replChat.AddREPLMessage("Environment variables:\n"+strings.Join(globals, "\n"), workflow.Now(ctx))
	case cmdExit:
		replChat.AddREPLMessage("Goodbye! Your REPL session is ending.", workflow.Now(ctx))
		return errExitRequested

	default:
		replChat.AddREPLMessage(fmt.Sprintf("Unknown command: %s. Type !help for available commands.", command), workflow.Now(ctx))
	}
	return nil
}

// executeCode executes code in the REPL session.
// rr is passed so that analysis hooks set on the runner during replay
// (see replayAndFilterCell) flow through to the cell execution thread.
func executeCode(
	ctx workflow.Context,
	code string,
	replChat *Chat,
	repl *scriptrt.REPLSession,
	logger log.Logger,
	cancelChannel workflow.ReceiveChannel,
	rr *REPLRunner,
) {
	// All executions are now treated as cancellable
	msgID := replChat.AddExecutingMessage(ctx, code, workflow.Now(ctx))

	// Create a child context that can be cancelled
	childCtx, cancel := workflow.WithCancel(ctx)
	defer cancel()

	// Create a promise for the code execution
	future, setter := workflow.NewFuture(childCtx)

	// Execute the code in a separate goroutine
	workflow.Go(childCtx, func(ctx workflow.Context) {
		threadMods := []scriptrt.ThreadModifier{
			scriptrt.WithTemporalThreadModifier(ctx),
		}

		// During replay, rr carries analysis hooks that write function call/return
		// events into the shared AnalysisLog (same mechanism as the main timeline).
		// CellAnalysisHooks are not needed: their events would be discarded by the
		// replayer and running both would double-invoke every function hook.
		//
		// During live execution, rr has no analysis hooks. CellAnalysisHooks capture
		// the events that get stored in ChatMessage.TimelineEvents — used by the
		// frontend to show the Timeline button and to compute the FilterByTimeRange
		// window when a timeline is later requested.
		var cellHooks *scriptworkflow.CellAnalysisHooks
		if rr.AnalysisFunctionHook != nil {
			threadMods = append(threadMods,
				scriptrt.WithFunctionHooks(rr.AnalysisFunctionHook),
				scriptrt.WithFunctionReturnHooks(rr.AnalysisFunctionReturnHook),
			)
		} else {
			cellHooks = scriptworkflow.NewCellAnalysisHooks()
			threadMods = append(threadMods,
				scriptrt.WithFunctionHooks(cellHooks.PreCallHook),
				scriptrt.WithFunctionReturnHooks(cellHooks.PostCallHook),
			)
		}

		val, output, err := repl.Execute(code,
			scriptrt.WithREPLThreadModifiers(threadMods...),
		)

		var events []scriptworkflow.CellEvent
		if cellHooks != nil {
			events = cellHooks.Events()
		}
		if err != nil {
			setter.Set(&ExecutionResult{
				Output:  fmt.Sprintf("%sError executing code: %s", output, err),
				IsError: true,
				Events:  events,
			}, nil)
			return
		}

		// Format output to include both value and output if needed
		if val != nil {
			if output == "" {
				output = val.String()
			}
		}
		setter.Set(&ExecutionResult{
			Output:  output,
			IsError: false,
			Events:  events,
		}, nil)
	})

	// Setup selector to handle either completion or cancellation
	selector := workflow.NewSelector(ctx)

	// Handle cancellation signal
	selector.AddReceive(cancelChannel, func(c workflow.ReceiveChannel, more bool) {
		var signal CancelSignal
		c.Receive(ctx, &signal)
		if signal.MessageID == msgID {
			cancel() // Cancel the child context
			replChat.UpdateExecutionCancelled(msgID, "Operation cancelled", workflow.Now(ctx))
		}
	})

	// Handle completion
	selector.AddFuture(future, func(f workflow.Future) {
		var result *ExecutionResult
		if err := f.Get(childCtx, &result); err != nil {
			if childCtx.Err() != nil {
				// Context was cancelled, don't update the result as it's already been updated
				return
			}
			var errorAt time.Time
			workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
				return time.Now()
			}).Get(&errorAt)
			replChat.UpdateExecutionResult(msgID, fmt.Sprintf("Error executing code: %s", err), true, errorAt, nil)
			return
		}
		if childCtx.Err() != nil {
			// Context was cancelled, don't update the result as it's already been updated
			return
		}
		var eventsJSON json.RawMessage
		if len(result.Events) > 0 {
			var err error
			eventsJSON, err = json.Marshal(result.Events)
			if err != nil {
				workflow.GetLogger(ctx).Error("failed to marshal cell events", "error", err)
			}
		}
		// Capture wall-clock completion time via SideEffect for deterministic replay.
		// workflow.Now(ctx) doesn't advance during synchronous Starlark execution
		// (e.g. sleep), so we use real time for accurate output timestamps.
		var completedAt time.Time
		workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
			return time.Now()
		}).Get(&completedAt)
		replChat.UpdateExecutionResult(msgID, result.Output, !result.IsError, completedAt, eventsJSON)
	})

	// Wait for either cancellation or completion
	selector.Select(ctx)
}

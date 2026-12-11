// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package orchestration

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// ControllerConfig keeps launch policy in the consuming module rather than in
// provider observations. A nil Runtime supports registration-only loading:
// bindings and handlers are registered without execution infrastructure.
type ControllerConfig struct {
	PollInterval     time.Duration
	ActivityTimeout  time.Duration
	IngestionTimeout time.Duration
	Runtime          *ControllerRuntime
}

// ControllerRuntime binds the shared controller to the module's infrastructure.
type ControllerRuntime struct {
	Graph            knowledge.Graph
	Store            store.Store
	Runs             *RunStore
	WorkflowExecutor *workflowexec.TenantExecutor
	ExecuteWorkflow  func(context.Context, core.WorkflowExecutionRequest) (client.WorkflowRun, error)
}

// Validate rejects negative durations and partially configured execution infrastructure.
func (config ControllerConfig) Validate() error {
	if config.PollInterval < 0 || config.ActivityTimeout < 0 || config.IngestionTimeout < 0 {
		return fmt.Errorf("controller timeouts and polling interval must not be negative")
	}
	if r := config.Runtime; r != nil {
		if r.Graph == nil || r.Store == nil || r.Runs == nil || r.Runs.db == nil || r.WorkflowExecutor == nil || r.ExecuteWorkflow == nil {
			return fmt.Errorf("controller runtime requires graph, store, run store, workflow executor, and execution function")
		}
	}
	return nil
}

func (config *ControllerConfig) applyDefaults() {
	if config.PollInterval == 0 {
		config.PollInterval = time.Minute
	}
	if config.ActivityTimeout == 0 {
		config.ActivityTimeout = 5 * time.Minute
	}
	if config.IngestionTimeout == 0 {
		config.IngestionTimeout = 5 * time.Minute
	}
}

func (c *Controller) requireRuntime(ctx context.Context) (*ControllerRuntime, error) {
	if _, err := runTenantUUID(ctx); err != nil {
		return nil, err
	}
	if c.config.Runtime == nil {
		return nil, fmt.Errorf("%s controller runtime is not configured", c.orchestrationType)
	}
	return c.config.Runtime, nil
}

func (c *Controller) pollWorkflowName() string {
	return c.orchestrationType + "/poll_fact_triggers"
}

// ScheduleSpecs returns declarations for the loader; construction never creates
// schedules or starts executions.
func (c *Controller) ScheduleSpecs(taskQueue string) []client.ScheduleOptions {
	if c.config.Runtime == nil {
		return nil
	}
	return []client.ScheduleOptions{{
		ID:   c.pollWorkflowName(),
		Spec: client.ScheduleSpec{Intervals: []client.ScheduleIntervalSpec{{Every: c.config.PollInterval}}},
		Action: &client.ScheduleWorkflowAction{
			ID: c.pollWorkflowName(), Workflow: c.pollWorkflowName(), TaskQueue: taskQueue,
		},
		Overlap: enums.SCHEDULE_OVERLAP_POLICY_SKIP,
	}}
}

type ingestionDecisionArgs struct {
	WorkflowID string
	RunID      string
	State      IngestionState
	Reason     string
}

// SetIngestionDecision schedules acceptance or skipping for the current workflow in
// this controller's orchestration type. The activity checks the deadline and
// atomically records the execution identity and decision. Identical retries
// preserve the committed decision; conflicting decisions are rejected.
func (c *Controller) SetIngestionDecision(ctx workflow.Context, state IngestionState, reason string) (*Run, error) {
	info := workflow.GetInfo(ctx)
	return c.setIngestionDecisionFn(ctx, ingestionDecisionArgs{
		WorkflowID: info.WorkflowExecution.ID, RunID: info.WorkflowExecution.RunID,
		State: state, Reason: reason,
	}).Get(ctx)
}

func (c *Controller) activitySetIngestionDecision(ctx context.Context, args ingestionDecisionArgs) (*Run, error) {
	runtime, err := c.requireRuntime(ctx)
	if err != nil {
		return nil, err
	}
	if args.State != Accepted && args.State != Skipped {
		return nil, temporal.NewNonRetryableApplicationError("workflow may only accept or skip admission", "invalid_admission", nil)
	}
	reason := strings.TrimSpace(args.Reason)
	if reason == "" {
		return nil, temporal.NewNonRetryableApplicationError("admission reason must not be empty", "invalid_admission", nil)
	}
	tx, err := runtime.Runs.db.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin ingestion transaction: %w", err)
	}
	defer tx.Rollback(ctx)
	runs := NewRunStore(tx)
	run, err := runs.GetForUpdate(ctx, c.orchestrationType, args.WorkflowID)
	if err != nil {
		if errors.Is(err, ErrRunNotFound) {
			return nil, temporal.NewNonRetryableApplicationError("orchestration run not found for the current workflow", "orchestration_run_not_found", err)
		}
		return nil, err
	}
	if run.IngestionState == Ingesting && !time.Now().Before(run.IngestionDeadline) {
		return nil, temporal.NewNonRetryableApplicationError("ingestion deadline expired", "ingestion_timeout", nil)
	}
	if _, err = runs.SetTemporalRunID(ctx, c.orchestrationType, args.WorkflowID, args.RunID); err != nil {
		if errors.Is(err, ErrRunConflict) {
			return nil, temporal.NewNonRetryableApplicationError("workflow execution conflicts with admission", "admission_conflict", err)
		}
		return nil, err
	}
	run, _, err = runs.TransitionIngestion(ctx, c.orchestrationType, args.WorkflowID, args.State, reason)
	if err != nil {
		if errors.Is(err, ErrRunConflict) {
			return nil, temporal.NewNonRetryableApplicationError("ingestion already has a different decision", "admission_conflict", err)
		}
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit ingestion transaction: %w", err)
	}
	return run, nil
}

func (c *Controller) reconcileFactTriggersWorkflow(ctx workflow.Context) error {
	_, err := c.reconcileFn(ctx, struct{}{}).Get(ctx)
	return err
}

func (c *Controller) activityReconcileFactTriggers(ctx context.Context, _ struct{}) (*struct{}, error) {
	return &struct{}{}, c.ReconcileFactTriggers(ctx)
}

// ReconcileFactTriggers confirms uncertain starts, checks ingestion deadlines,
// and polls each distinct provider selector once for all consuming registrations.
func (c *Controller) ReconcileFactTriggers(ctx context.Context) error {
	runtime, err := c.requireRuntime(ctx)
	if err != nil {
		return err
	}
	var errs []error
	if err = c.reconcileRuns(ctx); err != nil {
		errs = append(errs, err)
	}
	entrypoints, err := runtime.Store.GetLatestEntrypoints(ctx, scriptrt.EntrypointTypeOnFact)
	if err != nil {
		return errors.Join(append(errs, fmt.Errorf("load fact entrypoints: %w", err))...)
	}
	type queryResult struct {
		facts []*knowledge.Fact
		err   error
	}
	queries := make(map[string]queryResult)
	for _, entrypoint := range entrypoints {
		if entrypoint == nil || entrypoint.ScriptID() == uuid.Nil {
			errs = append(errs, fmt.Errorf("a persisted fact entrypoint is required"))
			continue
		}
		owner, ownerErr := scriptrt.GetEntrypointOpt[string](entrypoint, "orchestration_type")
		if ownerErr != nil {
			errs = append(errs, ownerErr)
			continue
		}
		if *owner != c.orchestrationType {
			continue
		}
		trigger, triggerErr := scriptrt.GetEntrypointOpt[Trigger](entrypoint, "opts")
		if triggerErr != nil {
			errs = append(errs, triggerErr)
			continue
		}
		if triggerErr = c.validateTrigger(*trigger); triggerErr != nil {
			errs = append(errs, triggerErr)
			continue
		}
		available, availableErr := c.launchAvailable(ctx, entrypoint)
		if availableErr != nil {
			errs = append(errs, availableErr)
			continue
		}
		if !available {
			continue
		}
		key, keyErr := factQueryKey(trigger.Fact)
		if keyErr != nil {
			errs = append(errs, keyErr)
			continue
		}
		result, queried := queries[key]
		if !queried {
			result.facts, result.err = c.queryFacts(ctx, *trigger)
			queries[key] = result
		}
		if result.err != nil {
			errs = append(errs, result.err)
			continue
		}
		for _, observation := range result.facts {
			if !factMatches(observation.Properties, trigger.Match) {
				continue
			}
			if err := validateFact(*trigger, observation); err != nil {
				errs = append(errs, fmt.Errorf("%s/%s fact %s: %w", entrypoint.ScriptName(), entrypoint.Name(), observation.SystemKey, err))
				continue
			}
			if _, launchErr := c.triggerFact(ctx, entrypoint, *trigger, observation); launchErr != nil {
				errs = append(errs, fmt.Errorf("%s/%s fact %s: %w", entrypoint.ScriptName(), entrypoint.Name(), observation.SystemKey, launchErr))
			}
		}
	}
	return errors.Join(errs...)
}

// triggerFact requires a tenant runtime, a persisted registration, and a matching,
// validated observation supplied by ReconcileFactTriggers.
// Only a new run or the successful claimant of a blocked retry may launch.
func (c *Controller) triggerFact(ctx context.Context, entrypoint *scriptrt.Entrypoint, trigger Trigger, fact *knowledge.Fact) (bool, error) {
	runtime := c.config.Runtime
	taskQueue := c.worker.TaskQueue()
	// Capturing workers register handlers without a process queue; dynamic
	// dispatch supplies the execution queue through its activity or HTTP context.
	if taskQueue == "" {
		if activity.IsActivity(ctx) {
			taskQueue = activity.GetInfo(ctx).TaskQueue
		} else if execution, ok := temporalutil.TemporalRuntimeContextFromContext(ctx); ok {
			taskQueue = execution.TaskQueue
		}
	}
	if strings.TrimSpace(taskQueue) == "" {
		return false, fmt.Errorf("controller execution task queue is required")
	}
	workflowID, err := c.workflowID(ctx, entrypoint, fact)
	if err != nil {
		return false, err
	}
	candidate := Run{
		OrchestrationType: c.orchestrationType, WorkflowID: workflowID,
		ScriptID: entrypoint.ScriptID(), ScriptName: entrypoint.ScriptName(),
		CallbackName: entrypoint.Name(), WorkflowName: entrypoint.WorkflowName(),
		Source: fact.System, Fact: trigger.FactName, SystemKey: fact.SystemKey,
		FactObservedAt:    fact.ValidFrom,
		IngestionDeadline: time.Now().Add(c.config.IngestionTimeout),
	}
	run, inserted, err := runtime.Runs.Insert(ctx, candidate)
	if err != nil {
		return false, err
	}
	if !inserted {
		if run.IngestionState != Blocked {
			return false, nil
		}
		candidate.ID, candidate.UpdatedAt = run.ID, run.UpdatedAt
		run, inserted, err = runtime.Runs.ClaimBlocked(ctx, candidate)
		if err != nil || !inserted {
			return false, err
		}
	}
	prepared, err := c.lifecycle.PrepareFactLaunch(ctx, entrypoint, trigger, fact, workflowID)
	if err != nil {
		return false, errors.Join(err, c.finishWithoutLaunch(ctx, run, IngestionFailed, "launch preparation failed"))
	}
	if prepared == nil {
		return false, c.finishWithoutLaunch(ctx, run, Skipped, "module skipped the fact")
	}
	if !time.Now().Before(run.IngestionDeadline) {
		return false, c.finishWithoutLaunch(ctx, run, IngestionTimeout, "ingestion decision deadline exceeded during launch preparation")
	}
	available, err := c.launchAvailable(ctx, entrypoint)
	if err != nil {
		return false, err
	}
	if !available {
		return false, c.blockLaunch(ctx, run, prepared, core.ErrEntrypointDisabled)
	}
	args := maps.Clone(prepared.Args)
	scriptID := entrypoint.ScriptID()
	req := core.WorkflowExecutionRequest{
		TaskQueue: taskQueue, ScriptName: run.ScriptName, ScriptID: &scriptID,
		WorkflowName: run.WorkflowName, WorkflowID: workflowID, Args: args,
		Options: []core.ExecuteWorkflowOption{
			core.WithAuthoritativeWorkflowID(),
			core.WithCreatedBy(c.orchestrationType + ".fact"),
			core.WithWorkflowIDReusePolicy(enums.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE),
			core.WithWorkflowIDConflictPolicy(enums.WORKFLOW_ID_CONFLICT_POLICY_FAIL),
		},
	}
	startCtx, cancel := context.WithDeadline(ctx, run.IngestionDeadline)
	defer cancel()
	if _, err = runtime.Runs.MarkLaunchAttempted(startCtx, c.orchestrationType, workflowID); err != nil {
		return false, err
	}
	execution, err := runtime.ExecuteWorkflow(startCtx, req)
	if err != nil {
		if errors.Is(err, core.ErrEntrypointDisabled) || errors.Is(err, core.ErrCircuitBreakerOpen) || errors.Is(err, core.ErrMaxConcurrencyExceeded) {
			return false, c.blockLaunch(ctx, run, prepared, err)
		}
		if uncertainStart(err) || errors.Is(err, core.ErrWorkflowAlreadyExists) {
			return false, err
		}
		_, _, transitionErr := runtime.Runs.TransitionIngestion(ctx, c.orchestrationType, workflowID, IngestionFailed, "workflow launch failed")
		reportErr := c.lifecycle.FactLaunchFailed(ctx, prepared, err)
		return false, errors.Join(err, transitionErr, reportErr)
	}
	return true, c.recordLaunched(ctx, run, prepared, execution)
}

func (c *Controller) launchAvailable(ctx context.Context, entrypoint *scriptrt.Entrypoint) (bool, error) {
	registration, err := c.config.Runtime.Store.GetWorkflow(ctx, entrypoint.ScriptName(), entrypoint.WorkflowName())
	if err != nil {
		return false, fmt.Errorf("load workflow registration: %w", err)
	}
	if registration == nil {
		return false, fmt.Errorf("workflow registration is missing")
	}
	return registration.DisabledAt == nil && registration.MaintenanceDisabledAt == nil, nil
}

func (c *Controller) finishWithoutLaunch(ctx context.Context, run *Run, state IngestionState, reason string) error {
	_, _, err := c.config.Runtime.Runs.TransitionIngestion(ctx, c.orchestrationType, run.WorkflowID, state, reason)
	return err
}

func (c *Controller) blockLaunch(ctx context.Context, run *Run, prepared *PreparedLaunch, cause error) error {
	_, blockErr := c.config.Runtime.Runs.MarkBlocked(ctx, run, cause.Error())
	reportErr := c.lifecycle.FactLaunchFailed(ctx, prepared, cause)
	return errors.Join(blockErr, reportErr)
}

func (c *Controller) recordLaunched(ctx context.Context, run *Run, prepared *PreparedLaunch, execution client.WorkflowRun) error {
	if execution == nil || execution.GetID() != run.WorkflowID || execution.GetRunID() == "" {
		return fmt.Errorf("executor did not confirm the requested workflow identity")
	}
	_, storeErr := c.config.Runtime.Runs.SetTemporalRunID(ctx, c.orchestrationType, run.WorkflowID, execution.GetRunID())
	reportErr := c.lifecycle.FactLaunchSucceeded(ctx, prepared, execution)
	return errors.Join(storeErr, reportErr)
}

func uncertainStart(err error) bool {
	var unavailable *serviceerror.Unavailable
	var deadline *serviceerror.DeadlineExceeded
	var canceled *serviceerror.Canceled
	var internal *serviceerror.Internal
	var alreadyStarted *serviceerror.WorkflowExecutionAlreadyStarted
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.As(err, &unavailable) || errors.As(err, &deadline) || errors.As(err, &canceled) ||
		errors.As(err, &internal) || errors.As(err, &alreadyStarted)
}

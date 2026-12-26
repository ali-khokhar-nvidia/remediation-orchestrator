// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptworkflow

import (
	"context"
	"fmt"
	"maps"
	"strings"
	"time"

	batchpb "go.temporal.io/api/batch/v1"
	commonpb "go.temporal.io/api/common/v1"
	workflowservicepb "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/wfutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type FeatureFlagSignalCallback func(ctx workflow.Context, flagName string, enabled bool, flagChangeReason string)

// FeatureFlagUpdateSignal represents a feature flag update signal.
// TenantUUID is empty for signals written before feature flag tenant scoping.
type FeatureFlagUpdateSignal struct {
	FlagName   string
	Enabled    bool
	TenantUUID string
}

// FeatureFlagUpdateSignalName is the Temporal signal name used to broadcast
// ambient feature flag updates to running workflows.
const FeatureFlagUpdateSignalName = "feature-flag-update"

// defaultTemporalNamespace is the namespace used by resolveTemporalNamespace when
// no namespace is supplied and the call isn't running inside an activity context.
// On shared Temporal clusters (e.g. DSX SBOM), cmd/maestro/app calls SetDefaultTemporalNamespace
// with the configured namespace so this package doesn't fall back to client.DefaultNamespace
// and route work into a foreign tenant's namespace.
var defaultTemporalNamespace = client.DefaultNamespace

// SetDefaultTemporalNamespace overrides the package-level namespace fallback used by
// resolveTemporalNamespace. Called once at startup from cmd/maestro/app with the configured
// Temporal namespace; empty input is treated as "use the SDK default".
func SetDefaultTemporalNamespace(ns string) {
	if ns == "" {
		defaultTemporalNamespace = client.DefaultNamespace
		return
	}
	defaultTemporalNamespace = ns
}

// StarlarkFunctionNameToDisableFunctionFlag returns the flag name that disables the given function.
// For module functions, the name should be in the format "module.function".
// For builtin functions, the name is just the function name.
// Returns: "disable_<name>"
func StarlarkFunctionNameToDisableFunctionFlag(functionName string) string {
	return "disable_" + functionName
}

// StarlarkFunctionNameToDisableModuleFlag returns the flag name that disables the module associated
// with the given function. If the Starlark function name corresponds to a builtin function, then this
// function returns False as it's second return value, to indicate that there is no such flag.
// For module functions, the name should be in the format "module.function".
// For builtin functions, the name is just the function name.
// Returns: "disable_<modulename>.*"
func StarlarkFunctionNameToDisableModuleFlag(functionName string) (string, bool) {
	moduleName, _, hasPeriod := strings.Cut(functionName, ".")
	if !hasPeriod {
		return "", false
	}
	return fmt.Sprintf("disable_%s.*", moduleName), true
}

// Types used by activities and signaling operations
type (
	// StartBatchSignalArgs are the inputs required to start a batch signal
	StartBatchSignalArgs struct {
		FlagName           string
		Enabled            bool
		ExcludeWorkflowIDs []string
		// Namespace is optional. If empty, falls back to activity context namespace,
		// then to client.DefaultNamespace.
		Namespace string
	}
	StartBatchSignalResult struct {
		JobID string
	}
)

// ambientFlags are the feature flags of one run, and the names that batch signals may not change.
type ambientFlags struct {
	enabled map[string]bool
	locked  map[string]struct{}
}

type ambientFlagsContextKey struct{}

// WithAmbientFeatureFlags gives the run that ctx belongs to its own feature flags, none at first. What runs
// a script calls it once, right after scriptrt.WithRun.
func WithAmbientFeatureFlags(ctx workflow.Context) workflow.Context {
	flags := &ambientFlags{enabled: make(map[string]bool), locked: make(map[string]struct{})}
	return workflow.WithValue(ctx, ambientFlagsContextKey{}, flags)
}

func ambientFlagsFor(ctx workflow.Context) (*ambientFlags, error) {
	flags, ok := ctx.Value(ambientFlagsContextKey{}).(*ambientFlags)
	if !ok {
		return nil, scriptrt.ErrNoRun
	}
	return flags, nil
}

// initializeFeatureFlags gives the run its first feature flags.
func initializeFeatureFlags(ctx workflow.Context, flags map[string]bool, afterFlagChange ...FeatureFlagSignalCallback) error {
	ambient, err := ambientFlagsFor(ctx)
	if err != nil {
		return fmt.Errorf("cannot initialize feature flags: %w", err)
	}
	for flagName, flagValue := range wfutil.Iterate(flags) {
		ambient.enabled[flagName] = flagValue
		v := workflow.GetVersion(ctx, "ambient-feature-flag-metrics", workflow.DefaultVersion, 2)
		if v != workflow.DefaultVersion {
			for _, callback := range afterFlagChange {
				callback(ctx, flagName, flagValue, "initialize")
			}
		}
	}
	return nil
}

func startFeatureFlagListener(ctx workflow.Context, afterFlagChange ...FeatureFlagSignalCallback) error {
	ambient, err := ambientFlagsFor(ctx)
	if err != nil {
		return fmt.Errorf("cannot start feature flag listener: %w", err)
	}

	workflow.Go(ctx, func(ctx workflow.Context) {
		listenForFeatureFlagUpdates(ctx, ambient, afterFlagChange...)
	})

	return nil
}

func listenForFeatureFlagUpdates(ctx workflow.Context, ambient *ambientFlags, afterFlagChange ...FeatureFlagSignalCallback) {
	signalChan := workflow.GetSignalChannel(ctx, FeatureFlagUpdateSignalName)
	selector := workflow.NewSelector(ctx)

	selector.AddReceive(signalChan, func(c workflow.ReceiveChannel, more bool) {
		var update FeatureFlagUpdateSignal
		c.Receive(ctx, &update)

		workflowTenantUUID := tenantcontext.FromWorkflowContext(ctx)
		// no-op for tenant mismatch
		if !featureFlagSignalTenantMatchesWorkflow(workflowTenantUUID, update.TenantUUID) {
			workflow.GetLogger(ctx).Info("Ignoring feature flag signal: tenant mismatch",
				"flagName", update.FlagName,
				"enabled", update.Enabled,
				"workflowTenantUUID", workflowTenantUUID,
				"signalTenantUUID", update.TenantUUID)
			return
		}

		if _, locked := ambient.locked[update.FlagName]; locked {
			workflow.GetLogger(ctx).Info("Ignoring feature flag signal: flag is locked by workflow",
				"flagName", update.FlagName,
				"enabled", update.Enabled)
			return
		}

		ambient.enabled[update.FlagName] = update.Enabled

		workflow.GetLogger(ctx).Info("Updated feature flag via signal",
			"flagName", update.FlagName,
			"enabled", update.Enabled)
		for _, callback := range afterFlagChange {
			callback(ctx, update.FlagName, update.Enabled, "update")
		}
	})

	for {
		selector.Select(ctx)
	}
}

// SetupAmbientFeatureFlags initializes the ambient feature flags of the run and starts
// a listener for subsequent updates. If afterFlagChange callbacks are specified,
// they are invoked after each flag is initialized and after each signal is applied.
func SetupAmbientFeatureFlags(ctx workflow.Context, flags map[string]bool, afterFlagChange ...FeatureFlagSignalCallback) error {
	v := workflow.GetVersion(ctx, "ambient-feature-flags", workflow.DefaultVersion, 3)
	if v != workflow.DefaultVersion {
		if err := initializeFeatureFlags(ctx, flags, afterFlagChange...); err != nil {
			return err
		}
		if err := startFeatureFlagListener(ctx, afterFlagChange...); err != nil {
			return err
		}
	}
	return nil
}

// HasAmbientFeatureFlags reports whether ctx has the feature flags that WithAmbientFeatureFlags gives a run
func HasAmbientFeatureFlags(ctx workflow.Context) bool {
	_, err := ambientFlagsFor(ctx)
	return err == nil
}

// resolveTemporalNamespace resolves the namespace using a fallback chain:
// passed value > activity context namespace > HTTP request Temporal runtime context > configured default.
func resolveTemporalNamespace(ctx context.Context, namespace string) string {
	if namespace != "" {
		return namespace
	}

	if activity.IsActivity(ctx) {
		return activity.GetInfo(ctx).WorkflowNamespace
	}

	if rtc, ok := temporalutil.TemporalRuntimeContextFromContext(ctx); ok && rtc.Namespace != "" {
		return rtc.Namespace
	}

	return defaultTemporalNamespace
}

func featureFlagUpdateSignalForContext(ctx context.Context, flagName string, enabled bool) FeatureFlagUpdateSignal {
	return FeatureFlagUpdateSignal{
		FlagName:   flagName,
		Enabled:    enabled,
		TenantUUID: tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID).String(),
	}
}

func featureFlagSignalTenantMatchesWorkflow(workflowTenantUUID, signalTenantUUID string) bool {
	// Ensure backward compatibility for old payloads/histories.
	if signalTenantUUID == "" {
		return true
	}
	if workflowTenantUUID == "" {
		workflowTenantUUID = tenant.DefaultTenantUUID.String()
	}
	return workflowTenantUUID == signalTenantUUID
}

func visibilityQueryStringLiteral(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

func buildFeatureFlagBatchVisibilityQuery(ctx context.Context, excludeWorkflowIDs []string) string {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID).String()
	tenantUUIDLiteral := visibilityQueryStringLiteral(tenantUUID)

	tenantClause := fmt.Sprintf("TenantUUID = %s", tenantUUIDLiteral)
	if tenantUUID == tenant.DefaultTenantUUID.String() {
		tenantClause = fmt.Sprintf("(TenantUUID = %s OR TenantUUID IS NULL)", tenantUUIDLiteral)
	}

	visibilityQuery := fmt.Sprintf(
		"WorkflowType = %s AND ExecutionStatus = 'Running' AND %s",
		visibilityQueryStringLiteral(core.ScriptWorkflowName),
		tenantClause,
	)

	if len(excludeWorkflowIDs) > 0 {
		excludeClauses := make([]string, 0, len(excludeWorkflowIDs))
		for _, id := range excludeWorkflowIDs {
			excludeClauses = append(excludeClauses, fmt.Sprintf("WorkflowId != %s", visibilityQueryStringLiteral(id)))
		}
		visibilityQuery = fmt.Sprintf("(%s) AND (%s)", visibilityQuery, strings.Join(excludeClauses, " AND "))
	}
	return visibilityQuery
}

// StartBatchAmbientFeatureFlagSignal starts a Temporal Batch Signal operation to broadcast the feature flag update.
// Must be called from an activity context; provide the Temporal client explicitly.
func StartBatchAmbientFeatureFlagSignal(ctx context.Context, temporalClient client.Client, args StartBatchSignalArgs) (*StartBatchSignalResult, error) {
	p, err := converter.GetDefaultDataConverter().ToPayloads(featureFlagUpdateSignalForContext(ctx, args.FlagName, args.Enabled))
	if err != nil {
		return nil, fmt.Errorf("failed to encode signal payload: %w", err)
	}

	visibilityQuery := buildFeatureFlagBatchVisibilityQuery(ctx, args.ExcludeWorkflowIDs)

	jobID := fmt.Sprintf("signal-feature-flag-batch-%s-%v-%d", args.FlagName, args.Enabled, time.Now().UnixNano())

	op := &batchpb.BatchOperationSignal{
		Signal: FeatureFlagUpdateSignalName,
		Input:  &commonpb.Payloads{Payloads: p.Payloads},
	}

	req := &workflowservicepb.StartBatchOperationRequest{
		Namespace:       resolveTemporalNamespace(ctx, args.Namespace),
		JobId:           jobID,
		Operation:       &workflowservicepb.StartBatchOperationRequest_SignalOperation{SignalOperation: op},
		VisibilityQuery: visibilityQuery,
		Reason:          fmt.Sprintf("feature flag %s set to %v", args.FlagName, args.Enabled),
	}

	if _, err := temporalClient.WorkflowService().StartBatchOperation(ctx, req); err != nil {
		return nil, fmt.Errorf("failed to start batch operation: %w", err)
	}

	return &StartBatchSignalResult{JobID: jobID}, nil
}

// GetAmbientFeatureFlag returns the run's value of a feature flag, false when it has none.
func GetAmbientFeatureFlag(ctx workflow.Context, flagName string) (bool, error) {
	flags, err := ambientFlagsFor(ctx)
	if err != nil {
		return false, fmt.Errorf("cannot get feature flags: %w", err)
	}
	return flags.enabled[flagName], nil
}

// GetAllAmbientFeatureFlags returns a copy of the run's feature flags.
func GetAllAmbientFeatureFlags(ctx workflow.Context) map[string]bool {
	flags, err := ambientFlagsFor(ctx)
	if err != nil {
		return nil
	}
	return maps.Clone(flags.enabled)
}

// SetAmbientFeatureFlag changes the run's value of a feature flag.
func SetAmbientFeatureFlag(ctx workflow.Context, flagName string, enabled bool) error {
	flags, err := ambientFlagsFor(ctx)
	if err != nil {
		return fmt.Errorf("cannot set feature flags: %w", err)
	}
	flags.enabled[flagName] = enabled
	return nil
}

// LockAmbientFeatureFlag locks a flag in the calling workflow, preventing batch signals from overwriting it.
func LockAmbientFeatureFlag(ctx workflow.Context, flagName string) error {
	flags, err := ambientFlagsFor(ctx)
	if err != nil {
		return fmt.Errorf("cannot lock feature flag: %w", err)
	}
	flags.locked[flagName] = struct{}{}
	return nil
}

// UnlockAmbientFeatureFlag unlocks a flag in the calling workflow, allowing batch signals to update it again.
func UnlockAmbientFeatureFlag(ctx workflow.Context, flagName string) error {
	flags, err := ambientFlagsFor(ctx)
	if err != nil {
		return fmt.Errorf("cannot unlock feature flag: %w", err)
	}
	delete(flags.locked, flagName)
	return nil
}

// UnlockAllAmbientFeatureFlags unlocks all flags in the calling workflow, allowing batch signals to update them again.
func UnlockAllAmbientFeatureFlags(ctx workflow.Context) error {
	flags, err := ambientFlagsFor(ctx)
	if err != nil {
		return fmt.Errorf("cannot unlock feature flags: %w", err)
	}
	clear(flags.locked)
	return nil
}

// SignalAmbientFeatureFlagInWorkflow sends a feature flag update signal to a specific workflow.
// This is a convenience wrapper around client.SignalWorkflow that uses the
// proper signal name and type.
func SignalAmbientFeatureFlagInWorkflow(ctx context.Context, temporalClient client.Client, workflowID, runID, flagName string, enabled bool) error {
	return temporalClient.SignalWorkflow(ctx, workflowID, runID, FeatureFlagUpdateSignalName, featureFlagUpdateSignalForContext(ctx, flagName, enabled))
}

// QueryAmbientFeatureFlag queries a running workflow for the value of a specific ambient feature flag.
func QueryAmbientFeatureFlag(ctx context.Context, temporalClient client.Client, workflowID, runID, flagName string) (bool, error) {
	q, err := temporalClient.QueryWorkflow(ctx, workflowID, runID, "ambient_flag", flagName)
	if err != nil {
		return false, fmt.Errorf("query ambient_flag %q: %w", flagName, err)
	}
	var val bool
	if err := q.Get(&val); err != nil {
		return false, fmt.Errorf("decode ambient_flag %q: %w", flagName, err)
	}
	return val, nil
}

// QueryAllAmbientFeatureFlags queries a running workflow for all ambient feature flag values.
func QueryAllAmbientFeatureFlags(ctx context.Context, temporalClient client.Client, workflowID, runID string) (map[string]bool, error) {
	q, err := temporalClient.QueryWorkflow(ctx, workflowID, runID, "all_ambient_flags")
	if err != nil {
		return nil, fmt.Errorf("query all_ambient_flags: %w", err)
	}
	var flags map[string]bool
	if err := q.Get(&flags); err != nil {
		return nil, fmt.Errorf("decode all_ambient_flags: %w", err)
	}
	return flags, nil
}

func CreateAmbientFeatureFlagHook() scriptrt.FunctionHook {
	return func(ctx workflow.Context, functionName string, _ starlark.Tuple, _ []starlark.Tuple, _ string) error {
		var interceptorErr error
		functionDisableFlagName := StarlarkFunctionNameToDisableFunctionFlag(functionName)
		moduleDisableFlagName, isModuleFunc := StarlarkFunctionNameToDisableModuleFlag(functionName)
		_ = workflow.Await(ctx, func() bool {
			moduleDisabled := false
			if isModuleFunc {
				var err error
				moduleDisabled, err = GetAmbientFeatureFlag(ctx, moduleDisableFlagName)
				if err != nil {
					interceptorErr = err
					return true // ambient flags not available; skip gating, set error
				}
			}

			specificFunctionDisabled, err := GetAmbientFeatureFlag(ctx, functionDisableFlagName)
			if err != nil {
				interceptorErr = err
				return true // ambient flags not available; skip gating, set error
			}

			functionDisabled := moduleDisabled || specificFunctionDisabled
			return !functionDisabled // proceed when flag is disabled (false)
		})
		return interceptorErr
	}
}

// RegisterAmbientFeatureFlagQueries registers standard queries related to ambient feature flags
// on the provided workflow context. These include:
// - "has_ambient_flags": returns whether the run has ambient flags
// - "ambient_flag": returns the value of a specific ambient flag by name
// Callers can use this to expose a consistent query surface across workflows that
// enable ambient feature flags.
func RegisterAmbientFeatureFlagQueries(ctx workflow.Context) error {
	if err := workflow.SetQueryHandler(ctx, "has_ambient_flags", func() (bool, error) {
		return HasAmbientFeatureFlags(ctx), nil
	}); err != nil {
		return fmt.Errorf("failed to set has_ambient_flags query handler: %w", err)
	}

	if err := workflow.SetQueryHandler(ctx, "ambient_flag", func(name string) (bool, error) {
		return GetAmbientFeatureFlag(ctx, name)
	}); err != nil {
		return fmt.Errorf("failed to set ambient_flag query handler: %w", err)
	}

	if err := workflow.SetQueryHandler(ctx, "all_ambient_flags", func() (map[string]bool, error) {
		return GetAllAmbientFeatureFlags(ctx), nil
	}); err != nil {
		return fmt.Errorf("failed to set all_ambient_flags query handler: %w", err)
	}

	return nil
}

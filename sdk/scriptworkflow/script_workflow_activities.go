// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptworkflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.temporal.io/sdk/activity"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantstore"
)

// DynamicConfigFetcher fetches dynamic module configuration for a tenant. A
// non-zero configRef pins a specific config version (used by onboarding smoke
// tests to validate a draft config); a zero configRef resolves the tenant's
// active config. The snapshot names the version it holds, and is empty when
// the tenant has no active config.
type DynamicConfigFetcher func(ctx context.Context, tenantID string, configRef tenant.ConfigRef) (tenant.ConfigSnapshot, error)

// ConfigSnapshotGetter reads a tenant's active or pinned config version.
type ConfigSnapshotGetter interface {
	GetDynamicConfigSnapshot(ctx context.Context, tenantID string) (*tenant.ConfigSnapshot, error)
	GetDynamicConfigSnapshotByRef(ctx context.Context, tenantID string, ref tenant.ConfigRef) (*tenant.ConfigSnapshot, error)
}

// NewDynamicConfigFetcher returns a fetcher that reads the pinned version for
// a non-zero ref and the active version otherwise. A tenant without an active
// config gets an empty snapshot, so its runs keep the process runtime.
func NewDynamicConfigFetcher(snapshots ConfigSnapshotGetter) DynamicConfigFetcher {
	return func(ctx context.Context, tenantID string, ref tenant.ConfigRef) (tenant.ConfigSnapshot, error) {
		var snapshot *tenant.ConfigSnapshot
		var err error
		if ref.IsZero() {
			snapshot, err = snapshots.GetDynamicConfigSnapshot(ctx, tenantID)
			if errors.Is(err, tenantstore.ErrConfigNotFound) {
				return tenant.ConfigSnapshot{}, nil
			}
		} else {
			snapshot, err = snapshots.GetDynamicConfigSnapshotByRef(ctx, tenantID, ref)
		}
		if err != nil {
			return tenant.ConfigSnapshot{}, err
		}
		return *snapshot, nil
	}
}

type scriptWorkflowActivities struct {
	maestro                  *core.Maestro
	store                    store.Store
	workflowLogsBaseURL      string
	featureFlagSignalCounter metric.Int64Counter
	dynamicConfigFetcher     DynamicConfigFetcher
}

const (
	getScriptName            = "get-script"
	getLatestScriptName      = "get-latest-script"
	selectScriptVersion      = "select_script_version"
	resolveDependencyScripts = "resolve_dependency_scripts"
)

type (
	getScriptFromIDArgs struct {
		ID uuid.UUID
	}
	getScriptFromIDResult struct {
		Script *scriptrt.Script
	}
)

func (swa *scriptWorkflowActivities) getScriptFromID(ctx context.Context, args getScriptFromIDArgs) (*getScriptFromIDResult, error) {
	script, err := swa.store.GetScript(ctx, args.ID)
	if err != nil {
		return nil, err
	}
	return &getScriptFromIDResult{Script: script}, nil
}

type (
	getLatestScriptArgs struct {
		Name string
	}
	getLatestScriptResult struct {
		Script *scriptrt.Script
	}
)

func (swa *scriptWorkflowActivities) getLatestScript(ctx context.Context, args getLatestScriptArgs) (*getLatestScriptResult, error) {
	script, err := swa.store.GetLatestVersionOfScript(ctx, args.Name)
	if err != nil {
		return nil, err
	}
	return &getLatestScriptResult{Script: script}, nil
}

type (
	resolveDependencyScriptsArgs struct {
		RootScriptID uuid.UUID
	}
	resolveDependencyScriptsResult struct {
		// DependencyScripts maps load() script name -> dependency script version.
		// This set contains the full transitive dependency closure of the root script (excluding the root).
		DependencyScripts map[string]*scriptrt.Script
		Resolutions       []scriptrt.DependencyResolution
	}
)

func (swa *scriptWorkflowActivities) resolveDependencyScripts(ctx context.Context, args resolveDependencyScriptsArgs) (*resolveDependencyScriptsResult, error) {
	root, err := swa.store.GetScript(ctx, args.RootScriptID)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch root script %s: %w", args.RootScriptID, err)
	}

	deps, resolutions, err := scriptrt.ResolveLoadDependencyScriptsWithResolutions(ctx, swa.store, root)
	if err != nil {
		return nil, err
	}

	return &resolveDependencyScriptsResult{
		DependencyScripts: deps,
		Resolutions:       resolutions,
	}, nil
}

type (
	getAllFeatureFlagsFromStoreArgs   struct{}
	getAllFeatureFlagsFromStoreResult struct {
		Flags map[string]bool
	}
)

func (swa *scriptWorkflowActivities) getAllFeatureFlagsFromStore(ctx context.Context, _ getAllFeatureFlagsFromStoreArgs) (*getAllFeatureFlagsFromStoreResult, error) {
	flags, err := swa.store.GetAllFeatureFlags(ctx)
	if err != nil {
		return nil, err
	}
	return &getAllFeatureFlagsFromStoreResult{Flags: flags}, nil
}

type (
	printWorkflowLogsUrlArgs struct {
		WorkflowID string
		RunID      string
		StartTime  time.Time
	}
	printWorkflowLogsUrlResult struct {
		WorkflowLogsURL string
	}
)

func GenerateWorkflowLogsUrl(workflowLogsBaseURL string, workflowID string, runID string, startTime time.Time) string {
	return fmt.Sprintf("%s&var-WorkflowID=%s&var-RunID=%s&from=%d&to=now", workflowLogsBaseURL, workflowID, runID, startTime.UnixMilli())
}

func (swa *scriptWorkflowActivities) printWorkflowLogsUrl(ctx context.Context, args printWorkflowLogsUrlArgs) (*printWorkflowLogsUrlResult, error) {
	url := GenerateWorkflowLogsUrl(swa.workflowLogsBaseURL, args.WorkflowID, args.RunID, args.StartTime)
	return &printWorkflowLogsUrlResult{WorkflowLogsURL: url}, nil
}

type (
	selfInsertWorkflowRunArgs struct {
		WorkflowID    string
		RunID         string
		StartTime     time.Time
		ScriptArgs    *core.ScriptWorkflowArgs
		PreviousRunID *string
	}
	selfInsertWorkflowRunResult struct {
		Success bool
	}
)

func (swa *scriptWorkflowActivities) selfInsertWorkflowRun(ctx context.Context, args selfInsertWorkflowRunArgs) (*selfInsertWorkflowRunResult, error) {
	// Extract basic metadata from script args
	var scriptName string
	if args.ScriptArgs.ScriptName != "" {
		scriptName = args.ScriptArgs.ScriptName
	} else {
		scriptName = "pending-analysis" // Will be populated during analysis
	}

	// Marshal execution metadata
	executionMetadata, err := json.Marshal(map[string]interface{}{
		"cluster_id":    args.ScriptArgs.ClusterID,
		"datacenter_id": args.ScriptArgs.DatacenterID,
		"function_name": args.ScriptArgs.FunctionName,
		"function_args": args.ScriptArgs.FunctionArgs,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to marshal execution metadata: %w", err)
	}

	// Insert the workflow run - only sets initial fields, never overwrites analysis data
	_, err = swa.store.InsertWorkflowRun(
		ctx,
		args.WorkflowID,
		args.RunID,
		scriptName,
		json.RawMessage(executionMetadata),
		args.StartTime,
		args.PreviousRunID,
		args.ScriptArgs.SkipIndexing,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to insert workflow run: %w", err)
	}

	if !args.ScriptArgs.SkipIndexing {
		if err := temporalutil.InsertRunFromTemporal(ctx, activity.GetClient(ctx), swa.store, args.WorkflowID, args.RunID); err != nil {
			return nil, fmt.Errorf("failed to insert temporal workflow run: %w", err)
		}
	}

	return &selfInsertWorkflowRunResult{Success: true}, nil
}

type (
	selfCompleteSkipIndexingWorkflowRunArgs struct {
		WorkflowID  string
		RunID       string
		CompletedAt time.Time
	}
	selfCompleteSkipIndexingWorkflowRunResult struct {
		Success bool
	}
)

func (swa *scriptWorkflowActivities) selfCompleteSkipIndexingWorkflowRun(ctx context.Context, args selfCompleteSkipIndexingWorkflowRunArgs) (*selfCompleteSkipIndexingWorkflowRunResult, error) {
	if swa.store == nil {
		return &selfCompleteSkipIndexingWorkflowRunResult{}, nil
	}
	if err := swa.store.UpdateSkippedWorkflowRunCompletedAt(ctx, args.WorkflowID, args.RunID, args.CompletedAt); err != nil {
		return nil, fmt.Errorf("failed to update skipped workflow run completion: %w", err)
	}
	return &selfCompleteSkipIndexingWorkflowRunResult{Success: true}, nil
}

type (
	updateWorkflowRunScriptIDArgs struct {
		WorkflowID string
		RunID      string
		ScriptID   uuid.UUID
	}
	updateWorkflowRunScriptIDResult struct{}
)

func (swa *scriptWorkflowActivities) updateWorkflowRunScriptID(ctx context.Context, args updateWorkflowRunScriptIDArgs) (*updateWorkflowRunScriptIDResult, error) {
	// Only update script_id field, preserving all other fields (including status)
	err := swa.store.UpdateWorkflowRunScriptID(ctx, args.WorkflowID, args.RunID, args.ScriptID)
	if err != nil {
		return nil, fmt.Errorf("failed to update workflow run script ID: %w", err)
	}

	return &updateWorkflowRunScriptIDResult{}, nil
}

type (
	recordFeatureFlagSignalArgs struct {
		FlagName     string
		Enabled      bool
		ClusterID    string
		DatacenterID string
		Reason       string
	}
	recordFeatureFlagSignalResult struct{}
)

// recordFeatureFlagSignal records a metric when a feature flag signal is applied to TLS.
func (swa *scriptWorkflowActivities) recordFeatureFlagSignal(ctx context.Context, args recordFeatureFlagSignalArgs) (*recordFeatureFlagSignalResult, error) {
	if swa.featureFlagSignalCounter == nil {
		// Counter not initialized, skip recording
		return &recordFeatureFlagSignalResult{}, nil
	}

	attrs := []attribute.KeyValue{
		attribute.String("flag_name", args.FlagName),
		attribute.String("enabled", fmt.Sprintf("%t", args.Enabled)),
	}
	if args.ClusterID != "" {
		attrs = append(attrs, attribute.String("cluster_id", args.ClusterID))
	}
	if args.DatacenterID != "" {
		attrs = append(attrs, attribute.String("datacenter_name", args.DatacenterID))
	}
	if args.Reason != "" {
		attrs = append(attrs, attribute.String("reason", args.Reason))
	}

	swa.featureFlagSignalCounter.Add(ctx, 1, metric.WithAttributes(attrs...))
	return &recordFeatureFlagSignalResult{}, nil
}

type (
	printArgs struct {
		Message string
	}
	printResult struct {
		Message string
	}
)

// This activity exists just to have a 'print' activity in Temporal event log
func (swa *scriptWorkflowActivities) print(ctx context.Context, args printArgs) (*printResult, error) {
	l := activity.GetLogger(ctx)
	l.Info(args.Message)
	return &printResult{Message: args.Message}, nil
}

type (
	getDynamicConfigArgs struct {
		TenantID  string
		ConfigRef tenant.ConfigRef
	}
	getDynamicConfigResult struct {
		ConfigTOML string
		// ConfigRef is the config version the TOML came from. It is zero in
		// results recorded before it was added.
		ConfigRef tenant.ConfigRef
	}
)

func (swa *scriptWorkflowActivities) getDynamicConfig(ctx context.Context, args getDynamicConfigArgs) (*getDynamicConfigResult, error) {
	if swa.dynamicConfigFetcher == nil {
		return &getDynamicConfigResult{}, nil
	}
	snapshot, err := swa.dynamicConfigFetcher(ctx, args.TenantID, args.ConfigRef)
	if err != nil {
		return nil, err
	}
	return &getDynamicConfigResult{ConfigTOML: snapshot.ConfigTOML, ConfigRef: snapshot.ConfigRef}, nil
}

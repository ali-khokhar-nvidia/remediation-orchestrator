// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package moduleloader

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	temporalmod "github.com/dsx-ai-factory/remediation-orchestrator/modules/temporal"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

const (
	SyncModuleSchedulesScheduleID         = "moduleloader_sync_module_schedules"
	syncModuleSchedulesWorkflowName       = "moduleloader/sync_module_schedules"
	syncTenantModuleSchedulesWorkflowName = "moduleloader/sync_tenant_module_schedules"
	moduleScheduleCreatedByKey            = "moduleloader.schedule"
	syncMaterializedViewSchedulesVersion  = "moduleloader_sync_materialized_view_schedules"
	suspendedTenantPruneWindow            = 7 * 24 * time.Hour
)

// defaultTenantScheduleFallback is a temporary opt-in for modules whose schedules
// are required under default-tenant dynamic loading. Remove this hook when that
// path honors ordinary ScheduleProvider declarations.
type defaultTenantScheduleFallback interface {
	core.ScheduleProvider
	DefaultTenantScheduleFallback() bool
}

type moduleScheduleSyncActivities struct {
	tenantStore             tenantstore.TenantStore
	dcg                     DynamicConfigGetter
	w                       worker.Worker
	store                   store.Store
	rt                      *scriptrt.Runtime
	staticModules           *scriptrt.Modules
	tenantWorkflowExecutor  *workflowexec.TenantExecutor
	materializedViewManager *core.MaterializedViewManager
	dynamicLoading          bool
	opts                    []DynamicDefinitionOption
	skips                   *skipReporter
}

type (
	listScheduleTenantsArgs   struct{}
	listScheduleTenantsResult struct {
		Tenants []moduleScheduleTenantInfo `json:"tenants"`
	}
	moduleScheduleTenantInfo struct {
		UUID      string `json:"uuid"`
		ID        string `json:"id"`
		PruneOnly bool   `json:"prune_only"`
	}
)

func (a *moduleScheduleSyncActivities) listScheduleTenants(ctx context.Context, _ listScheduleTenantsArgs) (*listScheduleTenantsResult, error) {
	if a.tenantStore == nil {
		return &listScheduleTenantsResult{
			Tenants: []moduleScheduleTenantInfo{{
				UUID: tenant.DefaultTenantUUID.String(),
				ID:   tenant.DefaultTenantID,
			}},
		}, nil
	}

	// Active tenants reconcile their desired schedules. A bounded retry window
	// gives suspended tenants repeated cleanup attempts without permanently
	// adding one child workflow per historical tenant to every reconciliation.
	activeStatus := tenantstore.TenantStatusActive
	activeTenants, err := a.tenantStore.List(ctx, &tenantstore.TenantFilter{Status: &activeStatus})
	if err != nil {
		return nil, fmt.Errorf("couldn't list active tenants: %w", err)
	}
	suspendedStatus := tenantstore.TenantStatusSuspended
	suspendedUpdatedAtOrAfter := time.Now().Add(-suspendedTenantPruneWindow)
	suspendedTenants, err := a.tenantStore.List(ctx, &tenantstore.TenantFilter{
		Status:           &suspendedStatus,
		UpdatedAtOrAfter: &suspendedUpdatedAtOrAfter,
	})
	if err != nil {
		return nil, fmt.Errorf("couldn't list suspended tenants: %w", err)
	}

	result := make([]moduleScheduleTenantInfo, 0, len(activeTenants)+len(suspendedTenants))
	appendTenants := func(tenants []*tenantstore.Tenant, pruneOnly bool) {
		for _, t := range tenants {
			info := moduleScheduleTenantInfo{UUID: t.UUID.String(), PruneOnly: pruneOnly}
			if t.ID != nil {
				info.ID = *t.ID
			}
			result = append(result, info)
		}
	}
	appendTenants(activeTenants, false)
	appendTenants(suspendedTenants, true)
	return &listScheduleTenantsResult{Tenants: result}, nil
}

type (
	updateModuleSchedulesArgs struct {
		TenantUUID string `json:"tenant_uuid"`
		TenantID   string `json:"tenant_id"`
		PruneOnly  bool   `json:"prune_only"`
	}
	updateModuleSchedulesResult struct {
		DesiredScheduleIDs           []string                      `json:"desired_schedule_ids"`
		UpdatedScheduleIDs           []string                      `json:"updated_schedule_ids"`
		DeletedScheduleIDs           []string                      `json:"deleted_schedule_ids"`
		EntrypointScopes             []entrypointScheduleScope     `json:"entrypoint_scopes,omitempty"`
		SkipStaleScheduleCleanup     bool                          `json:"skip_stale_schedule_cleanup"`
		Errors                       []string                      `json:"errors"`
		MaterializedViewDeclarations []materializedViewDeclaration `json:"materialized_view_declarations,omitempty"`
	}
)

func (a *moduleScheduleSyncActivities) updateModuleSchedules(ctx context.Context, args updateModuleSchedulesArgs) (*updateModuleSchedulesResult, error) {
	isDefault := args.TenantID == tenant.DefaultTenantID
	if !isDefault && args.TenantID == "" {
		return nil, fmt.Errorf("non-default tenant %s has no human-readable ID; cannot construct stable schedule IDs", args.TenantUUID)
	}
	ctx = identity.WithIdentity(ctx, identity.FromContext(ctx).WithTenant(identity.TenantIdentity{
		TenantUUID: args.TenantUUID,
		TenantID:   args.TenantID,
	}))

	tc := activity.GetClient(ctx)
	taskQueue := a.w.TaskQueue()

	var desiredScheduleIDs []string
	var updatedScheduleIDs []string
	var materializedViewDeclarationsForTenant []materializedViewDeclaration
	var errs []string

	skipStaleScheduleCleanup := false
	var scopes []entrypointScheduleScope
	syncModule := func(name string, mod scriptrt.Module) {
		if !a.syncModuleSchedules(ctx, tc, taskQueue, name, mod, args, &desiredScheduleIDs, &updatedScheduleIDs, &errs, a.tenantWorkflowExecutor.CreateOrUpdateSchedule) {
			skipStaleScheduleCleanup = true
		}
		if provider, ok := mod.(core.EntrypointScheduleProvider); ok {
			scope, ids, err := a.syncEntrypointProvider(ctx, tc, taskQueue, name, provider, args)
			desiredScheduleIDs = append(desiredScheduleIDs, ids...)
			updatedScheduleIDs = append(updatedScheduleIDs, ids...)
			if err != nil {
				errs = append(errs, fmt.Sprintf("sync entrypoint schedules for %s: %v", name, err))
				skipStaleScheduleCleanup = true
				return
			}
			scopes = append(scopes, scope)
		}
	}

	if !isDefault {
		// Dynamic module
		loaded, err := a.loadTenantModules(ctx, args)
		if err != nil {
			errs = append(errs, err.Error())
			skipStaleScheduleCleanup = true
		} else {
			// Sync module-provided schedules (ScheduleProvider) from dynamically-loaded modules.
			for _, features := range loaded {
				materializedViewDeclarationsForTenant = append(
					materializedViewDeclarationsForTenant,
					materializedViewDeclarations(features.Name, features.Module, args)...,
				)
				syncModule(features.Name, features.Module)
			}
		}
	} else {
		// Static module only for default tenant
		for _, name := range a.staticModules.ModuleNames() {
			mod, ok := a.staticModules.GetModule(name)
			if !ok {
				continue
			}
			if !a.dynamicLoading {
				materializedViewDeclarationsForTenant = append(
					materializedViewDeclarationsForTenant,
					materializedViewDeclarations(name, mod, args)...,
				)
			}
			syncModule(name, mod)
		}
		if a.dynamicLoading {
			loaded, err := a.loadTenantModules(ctx, args)
			if err != nil {
				errs = append(errs, fmt.Sprintf("couldn't load dynamic modules: %v", err))
				// The desired fallback schedules are unknown; preserve existing ones.
				skipStaleScheduleCleanup = true
			} else {
				for _, features := range loaded {
					materializedViewDeclarationsForTenant = append(
						materializedViewDeclarationsForTenant,
						materializedViewDeclarations(features.Name, features.Module, args)...,
					)
					// TEMPORARY WORKAROUND: only explicit opt-ins supply dynamic
					// schedules for the default tenant. Other providers keep their
					// existing behavior until general schedule support is fixed.
					if fallback, ok := features.Module.(defaultTenantScheduleFallback); ok && fallback.DefaultTenantScheduleFallback() {
						syncModule(features.Name, features.Module)
					}
				}
			}
		}
	}

	// Sync entrypoint-based schedules (from scripts) directly via the store.
	epResult, epErr := temporalmod.SyncEntrypointSchedules(ctx, a.store, a.rt, a.tenantWorkflowExecutor, taskQueue, identity.TenantIdentity{
		TenantUUID: args.TenantUUID,
		TenantID:   args.TenantID,
	})
	if epErr != nil {
		errs = append(errs, fmt.Sprintf("couldn't sync entrypoint schedules: %v", epErr))
		skipStaleScheduleCleanup = true
	} else {
		desiredScheduleIDs = append(desiredScheduleIDs, epResult.ScheduleIDs...)
		errs = append(errs, epResult.Errors...)
		if len(epResult.Errors) > 0 {
			skipStaleScheduleCleanup = true
		}
	}

	return &updateModuleSchedulesResult{
		DesiredScheduleIDs:           desiredScheduleIDs,
		UpdatedScheduleIDs:           updatedScheduleIDs,
		SkipStaleScheduleCleanup:     skipStaleScheduleCleanup,
		EntrypointScopes:             scopes,
		Errors:                       errs,
		MaterializedViewDeclarations: materializedViewDeclarationsForTenant,
	}, nil
}

func (a *moduleScheduleSyncActivities) loadTenantModules(ctx context.Context, args updateModuleSchedulesArgs) ([]modules.ModuleFeatures, error) {
	if a.dcg == nil {
		return nil, fmt.Errorf("couldn't get dynamic config for tenant %s: dynamic config getter is nil", args.TenantUUID)
	}
	snapshot, err := a.dcg.GetDynamicConfigSnapshot(ctx, args.TenantUUID)
	if err != nil {
		return nil, fmt.Errorf("couldn't get dynamic config for tenant %s: %w", args.TenantUUID, err)
	}

	parsed, err := NewConfigFromTOML(snapshot.ConfigTOML, WithoutExternalPlaceholderResolution())
	if err != nil {
		return nil, fmt.Errorf("failed to parse config for tenant %s: %w", args.TenantUUID, err)
	}

	parsedOpts := parseDynamicDefinitionOptions(a.opts...)
	// Reconciliation only needs module definitions; real infra is already owned by the static load.
	l := modules.NewLoader(moduleSpecs(parsed, NoopModuleInfra(), parsedOpts.additionalSpecs...)...)
	loaded, err := l.LoadAll()
	if err != nil {
		return nil, fmt.Errorf("failed to load modules for tenant %s: %w", args.TenantUUID, err)
	}
	// This build leaves placeholders unresolved, so a skip that depends on a
	// resolved secret shows only in the HTTP mux build's report.
	metricTenant := tenantcontext.ResolveMetricTenant(identity.TenantIdentity{TenantID: args.TenantID, TenantUUID: args.TenantUUID})
	a.skips.report(ctx, metricTenant, skipSourceScheduleSync, configuredButSkipped(l, parsed, loaded))
	return loaded, nil
}

func (a *moduleScheduleSyncActivities) syncModuleSchedules(
	ctx context.Context,
	tc client.Client,
	taskQueue, moduleName string,
	mod scriptrt.Module,
	args updateModuleSchedulesArgs,
	desiredScheduleIDs *[]string,
	updatedScheduleIDs *[]string,
	errs *[]string,
	createOrUpdate func(context.Context, client.Client, workflowexec.TenantScheduleRequest) (string, error),
) bool {
	cleanupSafe := true
	if provider, ok := mod.(core.ScheduleProvider); ok {
		for _, opts := range provider.ScheduleSpecs(taskQueue) {
			logicalID := opts.ID
			opts.ID = ""
			if wfAction, ok := opts.Action.(*client.ScheduleWorkflowAction); ok {
				action := *wfAction
				action.ID = ""
				if args.TenantID != tenant.DefaultTenantID {
					if workflowName, ok := action.Workflow.(string); ok && workflowName != "" {
						action.Workflow = dynamicModuleWorkflowName(moduleName, workflowName)
					}
				}
				opts.Action = &action
			}
			opts.TypedSearchAttributes = temporal.NewSearchAttributes(
				temporal.NewSearchAttributeKeyKeyword(core.SearchAttributeCreatedBy).ValueSet(moduleScheduleCreatedByKey),
			)
			request := workflowexec.TenantScheduleRequest{
				ID:       workflowexec.LogicalID(logicalID),
				ActionID: workflowexec.LogicalID(logicalID),
				Options:  opts,
			}
			physicalID, err := a.tenantWorkflowExecutor.ResolveID(ctx, request.ID)
			if err != nil {
				*errs = append(*errs, fmt.Sprintf("couldn't resolve schedule %s for module %s: %v", logicalID, moduleName, err))
				cleanupSafe = false
				continue
			}
			*desiredScheduleIDs = append(*desiredScheduleIDs, physicalID)

			updatedID, err := createOrUpdate(ctx, tc, request)
			if err != nil {
				*errs = append(*errs, fmt.Sprintf("couldn't create/update schedule %s for module %s: %v", physicalID, moduleName, err))
				cleanupSafe = false
				continue
			}
			*updatedScheduleIDs = append(*updatedScheduleIDs, updatedID)
		}
	}
	return cleanupSafe
}

func dynamicModuleWorkflowName(moduleName, workflowName string) string {
	if strings.Contains(workflowName, "/") {
		return workflowName
	}
	return fmt.Sprintf("%s/%s", moduleName, workflowName)
}

type (
	deleteStaleSchedulesArgs struct {
		LatestScheduleIDs  []string                  `json:"latest_schedule_ids"`
		EntrypointScopes   []entrypointScheduleScope `json:"entrypoint_scopes,omitempty"`
		TenantUUID         string                    `json:"tenant_uuid"`
		TenantID           string                    `json:"tenant_id"`
		AllTenantSchedules bool                      `json:"all_tenant_schedules"`
	}
	deleteStaleSchedulesResult struct {
		DeletedScheduleIDs []string `json:"deleted_schedule_ids"`
		Errors             []string `json:"errors,omitempty"`
	}
)

// Older activity results carry no scopes and cannot authorize cleanup for an
// entrypoint provider, even if the delete runs on a newer worker.
func (a *moduleScheduleSyncActivities) deleteStaleSchedules(ctx context.Context, args deleteStaleSchedulesArgs) (*deleteStaleSchedulesResult, error) {
	tc := activity.GetClient(ctx)
	query := fmt.Sprintf("%s = '%s' OR %s = '%s'", core.SearchAttributeCreatedBy, moduleScheduleCreatedByKey, core.SearchAttributeCreatedBy, temporalmod.ScheduleCreatedByKey)
	if args.AllTenantSchedules {
		query = fmt.Sprintf("%s = '%s'", workflowexec.SearchAttributeTenantUUID, args.TenantUUID)
	}
	result, err := a.deleteTenantSchedules(ctx, tc, args, query, nil)
	if err != nil || args.AllTenantSchedules {
		return result, err
	}
	for _, scope := range args.EntrypointScopes {
		query := fmt.Sprintf("%s = '%s' AND %s = '%s'", core.SearchAttributeCreatedBy, scope.owner(), workflowexec.SearchAttributeTenantUUID, args.TenantUUID)
		pruned, err := a.deleteTenantSchedules(ctx, tc, args, query, &scope)
		if err != nil {
			return nil, err
		}
		result.DeletedScheduleIDs = append(result.DeletedScheduleIDs, pruned.DeletedScheduleIDs...)
		result.Errors = append(result.Errors, pruned.Errors...)
	}
	return result, nil
}

func (a *moduleScheduleSyncActivities) deleteTenantSchedules(ctx context.Context, tc client.Client, args deleteStaleSchedulesArgs, query string, scope *entrypointScheduleScope) (*deleteStaleSchedulesResult, error) {
	schedules, err := tc.ScheduleClient().List(ctx, client.ScheduleListOptions{
		Query: query,
	})
	if err != nil {
		return nil, fmt.Errorf("couldn't list schedules: %w", err)
	}

	latestIDs := make(map[string]bool, len(args.LatestScheduleIDs))
	for _, id := range args.LatestScheduleIDs {
		latestIDs[id] = true
	}

	var deletedSchedules []string
	checked := false
	for schedules.HasNext() {
		schedule, err := schedules.Next()
		if err != nil {
			return nil, fmt.Errorf("couldn't get next schedule: %w", err)
		}
		if schedule.ID == SyncModuleSchedulesScheduleID {
			continue
		}
		if !scheduleMatchesTenantCleanupScope(schedule.ID, args) {
			continue
		}
		if latestIDs[schedule.ID] {
			continue
		}
		if scope != nil {
			// Visibility can lag a change in ownership. Check the live schedule.
			desc, err := tc.ScheduleClient().GetHandle(ctx, schedule.ID).Describe(ctx)
			if temporalutil.IsScheduleNotFound(err) {
				continue
			}
			if err != nil {
				return nil, err
			}
			if !scope.owns(desc, args.TenantUUID) {
				continue
			}
			if !checked {
				if err := scope.checkCleanup(ctx, a.store, args.TenantUUID); err != nil {
					return &deleteStaleSchedulesResult{Errors: []string{err.Error()}}, nil
				}
				checked = true
			}
		}
		if err := temporalutil.DeleteSchedule(ctx, tc, schedule.ID); err != nil {
			return nil, fmt.Errorf("couldn't delete schedule %s: %w", schedule.ID, err)
		}
		deletedSchedules = append(deletedSchedules, schedule.ID)
	}

	return &deleteStaleSchedulesResult{
		DeletedScheduleIDs: deletedSchedules,
	}, nil
}

func scheduleMatchesTenantCleanupScope(scheduleID string, args deleteStaleSchedulesArgs) bool {
	if args.AllTenantSchedules {
		return true
	}
	_, ok := core.ScheduleOriginalIDForTenant(scheduleID, args.TenantUUID, args.TenantID)
	return ok
}

// ModuleScheduleSyncWorkflow reconciles tenant schedules and database-global
// materialized-view refresh schedules.
type ModuleScheduleSyncWorkflow struct {
	listScheduleTenantsFn           temporalutil.ExecuteActivityFunc[listScheduleTenantsArgs, listScheduleTenantsResult]
	updateModuleSchedulesFn         temporalutil.ExecuteActivityFunc[updateModuleSchedulesArgs, updateModuleSchedulesResult]
	deleteStaleSchedulesFn          temporalutil.ExecuteActivityFunc[deleteStaleSchedulesArgs, deleteStaleSchedulesResult]
	syncMaterializedViewSchedulesFn temporalutil.ExecuteActivityFunc[syncMaterializedViewSchedulesArgs, syncMaterializedViewSchedulesResult]
	tenantWorkflowExecutor          *workflowexec.TenantExecutor
}

func (m *ModuleScheduleSyncWorkflow) syncTenantModuleSchedules(wctx workflow.Context, args updateModuleSchedulesArgs) (*updateModuleSchedulesResult, error) {
	wctx = workflow.WithActivityOptions(wctx, workflow.ActivityOptions{ScheduleToCloseTimeout: 5 * time.Minute})

	result := &updateModuleSchedulesResult{}
	if !args.PruneOnly {
		var err error
		result, err = m.updateModuleSchedulesFn(wctx, args).Get(wctx)
		if err != nil {
			return nil, fmt.Errorf("couldn't update schedules: %w", err)
		}
	}

	if !result.SkipStaleScheduleCleanup {
		deleteResult, err := m.deleteStaleSchedulesFn(wctx, deleteStaleSchedulesArgs{
			LatestScheduleIDs:  result.DesiredScheduleIDs,
			EntrypointScopes:   result.EntrypointScopes,
			TenantUUID:         args.TenantUUID,
			TenantID:           args.TenantID,
			AllTenantSchedules: args.PruneOnly,
		}).Get(wctx)
		if err != nil {
			return nil, fmt.Errorf("couldn't delete stale schedules for tenant %s: %w", args.TenantUUID, err)
		}
		result.DeletedScheduleIDs = deleteResult.DeletedScheduleIDs
		result.Errors = append(result.Errors, deleteResult.Errors...)
	}

	return result, nil
}

type SyncModuleSchedulesResults struct {
	NumSchedules                 int      `json:"num_schedules"`
	NumDeletedSchedules          int      `json:"num_deleted_schedules"`
	NumMaterializedViewSchedules int      `json:"num_materialized_view_schedules,omitempty"`
	DeletedScheduleIDs           []string `json:"deleted_schedule_ids"`
	Errors                       []string `json:"errors"`
}

func (m *ModuleScheduleSyncWorkflow) syncModuleSchedules(wctx workflow.Context) (*SyncModuleSchedulesResults, error) {
	wctx = workflow.WithActivityOptions(wctx, workflow.ActivityOptions{ScheduleToCloseTimeout: 5 * time.Minute})

	tenantsResult, err := m.listScheduleTenantsFn(wctx, listScheduleTenantsArgs{}).Get(wctx)
	if err != nil {
		return nil, fmt.Errorf("couldn't list tenants for schedule reconciliation: %w", err)
	}

	var numSchedules int
	var deletedScheduleIDs []string
	var materializedViewDeclarationsForAllTenants []materializedViewDeclaration
	var allErrors []string

	type tenantFuture struct {
		tenantLabel string
		future      workflow.ChildWorkflowFuture
		prepareErr  error
	}
	var futures []tenantFuture
	for _, t := range tenantsResult.Tenants {
		tenantLabel := t.UUID
		if t.ID != "" {
			tenantLabel = fmt.Sprintf("%s (%s)", t.ID, t.UUID)
		}
		// Child workflow timeout is larger than the inner activity's
		// ScheduleToCloseTimeout (5 min) so Temporal scheduling overhead
		// and result deserialization don't race the activity deadline.
		f, childErr := m.tenantWorkflowExecutor.ExecuteTenantChildFromGlobal(wctx, identity.TenantIdentity{
			TenantUUID: t.UUID,
			TenantID:   t.ID,
		}, workflowexec.TenantChildRequest{
			ID: workflowexec.AutoID(),
			Options: workflow.ChildWorkflowOptions{
				WorkflowExecutionTimeout: 6 * time.Minute,
			},
		}, syncTenantModuleSchedulesWorkflowName, updateModuleSchedulesArgs{TenantUUID: t.UUID, TenantID: t.ID, PruneOnly: t.PruneOnly})
		futures = append(futures, tenantFuture{tenantLabel: tenantLabel, future: f, prepareErr: childErr})
	}

	var childWorkflowFailed bool
	for _, tf := range futures {
		if tf.prepareErr != nil {
			childWorkflowFailed = true
			allErrors = append(allErrors, fmt.Sprintf("couldn't prepare schedule sync for tenant %s: %v", tf.tenantLabel, tf.prepareErr))
			continue
		}
		var updateResult updateModuleSchedulesResult
		err = tf.future.Get(wctx, &updateResult)
		if err != nil {
			childWorkflowFailed = true
			allErrors = append(allErrors, fmt.Sprintf("couldn't update schedules for tenant %s: %v", tf.tenantLabel, err))
			continue
		}
		numSchedules += len(updateResult.DesiredScheduleIDs)
		deletedScheduleIDs = append(deletedScheduleIDs, updateResult.DeletedScheduleIDs...)
		materializedViewDeclarationsForAllTenants = append(
			materializedViewDeclarationsForAllTenants,
			updateResult.MaterializedViewDeclarations...,
		)
		for _, childErr := range updateResult.Errors {
			allErrors = append(allErrors, fmt.Sprintf("tenant %s: %s", tf.tenantLabel, childErr))
		}
	}

	result := &SyncModuleSchedulesResults{
		NumSchedules:        numSchedules,
		NumDeletedSchedules: len(deletedScheduleIDs),
		DeletedScheduleIDs:  deletedScheduleIDs,
	}

	var materializedViewSyncFailed bool
	if workflow.GetVersion(
		wctx,
		syncMaterializedViewSchedulesVersion,
		workflow.DefaultVersion,
		1,
	) != workflow.DefaultVersion {
		configs, desiredCount, declarationErrors := aggregateMaterializedViewDeclarations(
			materializedViewDeclarationsForAllTenants,
		)
		result.NumMaterializedViewSchedules = desiredCount
		allErrors = append(allErrors, declarationErrors...)

		syncResult, syncErr := m.syncMaterializedViewSchedulesFn(
			wctx,
			syncMaterializedViewSchedulesArgs{Configs: configs},
		).Get(wctx)
		if syncErr != nil {
			materializedViewSyncFailed = true
			allErrors = append(allErrors, fmt.Sprintf("couldn't sync materialized view schedules: %v", syncErr))
		} else {
			allErrors = append(allErrors, syncResult.Errors...)
		}
	}

	if len(allErrors) > 0 {
		result.Errors = allErrors
	}

	if childWorkflowFailed {
		return result, fmt.Errorf("one or more tenant schedule sync workflows failed: %v", allErrors)
	}
	if materializedViewSyncFailed {
		return result, fmt.Errorf("materialized view schedule sync failed: %v", allErrors)
	}

	return result, nil
}

// RegisterModuleScheduleSync registers the module schedule sync workflow and activities
// on the given worker and returns the workflow holder used to create the bootstrap schedule.
// Entrypoint-based schedules are synced directly via the store. Tenant module
// schedules retain their existing static/dynamic sources. Materialized-view
// declarations follow the configured module-loading mode. The configured
// modules a tenant build skips are logged to logger.
func RegisterModuleScheduleSync(
	w worker.Worker,
	logger *slog.Logger,
	ts tenantstore.TenantStore,
	dcg DynamicConfigGetter,
	s store.Store,
	rt *scriptrt.Runtime,
	staticModules *scriptrt.Modules,
	tenantWorkflowExecutor *workflowexec.TenantExecutor,
	materializedViewManager *core.MaterializedViewManager,
	dynamicLoading bool,
	opts ...DynamicDefinitionOption,
) *ModuleScheduleSyncWorkflow {
	parsedOpts := parseDynamicDefinitionOptions(opts...)
	a := &moduleScheduleSyncActivities{
		tenantStore:             ts,
		dcg:                     dcg,
		w:                       w,
		store:                   s,
		rt:                      rt,
		staticModules:           staticModules,
		tenantWorkflowExecutor:  tenantWorkflowExecutor,
		materializedViewManager: materializedViewManager,
		dynamicLoading:          dynamicLoading,
		opts:                    opts,
		skips:                   parsedOpts.skipReporterOrDefault(logger),
	}

	msw := &ModuleScheduleSyncWorkflow{tenantWorkflowExecutor: tenantWorkflowExecutor}
	msw.listScheduleTenantsFn = temporalutil.RegisterActivity(w, "moduleloader", "list_active_tenants", a.listScheduleTenants, temporalutil.DefaultFastTimeout)
	msw.updateModuleSchedulesFn = temporalutil.RegisterActivity(w, "moduleloader", "update_module_schedules", a.updateModuleSchedules, temporalutil.DefaultSlowTimeout)
	msw.deleteStaleSchedulesFn = temporalutil.RegisterActivity(w, "moduleloader", "delete_stale_schedules", a.deleteStaleSchedules, temporalutil.DefaultFastTimeout)
	msw.syncMaterializedViewSchedulesFn = temporalutil.RegisterActivity(
		w,
		"moduleloader",
		"sync_materialized_view_schedules",
		a.syncMaterializedViewSchedules,
		temporalutil.DefaultSlowTimeout,
	)

	w.RegisterWorkflow(syncModuleSchedulesWorkflowName, msw.syncModuleSchedules)
	w.RegisterWorkflow(syncTenantModuleSchedulesWorkflowName, msw.syncTenantModuleSchedules)

	return msw
}

// ScheduleRequest returns the explicit global schedule request for the reconciler.
func (m *ModuleScheduleSyncWorkflow) ScheduleRequest(taskQueue string) workflowexec.GlobalScheduleRequest {
	return workflowexec.GlobalScheduleRequest{
		ID:       SyncModuleSchedulesScheduleID,
		ActionID: SyncModuleSchedulesScheduleID,
		Options: client.ScheduleOptions{
			Spec: client.ScheduleSpec{
				Intervals: []client.ScheduleIntervalSpec{{Every: 3 * time.Minute}},
			},
			Action: &client.ScheduleWorkflowAction{
				Workflow:  syncModuleSchedulesWorkflowName,
				TaskQueue: taskQueue,
			},
			TypedSearchAttributes: temporal.NewSearchAttributes(
				temporal.NewSearchAttributeKeyKeyword(core.SearchAttributeCreatedBy).ValueSet(moduleScheduleCreatedByKey),
			),
		},
	}
}

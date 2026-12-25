// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/testenv"
)

func WithClusterIDTestOption(clusterID string) TestOption {
	return func(env *TestEnvironment) {
		env.clusterID = clusterID
	}
}

func WithTenantWorkflowMode(mode workflowexec.Mode) TestOption {
	return func(env *TestEnvironment) {
		env.Config.TenantWorkflowMode = &mode
	}
}

func WithAdditionalDynamicModuleSpec(specFn moduleloader.ModuleSpecConstructor) TestOption {
	return func(env *TestEnvironment) {
		env.Config.DynamicDefinitionOptions = append(
			env.Config.DynamicDefinitionOptions,
			moduleloader.WithAdditionalModuleSpec(specFn),
		)
	}
}

func WithSetupEnvBeforeWorkerStartHook(hook func(*TestEnvironment) error) TestOption {
	return func(env *TestEnvironment) {
		env.Config.SetupEnvBeforeWorkerStartHook = hook
	}
}

func WithAuthorizer(a authz.Authorizer) TestOption {
	return func(env *TestEnvironment) { env.Config.Authorizer = a }
}

func WithClusterID(clusterID string) RunWorkflowOption {
	return func(o *RunWorkflowOptions) {
		o.ClusterID = clusterID
	}
}

func WithDatacenterID(datacenterID string) RunWorkflowOption {
	return func(o *RunWorkflowOptions) {
		o.DatacenterID = datacenterID
	}
}

func WithTenantUUID(tenantUUID string) RunWorkflowOption {
	return func(o *RunWorkflowOptions) {
		o.TenantUUID = tenantUUID
	}
}

// WithActor sets the actor identity for a test workflow run. The test HTTP
// server reads the X-Test-Actor header and injects identity.ForUser into
// the request context so activities downstream see a non-empty ActorID.
func WithActor(actor string) RunWorkflowOption {
	return func(o *RunWorkflowOptions) {
		o.Actor = actor
	}
}

// RunGlobalNativeWorkflow executes a global-owned native workflow through
// workflowexec.Global(). A tenant-owned workflow must use
// RunDefaultTenantNativeWorkflow.
func (env *TestEnvironment) RunGlobalNativeWorkflow(workflowName string, args interface{}) client.WorkflowRun {
	// Generate a unique workflow ID
	workflowID := fmt.Sprintf("%s-%d", workflowName, time.Now().UnixNano())

	workflowRun, err := workflowexec.Global().Execute(
		env.ctx,
		env.TemporalService.GetClient(),
		workflowexec.GlobalStartRequest{
			ID: workflowID,
			Options: client.StartWorkflowOptions{
				TaskQueue: core.ScriptWorkflowName, // Using the same task queue as script workflows
			},
		},
		workflowName,
		args,
	)
	if err != nil {
		env.T.Fatalf("Failed to start native workflow %s: %v", workflowName, err)
	}

	return workflowRun
}

func TriggerBootstrapScheduleSync(t *testing.T, env *TestEnvironment, scheduleID string) *moduleloader.SyncModuleSchedulesResults {
	t.Helper()

	wfRun := temporaltest.TriggerScheduledWorkflowRun(t, t.Context(), env.TemporalService.GetClient(), scheduleID)
	var res moduleloader.SyncModuleSchedulesResults
	if err := wfRun.Get(t.Context(), &res); err != nil {
		t.Fatalf("couldn't get bootstrap schedule workflow run for %s: %v", scheduleID, err)
	}

	return &res
}

func (env *TestEnvironment) DebugWorkflow(cr client.WorkflowRun) {
	analysisLog, err := scriptworkflow.ReplayAndAnalyze(
		env.ctx,
		env.TemporalService.GetClient(),
		log.NewStructuredLogger(env.logger),
		env.Runtime,
		cr.GetID(),
		cr.GetRunID(),
		scriptworkflow.WithReplayLogging(true),
	)
	if err != nil {
		env.T.Fatalf("ReplayAndAnalyze failed: %v", err)
	}

	if analysisLog == nil {
		env.T.Fatal("analysisLog should not be nil")
	}
	defer analysisLog.Close()

	env.T.Logf("Workflow %s/%s", cr.GetID(), cr.GetRunID())
	env.T.Logf("Combined Script Workflow Analysis Complete")
	events, readErr := analysisLog.ReadEvents()
	if readErr != nil {
		env.T.Fatalf("ReadEvents failed: %v", readErr)
	}
	for _, event := range events {
		env.T.Logf("Event: %+v", event)
	}
}

// UpdateDynamicConfig updates the dynamic module config in the tenant store at runtime.
// It allows testing scenarios where config changes between workflow executions.
func (env *TestEnvironment) UpdateDynamicConfig(config string) {
	if env.TenantStore == nil {
		env.T.Fatalf("UpdateDynamicConfig: TenantStore is not available")
	}
	if err := env.TenantStore.UpsertDefaultTenant(env.ctx, tenant.DefaultTenantUUID, tenant.DefaultTenantID, config); err != nil {
		env.T.Fatalf("UpdateDynamicConfig: failed to upsert tenant config: %v", err)
	}
}

// registerTestTenant creates a tenant in the store. The tenant inherits the
// env's module configuration (set via WithModuleConfig) and gets
// tenant-specific datacenter/env_color overrides merged on top, so scripts
// loaded under a non-default tenant during validation see the same modules
// the test asked for.
func registerTestTenant(t *testing.T, env *TestEnvironment, tenantUUID uuid.UUID, tenantID string) {
	t.Helper()
	RegisterTestTenantWithConfig(t, env, tenantUUID, tenantID, "")
}

func RegisterTestTenantWithConfig(t *testing.T, env *TestEnvironment, tenantUUID uuid.UUID, tenantID, overrideTOML string) {
	t.Helper()
	baseTOML := fmt.Sprintf(`datacenter = %q
env_color = "#76b900"
`, tenantID)
	configTOML := baseTOML
	if overrideTOML != "" {
		var err error
		configTOML, err = moduleloader.MergeConfigTOML(baseTOML, overrideTOML)
		if err != nil {
			t.Fatalf("failed to merge tenant config override for %s: %v", tenantID, err)
		}
	}
	env.UpsertTestTenantWithConfig(tenantUUID, tenantID, configTOML)
}

func WithModule(moduleName string, module scriptrt.Module) TestOption {
	return WithModuleLoadOptionsForTest(moduleloader.WithModuleForTest(moduleName, func(worker.Worker) scriptrt.Module { return module }))
}

// WithChannelModule adds the module of NewChannelModule.
func WithChannelModule(ch chan string, timeout time.Duration) TestOption {
	return WithModuleLoadOptionsForTest(moduleloader.WithModuleForTest("channel", func(w worker.Worker) scriptrt.Module {
		return NewChannelModule(w, ch, timeout)
	}))
}

// WithModuleLoadOptionsForTest supplies construction-only module dependencies.
func WithModuleLoadOptionsForTest(opts ...moduleloader.ModuleLoadOption) TestOption {
	return func(env *TestEnvironment) {
		env.Config.ModuleLoadOptions = append(env.Config.ModuleLoadOptions, opts...)
	}
}

// WithMockDB configures the environment to use the mockstore
func WithMockDB() TestOption {
	return func(env *TestEnvironment) {
		env.Config.MockDB = true
	}
}

// WithSecrets configures secrets that should be detected by the secrets interceptor
func WithSecrets(secrets map[string]string) TestOption {
	return func(env *TestEnvironment) {
		env.Config.Secrets = secrets
	}
}

// WithMiniSlurm attaches a pre-started MiniSlurm cluster to the TestEnvironment.
// This allows starting MiniSlurm before the TestEnvironment to discover the SSH port,
// while ensuring cleanup is still handled by the TestEnvironment.
func WithMiniSlurm(ms miniSlurm) TestOption {
	return func(env *TestEnvironment) {
		env.MiniSlurm = ms
	}
}

// ExecuteStarlarkFunction executes a specific function from a Starlark script within a Temporal test workflow
func ExecuteStarlarkFunction[T any](
	t *testing.T,
	env *TestEnvironment,
	scriptName string,
	funcName string,
	args map[string]any,
) (T, error) {
	t.Helper()

	result, _, err := executeStarlarkFunction[T](t, env, scriptName, funcName, args)
	return result, err
}

// ExecuteStarlarkFunctionAndReplay executes a Starlark function and verifies
// that its completed Temporal workflow can be replayed deterministically.
func ExecuteStarlarkFunctionAndReplay[T any](
	t *testing.T,
	env *TestEnvironment,
	scriptName string,
	funcName string,
	args map[string]any,
) (T, error) {
	t.Helper()

	return executeStarlarkFunctionAndReplay[T](t, env, scriptName, funcName, args, env.ReplayExecuteFunctionWorkflow)
}

func executeStarlarkFunctionAndReplay[T any](
	t *testing.T,
	env *TestEnvironment,
	scriptName string,
	funcName string,
	args map[string]any,
	replay func(client.WorkflowRun) error,
) (T, error) {
	t.Helper()

	result, workflowRun, err := executeStarlarkFunction[T](t, env, scriptName, funcName, args)
	if err != nil {
		return result, err
	}

	if err := replay(workflowRun); err != nil {
		return result, fmt.Errorf("failed to replay Starlark function %s: %w", funcName, err)
	}

	return result, nil
}

func executeStarlarkFunction[T any](
	t *testing.T, env *TestEnvironment, scriptName, funcName string, args map[string]any,
) (T, client.WorkflowRun, error) {
	t.Helper()
	result, run, err := testenv.ExecuteStarlarkFunction[T](env.Environment, scriptName, funcName, args)
	// Only errors from a started workflow are outcomes the test can assert.
	if err != nil && run == nil {
		t.Fatal(err)
	}
	return result, run, err
}

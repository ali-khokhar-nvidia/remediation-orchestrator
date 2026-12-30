// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/lmittmann/tint"
	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/testenv"
)

type miniSlurm interface {
	Stop()
	ExecController(args ...string) (string, error)
}

// TestEnvironment keeps Go assertions and runfiles conveniences outside the reusable core.
type TestEnvironment struct {
	*testenv.Environment
	T          *testing.T
	Config     TestConfig
	Simulators map[string]interface{}
	MiniSlurm  miniSlurm

	ctx              context.Context
	logger           *slog.Logger
	clusterID        string
	runtimeBuilder   scriptworkflow.RuntimeBuilder
	tenantConfigTOML string
}

// TestConfig retains Go-typed hooks; their adapters bind the partially initialized
// core before callbacks access it through TestEnvironment.
type TestConfig struct {
	*testenv.Config
	SetupEnvBeforeServerListenHook func(*TestEnvironment)
	SetupEnvBeforeWorkerStartHook  func(*TestEnvironment) error
}

// TestOption is a functional option for configuring the test environment
type TestOption func(*TestEnvironment)

// WithTimeout configures the environment's context timeout
func WithTimeout(timeout time.Duration) TestOption {
	return func(env *TestEnvironment) {
		env.Config.Timeout = timeout
	}
}

// WithDynamicModuleLoading enables the dynamic module loading path.
// Module config is stored in the tenant DB and loaded at workflow runtime
// instead of being loaded statically at startup.
func WithDynamicModuleLoading() TestOption {
	return func(env *TestEnvironment) {
		env.Config.UseDynamicModuleLoading = true
	}
}

// WithRawTOMLOverrides covers tenant configuration that typed test options do not
// expose. For example, path-tenant authorization reads RBAC from tenant TOML,
// so WithTestUserRole alone cannot configure it.
// Overrides are merged in order, with later values taking precedence.
func WithRawTOMLOverrides(overrides ...string) TestOption {
	return func(env *TestEnvironment) {
		env.Config.RawTOMLOverrides = append(env.Config.RawTOMLOverrides, overrides...)
	}
}

// WithTestUserRole configures the test HTTP server to inject a per-request role
// for the hardcoded test user, bypassing tenant group-mapping resolution. When a
// Playwright test sets the X-Test-Role request header, that value takes precedence
// over the default. If role is empty, "viewer" is used.
//
// This option implicitly enables an RBAC authorizer when no
// authorizer has been configured yet.
func WithTestUserRole(role string) TestOption {
	return func(env *TestEnvironment) {
		if role == "" {
			role = "viewer"
		}
		env.Config.TestUserRole = role
		if env.Config.Authorizer == nil {
			env.Config.Authorizer = authz.NewRBACAuthorizer("ui-test-site-admins")
		}
	}
}

// NewTestEnvironment preserves the Go-test API while using the native environment.
func NewTestEnvironment(t *testing.T, opts ...TestOption) *TestEnvironment {
	t.Helper()
	env := &TestEnvironment{
		T: t,
		logger: slogt.New(t, slogt.Factory(func(w io.Writer) slog.Handler {
			return tint.NewHandler(w, &tint.Options{Level: slog.LevelInfo})
		})),
		Config: TestConfig{Config: &testenv.Config{
			TestName:                t.Name(),
			ModuleConfigs:           make(map[string]string),
			AdditionalModuleConfigs: make(map[string]string),
			Scripts:                 make(map[string]string),
		}},
		Simulators: make(map[string]interface{}),
	}
	for _, opt := range opts {
		opt(env)
	}
	cfg := *env.Config.Config
	var err error
	if !cfg.MockDB {
		cfg.PostgreSQL, err = dbtest.PostgresConfig(true)
		if err != nil {
			t.Fatal(err)
		}
		cfg.StartPostgreSQL = dbtest.StartPostgres
	}
	cfg.TemporalServer, err = temporaltest.GetSharedServer(t.Context(), env.logger)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Simulators = make(map[string]testenv.Simulator, len(env.Simulators))
	for name, sim := range env.Simulators {
		cfg.Simulators[name] = goTestSimulator{t: t, simulator: sim}
	}
	if hook := env.Config.SetupEnvBeforeServerListenHook; hook != nil {
		cfg.SetupEnvBeforeServerListenHook = func(inner *testenv.Environment) {
			env.bind(inner)
			hook(env)
		}
	}
	if hook := env.Config.SetupEnvBeforeWorkerStartHook; hook != nil {
		cfg.SetupEnvBeforeWorkerStartHook = func(inner *testenv.Environment) error {
			env.bind(inner)
			return hook(env)
		}
	}
	// Test cleanup callbacks may still use the environment before env.Cleanup runs.
	inner, err := testenv.New(context.Background(), env.logger, cfg,
		testenv.WithClusterIDTestOption(env.clusterID),
	)
	if err != nil {
		if inner != nil {
			t.Cleanup(func() {
				if closeErr := inner.Close(); closeErr != nil {
					t.Error(closeErr)
				}
			})
		}
		t.Fatalf("initialize test environment: %v", err)
	}
	env.bind(inner)
	t.Cleanup(env.Cleanup)
	return env
}

func (env *TestEnvironment) bind(inner *testenv.Environment) {
	env.Environment = inner
	env.Config.Config = &inner.Config
	env.ctx = inner.Context()
	env.runtimeBuilder = inner.RuntimeBuilder()
	env.tenantConfigTOML = inner.TenantConfigTOML()
}

type goTestSimulator struct {
	t         *testing.T
	simulator interface{}
}

func (s goTestSimulator) Start(ctx context.Context) (string, string, func() error, error) {
	switch sim := s.simulator.(type) {
	case testenv.Simulator:
		return sim.Start(ctx)
	case ManagedSimulator:
		address, err := sim.Start(s.t)
		if err != nil {
			return "", "", nil, err
		}
		name, config, err := sim.GetModuleConfigSnippet(address)
		return name, config, nil, err
	case LocalSimulator:
		return (testenv.HTTPSimulator{Handler: sim}).Start(ctx)
	default:
		return "", "", nil, fmt.Errorf("unknown simulator type %T", sim)
	}
}

func (env *TestEnvironment) Cleanup() {
	if err := env.Close(); err != nil {
		env.T.Errorf("close test environment: %v", err)
	}
	if env.MiniSlurm != nil {
		env.MiniSlurm.Stop()
	}
}

type RunWorkflowOption func(*RunWorkflowOptions)

type RunWorkflowOptions struct {
	ClusterID    string
	DatacenterID string
	TenantUUID   string
	Actor        string
}

// RunWorkflow executes a workflow and returns a handle to it
// Returns nil if the workflow execution was rejected due to max concurrency limits (HTTP 429)
func (env *TestEnvironment) RunWorkflow(scriptName, funcName string, args interface{}, opts ...RunWorkflowOption) client.WorkflowRun {
	var workflowOpts RunWorkflowOptions
	for _, opt := range opts {
		opt(&workflowOpts)
	}

	header := http.Header{}
	if workflowOpts.ClusterID != "" {
		header.Set("X-Maestro-Cluster-ID", workflowOpts.ClusterID)
	}

	if workflowOpts.DatacenterID != "" {
		header.Set("X-Maestro-Datacenter-ID", workflowOpts.DatacenterID)
	}

	if workflowOpts.TenantUUID != "" {
		header.Set("X-Tenant-UUID", workflowOpts.TenantUUID)
	}

	if workflowOpts.Actor != "" {
		header.Set(testenv.TestActorHeader, workflowOpts.Actor)
	}

	run, err := env.StartWorkflow(scriptName, funcName, args, header)
	if errors.Is(err, testenv.ErrWorkflowRejected) {
		env.T.Log(err)
		return nil
	}
	if err != nil {
		env.T.Fatal(err)
	}
	return run
}

// RunDefaultTenantNativeWorkflow executes a tenant-owned native workflow under
// the explicitly selected default tenant.
func (env *TestEnvironment) RunDefaultTenantNativeWorkflow(workflowName string, args ...any) client.WorkflowRun {
	ctx := tenantcontext.WithTenantUUIDInContext(env.ctx, tenant.DefaultTenantUUID.String())
	ctx = tenantcontext.WithTenantIDInContext(ctx, tenant.DefaultTenantID)
	workflowID := fmt.Sprintf("%s-%d", workflowName, time.Now().UnixNano())

	workflowRun, err := env.TenantWorkflowExecutor.Execute(
		ctx,
		env.TemporalService.GetClient(),
		workflowexec.TenantStartRequest{
			ID: workflowexec.LogicalID(workflowID),
			Options: client.StartWorkflowOptions{
				TaskQueue: core.ScriptWorkflowName,
			},
		},
		workflowName,
		args...,
	)
	if err != nil {
		env.T.Fatalf("Failed to start default-tenant native workflow %s: %v", workflowName, err)
	}

	return workflowRun
}

// CreateTestTenant creates a non-default tenant with the same module config
// generated during environment setup (from WithModuleConfig options) and returns its UUID.
func (env *TestEnvironment) CreateTestTenant(tenantID string) uuid.UUID {
	tenantUUID := uuid.New()
	env.UpsertTestTenantWithConfig(tenantUUID, tenantID, "")
	return tenantUUID
}

func (env *TestEnvironment) UpsertTestTenantWithConfig(tenantUUID uuid.UUID, tenantID, overrideTOML string) {
	configTOML := env.tenantConfigTOML
	if overrideTOML != "" {
		var err error
		configTOML, err = moduleloader.MergeConfigTOML(configTOML, overrideTOML)
		if err != nil {
			env.T.Fatalf("CreateTestTenant: failed to merge tenant config for %q: %v", tenantID, err)
		}
	}
	if err := env.TenantStore.UpsertDefaultTenant(env.Context(), tenantUUID, tenantID, configTOML); err != nil {
		env.T.Fatalf("CreateTestTenant: failed to create tenant %q: %v", tenantID, err)
	}
}

// WithScript adds a script to the environment
func WithScript(name, content string) TestOption {
	return func(env *TestEnvironment) {
		env.Config.Scripts[name] = content
	}
}

// WithModuleConfig adds a module configuration
func WithModuleConfig(moduleName, config string) TestOption {
	return func(env *TestEnvironment) {
		env.Config.ModuleConfigs[moduleName] = config
	}
}

// WithAdditionalConfig appends additional configuration to an existing module config.
// This is useful for adding extra settings to configs that are already generated by simulators.
// The additional config is applied after simulator configs are generated.
func WithAdditionalConfig(moduleName, additionalConfig string) TestOption {
	return func(env *TestEnvironment) {
		if env.Config.AdditionalModuleConfigs == nil {
			env.Config.AdditionalModuleConfigs = make(map[string]string)
		}
		env.Config.AdditionalModuleConfigs[moduleName] = additionalConfig
	}
}

// WithTOMLConfigFile reads a TOML config file and uses it as the base configuration.
// Individual module configs added via WithModuleConfig will be appended after and can override.
func WithTOMLConfigFile(path string) TestOption {
	return func(env *TestEnvironment) {
		content, err := os.ReadFile(path)
		if err != nil {
			env.T.Fatalf("Failed to read TOML config file %s: %v", path, err)
		}
		env.Config.RawTOMLConfig = string(content)
	}
}

func WithSimulator(name string, sim interface{}) TestOption {
	return func(env *TestEnvironment) {
		env.Simulators[name] = sim
	}
}

// WithHTTPListener configures the environment to use a pre-created HTTP listener.
// This avoids port race conditions in tests. The listener will be used and managed
// by the test environment.
func WithHTTPListener(listener net.Listener) TestOption {
	return func(env *TestEnvironment) {
		env.Config.HTTPListener = listener
	}
}

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus_test

import (
	"context"
	"log/slog"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	_ "github.com/dsx-ai-factory/remediation-orchestrator/modules/all"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nexus"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporaltest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/testenv"
)

// TestEnvironment adds test assertions to the reusable public harness.
type TestEnvironment struct {
	*testenv.Environment
	t      *testing.T
	logger *slog.Logger
}

type testOption func(*testenv.Config)

func WithDynamicModuleLoading() testOption {
	return func(cfg *testenv.Config) { cfg.UseDynamicModuleLoading = true }
}

func WithModuleConfig(name, config string) testOption {
	return func(cfg *testenv.Config) { cfg.ModuleConfigs[name] = config }
}

func NewTestEnvironment(t *testing.T, options ...testOption) *TestEnvironment {
	t.Helper()
	logger := slogt.New(t)
	cfg := testenv.Config{TestName: t.Name(), ModuleConfigs: map[string]string{}}
	for _, option := range options {
		option(&cfg)
	}
	var err error
	cfg.PostgreSQL, err = dbtest.PostgresConfig(true)
	if err != nil {
		t.Fatal(err)
	}
	cfg.StartPostgreSQL = dbtest.StartPostgres
	cfg.TemporalServer, err = temporaltest.GetSharedServer(t.Context(), logger)
	if err != nil {
		t.Fatal(err)
	}
	// Cleanup callbacks use the environment before Close runs.
	inner, err := testenv.New(context.Background(), logger, cfg)
	if inner != nil {
		t.Cleanup(func() {
			if closeErr := inner.Close(); closeErr != nil {
				t.Error(closeErr)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	return &TestEnvironment{Environment: inner, t: t, logger: logger}
}

func (env *TestEnvironment) CreateTestTenant(name string) uuid.UUID {
	env.t.Helper()
	id := uuid.New()
	env.upsertTestTenantWithConfig(id, name, "")
	return id
}

func (env *TestEnvironment) upsertTestTenantWithConfig(id uuid.UUID, name, override string) {
	env.t.Helper()
	config := env.TenantConfigTOML()
	if override != "" {
		var err error
		config, err = moduleloader.MergeConfigTOML(config, override)
		if err != nil {
			env.t.Fatal(err)
		}
	}
	if err := env.TenantStore.UpsertDefaultTenant(env.Context(), id, name, config); err != nil {
		env.t.Fatal(err)
	}
}

type workflowOption func(http.Header)

func WithTenantUUID(id string) workflowOption {
	return func(header http.Header) { header.Set("X-Tenant-UUID", id) }
}

func (env *TestEnvironment) RunWorkflow(script, function string, args any, options ...workflowOption) client.WorkflowRun {
	env.t.Helper()
	header := http.Header{}
	for _, option := range options {
		option(header)
	}
	run, err := env.StartWorkflow(script, function, args, header)
	if err != nil {
		env.t.Fatal(err)
	}
	return run
}

func (env *TestEnvironment) maintainNexus(ctx context.Context, queue, tenantUUID string) {
	env.t.Helper()
	selected, err := env.TenantStore.GetByUUID(ctx, uuid.MustParse(tenantUUID))
	if err != nil {
		env.t.Fatal(err)
	}
	ctx = tenantcontext.WithTenantUUIDInContext(ctx, tenantUUID)
	ctx = tenantcontext.WithTenantIDInContext(ctx, *selected.ID)
	run, err := env.TenantWorkflowExecutor.Execute(ctx, env.TemporalService.GetClient(), workflowexec.TenantStartRequest{ID: workflowexec.AutoID(), Options: client.StartWorkflowOptions{TaskQueue: queue}}, nexus.MaintenanceWorkflow)
	if err != nil {
		env.t.Fatal(err)
	}
	if err := run.Get(ctx, nil); err != nil {
		env.t.Fatal(err)
	}
}

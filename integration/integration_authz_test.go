// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptindexer"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

func TestREPLRoutes_ViewerReadOnly(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t, WithTestUserRole("viewer"))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	t.Run("GET /debug/repl allowed", func(t *testing.T) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, env.ServerURL+"/debug/repl", nil)
		if err != nil {
			t.Fatalf("create request: %v", err)
		}
		res, err := env.HTTPClient().Do(req)
		if err != nil {
			t.Fatalf("GET /debug/repl: %v", err)
		}
		defer res.Body.Close()
		if res.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(res.Body)
			t.Fatalf("status = %d, want %d: %s", res.StatusCode, http.StatusOK, body)
		}
	})

	t.Run("POST /debug/repl forbidden", func(t *testing.T) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, env.ServerURL+"/debug/repl", nil)
		if err != nil {
			t.Fatalf("create request: %v", err)
		}
		res, err := env.HTTPClient().Do(req)
		if err != nil {
			t.Fatalf("POST /debug/repl: %v", err)
		}
		defer res.Body.Close()
		assertForbiddenScope(t, res, rbac.ScopeREPLWrite)
	})

	t.Run("POST /debug/repl/{id}/message forbidden", func(t *testing.T) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, env.ServerURL+"/debug/repl/test-workflow/message", nil)
		if err != nil {
			t.Fatalf("create request: %v", err)
		}
		res, err := env.HTTPClient().Do(req)
		if err != nil {
			t.Fatalf("POST message: %v", err)
		}
		defer res.Body.Close()
		assertForbiddenScope(t, res, rbac.ScopeREPLWrite)
	})
}

func TestREPLRoutes_OperatorCanWrite(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t, WithTestUserRole("operator"))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, env.ServerURL+"/debug/repl", nil)
	if err != nil {
		t.Fatalf("create request: %v", err)
	}
	res, err := env.HTTPClient().Do(req)
	if err != nil {
		t.Fatalf("POST /debug/repl: %v", err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(res.Body)
		t.Fatalf("status = %d, want %d: %s", res.StatusCode, http.StatusOK, body)
	}
}

func withScriptIndexerHTTPRoutes() TestOption {
	return func(env *TestEnvironment) {
		prev := env.Config.SetupEnvBeforeServerListenHook
		env.Config.SetupEnvBeforeServerListenHook = func(env *TestEnvironment) {
			if prev != nil {
				prev(env)
			}
			scriptindexer.New(
				context.Background(),
				env.Store,
				env.Pool,
				env.TemporalService.GetClient(),
				env.Runtime,
				env.logger,
				scriptindexer.Config{EnableSchedules: false},
				env.TemporalWorker,
				env.AuthMux,
				env.TenantWorkflowExecutor,
				env.runtimeBuilder,
			)
		}
	}
}

func TestIndexerRoutes_ViewerReadOnly(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithTestUserRole("viewer"),
		withScriptIndexerHTTPRoutes(),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	t.Run("GET /indexer/workflow_runs allowed", func(t *testing.T) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, env.ServerURL+"/indexer/workflow_runs", nil)
		if err != nil {
			t.Fatalf("create request: %v", err)
		}
		res, err := env.HTTPClient().Do(req)
		if err != nil {
			t.Fatalf("GET /indexer/workflow_runs: %v", err)
		}
		defer res.Body.Close()
		if res.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(res.Body)
			t.Fatalf("status = %d, want %d: %s", res.StatusCode, http.StatusOK, body)
		}
	})

	t.Run("POST /api/v1/indexer/bulk_reindex forbidden", func(t *testing.T) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, env.ServerURL+"/api/v1/indexer/bulk_reindex", strings.NewReader(`{"workflows":[{"workflow_id":"wf-1","run_id":"00000000-0000-4000-8000-000000000001"}]}`))
		if err != nil {
			t.Fatalf("create request: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")

		res, err := env.HTTPClient().Do(req)
		if err != nil {
			t.Fatalf("POST /api/v1/indexer/bulk_reindex: %v", err)
		}
		defer res.Body.Close()
		assertForbiddenScope(t, res, rbac.ScopeIndexerWrite)
	})

	t.Run("POST /api/v1/indexer/bulk_skip_indexing forbidden", func(t *testing.T) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, env.ServerURL+"/api/v1/indexer/bulk_skip_indexing", strings.NewReader(`{"workflows":[{"workflow_id":"wf-1","run_id":"00000000-0000-4000-8000-000000000001"}]}`))
		if err != nil {
			t.Fatalf("create request: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")

		res, err := env.HTTPClient().Do(req)
		if err != nil {
			t.Fatalf("POST /api/v1/indexer/bulk_skip_indexing: %v", err)
		}
		defer res.Body.Close()
		assertForbiddenScope(t, res, rbac.ScopeIndexerWrite)
	})
}

func TestIndexerRoutes_MaintainerCanWrite(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithTestUserRole("maintainer"),
		withScriptIndexerHTTPRoutes(),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	tenantHeader := tenant.DefaultTenantUUID.String()

	t.Run("POST /api/v1/indexer/bulk_reindex allowed", func(t *testing.T) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, env.ServerURL+"/api/v1/indexer/bulk_reindex", strings.NewReader(`{"workflows":[{"workflow_id":"wf-1","run_id":"00000000-0000-4000-8000-000000000001"}]}`))
		if err != nil {
			t.Fatalf("create request: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Tenant-UUID", tenantHeader)

		res, err := env.HTTPClient().Do(req)
		if err != nil {
			t.Fatalf("POST /api/v1/indexer/bulk_reindex: %v", err)
		}
		defer res.Body.Close()
		if res.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(res.Body)
			t.Fatalf("status = %d, want %d: %s", res.StatusCode, http.StatusOK, body)
		}
	})
}

func TestIndexerRoutes_AllowAllOpenForViewer(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithAuthorizer(authz.NewAllowAllAuthorizer()),
		WithTestUserRole("viewer"),
		withScriptIndexerHTTPRoutes(),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	tenantHeader := tenant.DefaultTenantUUID.String()

	t.Run("POST /api/v1/indexer/bulk_reindex allowed", func(t *testing.T) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, env.ServerURL+"/api/v1/indexer/bulk_reindex", strings.NewReader(`{"workflows":[{"workflow_id":"wf-1","run_id":"00000000-0000-4000-8000-000000000001"}]}`))
		if err != nil {
			t.Fatalf("create request: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Tenant-UUID", tenantHeader)

		res, err := env.HTTPClient().Do(req)
		if err != nil {
			t.Fatalf("POST /api/v1/indexer/bulk_reindex: %v", err)
		}
		defer res.Body.Close()
		if res.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(res.Body)
			t.Fatalf("status = %d, want %d: %s", res.StatusCode, http.StatusOK, body)
		}
	})
}

func TestScriptRoutes_OperatorCanNotBulkTerminateWorkflow(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithTestUserRole("operator"),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tenantHeader := tenant.DefaultTenantUUID.String()

	t.Run("POST /api/v1/script/bulk_terminate_workflow forbidden", func(t *testing.T) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, env.ServerURL+"/api/v1/script/bulk_terminate_workflow", strings.NewReader(`{"workflows":[{"workflow_id":"wf-1","run_id":"00000000-0000-4000-8000-000000000001"}],"reason":"authz test"}`))
		if err != nil {
			t.Fatalf("create request: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Tenant-UUID", tenantHeader)

		res, err := env.HTTPClient().Do(req)
		if err != nil {
			t.Fatalf("POST /api/v1/script/bulk_terminate_workflow: %v", err)
		}
		defer res.Body.Close()
		assertForbiddenScope(t, res, rbac.ScopeWorkflowTerminate)
	})
}

func TestScriptRoutes_AdminCanBulkTerminateWorkflow(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithTestUserRole("admin"),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tenantHeader := tenant.DefaultTenantUUID.String()

	t.Run("POST /api/v1/script/bulk_terminate_workflow allowed", func(t *testing.T) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, env.ServerURL+"/api/v1/script/bulk_terminate_workflow", strings.NewReader(`{"workflows":[{"workflow_id":"wf-1","run_id":"00000000-0000-4000-8000-000000000001"}],"reason":"authz test"}`))
		if err != nil {
			t.Fatalf("create request: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Tenant-UUID", tenantHeader)

		res, err := env.HTTPClient().Do(req)
		if err != nil {
			t.Fatalf("POST /api/v1/script/bulk_terminate_workflow: %v", err)
		}
		defer res.Body.Close()
		if res.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(res.Body)
			t.Fatalf("status = %d, want %d: %s", res.StatusCode, http.StatusOK, body)
		}
	})
}

func assertForbiddenScope(t *testing.T, res *http.Response, wantScope string) {
	t.Helper()

	if res.StatusCode != http.StatusForbidden {
		body, _ := io.ReadAll(res.Body)
		t.Fatalf("status = %d, want %d: %s", res.StatusCode, http.StatusForbidden, body)
	}

	var payload struct {
		Error string `json:"error"`
		Scope string `json:"scope"`
	}
	if err := json.NewDecoder(res.Body).Decode(&payload); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if payload.Error != "forbidden" {
		t.Errorf("error = %q, want forbidden", payload.Error)
	}
	if payload.Scope != wantScope {
		t.Errorf("scope = %q, want %q", payload.Scope, wantScope)
	}
}

func slurmAuthzTestOptions(role string, extra ...TestOption) []TestOption {
	opts := []TestOption{
		WithTestUserRole(role),
		WithModuleConfig("testing", ``),
		WithModuleConfig("history", ``),
		WithModuleConfig("noderegistry", ``),
		WithModuleConfig("command", "execution_method = \"ssh\"\ndefault_timeout = \"1m\""),
		WithModuleConfig("ssh", "user = \"testuser\"\npassword = \"testpassword\"\nallow_insecure_host_key = true"),
		WithModuleConfig("slurm", `
sync_interval = "5m"
managed_cluster_ids = ["cluster1"]
scontrol_node_tag = "scontrol-host"
breakfix_batch_size = 5`),
	}
	return append(opts, extra...)
}

const (
	slurmResolveNodeWorkflowsBody = `{"nodes":[{"node_id":"test-node-1","cluster_id":"cluster1"}]}`
	slurmUpdateRackMetadataBody   = `{"owner":"integration-test"}`
	slurmUpdateRackMetadataPath   = "/slurm/racks/cluster1/test-rack/metadata"
)

func TestSlurmRoutes_ViewerReadOnly(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t, slurmAuthzTestOptions("viewer")...)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		env.ServerURL+"/api/v1/slurm/resolve_node_workflows",
		strings.NewReader(slurmResolveNodeWorkflowsBody),
	)
	if err != nil {
		t.Fatalf("create request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	res, err := env.HTTPClient().Do(req)
	if err != nil {
		t.Fatalf("POST /api/v1/slurm/resolve_node_workflows: %v", err)
	}
	defer res.Body.Close()
	assertForbiddenScope(t, res, rbac.ScopeWorkflowOperate)
}

func TestSlurmRoutes_OperatorCanResolveNodeWorkflows(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t, slurmAuthzTestOptions("operator")...)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		env.ServerURL+"/api/v1/slurm/resolve_node_workflows",
		strings.NewReader(slurmResolveNodeWorkflowsBody),
	)
	if err != nil {
		t.Fatalf("create request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	res, err := env.HTTPClient().Do(req)
	if err != nil {
		t.Fatalf("POST /api/v1/slurm/resolve_node_workflows: %v", err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(res.Body)
		t.Fatalf("status = %d, want %d: %s", res.StatusCode, http.StatusOK, body)
	}
}

func TestSlurmRoutes_ViewerCannotUpdateRackMetadata(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t, slurmAuthzTestOptions("viewer")...)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodPut,
		env.ServerURL+slurmUpdateRackMetadataPath,
		strings.NewReader(slurmUpdateRackMetadataBody),
	)
	if err != nil {
		t.Fatalf("create request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	res, err := env.HTTPClient().Do(req)
	if err != nil {
		t.Fatalf("PUT %s: %v", slurmUpdateRackMetadataPath, err)
	}
	defer res.Body.Close()
	assertForbiddenScope(t, res, rbac.ScopeSlurmRackAdmin)
}

func TestSlurmRoutes_MaintainerCanUpdateRackMetadata(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t, slurmAuthzTestOptions("maintainer")...)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodPut,
		env.ServerURL+slurmUpdateRackMetadataPath,
		strings.NewReader(slurmUpdateRackMetadataBody),
	)
	if err != nil {
		t.Fatalf("create request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	res, err := env.HTTPClient().Do(req)
	if err != nil {
		t.Fatalf("PUT %s: %v", slurmUpdateRackMetadataPath, err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(res.Body)
		t.Fatalf("status = %d, want %d: %s", res.StatusCode, http.StatusOK, body)
	}
}

func TestSlurmRoutes_AllowAllOpenForViewer(t *testing.T) {
	t.Parallel()

	opts := slurmAuthzTestOptions("viewer", WithAuthorizer(authz.NewAllowAllAuthorizer()))
	env := NewTestEnvironment(t, opts...)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		env.ServerURL+"/api/v1/slurm/resolve_node_workflows",
		strings.NewReader(slurmResolveNodeWorkflowsBody),
	)
	if err != nil {
		t.Fatalf("create request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	res, err := env.HTTPClient().Do(req)
	if err != nil {
		t.Fatalf("POST /api/v1/slurm/resolve_node_workflows: %v", err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(res.Body)
		t.Fatalf("status = %d, want %d: %s", res.StatusCode, http.StatusOK, body)
	}
}

func TestScriptBundleRoutes_UsePathTenantRole(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithTestUserRole("maintainer"),
		WithDynamicModuleLoading(),
		WithRawTOMLOverrides(`
[rbac]
default_role = "viewer"
`),
	)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	// The injected maintainer role must not grant writes to a viewer-only tenant.
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, env.ServerURL+"/api/v1/tenant/default/edit/bundle", nil)
	if err != nil {
		t.Fatalf("create bundle update request: %v", err)
	}
	res, err := env.HTTPClient().Do(req)
	if err != nil {
		t.Fatalf("update script bundle: %v", err)
	}
	defer res.Body.Close()
	assertForbiddenScope(t, res, rbac.ScopeScriptWrite)
}

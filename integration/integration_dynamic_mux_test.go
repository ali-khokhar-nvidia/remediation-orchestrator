// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"testing"

	"github.com/google/uuid"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

type dynamicMuxRouteConfig struct {
	Value string `toml:"value"`
}

func (c dynamicMuxRouteConfig) Validate() error {
	if c.Value == "" {
		return fmt.Errorf("value is required")
	}
	return nil
}

type dynamicMuxRouteModule struct {
	value string
}

func (m dynamicMuxRouteModule) Doc() string {
	return "dynamic mux route test module"
}

func (m dynamicMuxRouteModule) ToStarDict(*scriptrt.Session, *slog.Logger) scriptrt.StarDict {
	return scriptrt.StarDict{}
}

func (m dynamicMuxRouteModule) RegisterAuthorizedRoutes(mux *authz.AuthorizedMux) {
	mux.HandlePublicFunc("GET /dynamic-mux-test", func(w http.ResponseWriter, r *http.Request) {
		temporalRuntime, ok := temporalutil.WorkflowDispatchContextFromContext(r.Context())
		if !ok {
			http.Error(w, "missing workflow dispatch context", http.StatusInternalServerError)
			return
		}
		_, _ = fmt.Fprintf(w, "%s:%s", m.value, temporalRuntime.TaskQueue)
	})
}

func dynamicMuxRouteSpec() moduleloader.ModuleSpecConstructor {
	return moduleloader.NewModuleSpec("dynamicmuxroute", func(cfg *dynamicMuxRouteConfig, parsed *moduleloader.ParsedTOMLConfig, infra moduleloader.ModuleInfra, l *modules.Loader, w worker.Worker) (scriptrt.Module, error) {
		return dynamicMuxRouteModule{value: cfg.Value}, nil
	})
}

func TestDynamicTenantMuxServesRouteFromLatestConfig(t *testing.T) {
	t.Parallel()

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithModuleConfig("dynamicmuxroute", `value = "first"`),
		WithAdditionalDynamicModuleSpec(dynamicMuxRouteSpec()),
	)

	const tenantID = "dynamic-mux-tenant"
	tenantUUID := env.CreateTestTenant(tenantID)
	initialWant := fmt.Sprintf("first:%s", env.TemporalWorker.TaskQueue())
	if got := requestDynamicMuxTestRoute(t, env, tenantUUID); got != initialWant {
		t.Fatalf("initial dynamic route body = %q, want %q", got, initialWant)
	}

	updatedConfig := `datacenter = "dynamic-mux-tenant"
env_color = "#76b900"

[modules.dynamicmuxroute]
value = "second"
`
	if err := env.TenantStore.UpsertDefaultTenant(env.Context(), tenantUUID, tenantID, updatedConfig); err != nil {
		t.Fatalf("failed to update tenant config: %v", err)
	}

	updatedWant := fmt.Sprintf("second:%s", env.TemporalWorker.TaskQueue())
	if got := requestDynamicMuxTestRoute(t, env, tenantUUID); got != updatedWant {
		t.Fatalf("updated dynamic route body = %q, want %q", got, updatedWant)
	}
}

func requestDynamicMuxTestRoute(t *testing.T, env *TestEnvironment, tenantUUID uuid.UUID) string {
	t.Helper()

	u, err := url.JoinPath(env.ServerURL, "dynamic-mux-test")
	if err != nil {
		t.Fatalf("failed to build dynamic mux test URL: %v", err)
	}
	req, err := http.NewRequest(http.MethodGet, u, nil)
	if err != nil {
		t.Fatalf("failed to build dynamic mux test request: %v", err)
	}
	req.Header.Set(router.TenantHeader, tenantUUID.String())

	resp, err := env.HTTPClient().Do(req)
	if err != nil {
		t.Fatalf("dynamic mux request failed: %v", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("failed to read dynamic mux response: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("dynamic mux status = %d, want %d: %s", resp.StatusCode, http.StatusOK, string(body))
	}
	return string(body)
}

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexus

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/internal/nexusidentity"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexusdiscovery"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexuslifecycle"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/interceptor"
)

// ModuleConfig is decoded by the ordinary module configuration parser.
type ModuleConfig = nexuslifecycle.TenantConfig

// lookupResult says whether a run may call a service. Each field counts only if
// those above it let the call through.
type lookupResult struct {
	Allowed     bool // by the tenant's configuration
	Unavailable bool // not deployed, or retired
	nexusdiscovery.LookupResult
	EndpointMissing bool // the Temporal cluster has no such endpoint
}

type moduleDependencies struct{ infra modules.Infra }

func init() {
	worker.RegisterModuleInterceptor(func() interceptor.WorkerInterceptor { return nexusidentity.NewInterceptor() })
	modules.RegisterConstruct("nexus", func(cfg *ModuleConfig, _ *modules.Loader, infra modules.Infra, w worker.Worker) (scriptrt.Module, error) {
		m := newModule(w, *cfg)
		if !infra.MetadataOnly && infra.Pool != nil {
			m.dependencies = &moduleDependencies{infra: infra}
		}
		store := nexuslifecycle.Store{Pool: infra.Pool}
		m.lookup = temporalutil.RegisterActivity(w, "nexus", "lookup", func(ctx context.Context, in nexuslifecycle.AcquireArgs) (*lookupResult, error) {
			out := &lookupResult{Allowed: m.policy.Allows(in.Service)}
			if !out.Allowed {
				return out, nil
			}
			// Record the run before it can send anything, so that retirement finds it.
			err := nexuslifecycle.Acquire(ctx, store, in)
			if errors.Is(err, nexuslifecycle.ErrUnavailable) {
				out.Unavailable = true
				return out, nil
			}
			if err != nil {
				return nil, err
			}
			observed, err := queryDiscovery(ctx, activity.GetClient(ctx), discoveryQuery{Service: in.Service})
			var missing *serviceerror.NotFound
			if err != nil && !errors.As(err, &missing) {
				return nil, err
			}
			out.LookupResult = observed.Result
			if !out.Ready {
				return out, nil
			}
			endpoint, err := checkEndpoint(ctx, checkEndpointArgs{Endpoint: in.Service.Endpoint})
			if err != nil {
				return nil, err
			}
			out.EndpointMissing = endpoint.Missing
			return out, nil
		}, temporalutil.Timeout{StartToClose: 10 * time.Second, ScheduleToClose: time.Minute})
		w.RegisterWorkflow(DiscoveryWorkflowID, m.discoveryWorkflow)
		m.registerMaintenance(w, infra.Pool)
		return m, nil
	})
	modules.RegisterModuleDescriptor("nexus", modules.ModuleRegistration{
		ParseConfig: func(raw json.RawMessage) (modules.ModuleConfig, error) {
			var cfg ModuleConfig
			if err := json.Unmarshal(raw, &cfg); err != nil {
				return nil, err
			}
			return &cfg, cfg.Validate()
		},
	})
}

// RegisterAuthorizedRoutes exposes Nexus administration through ordinary module routes.
func (m *Module) RegisterAuthorizedRoutes(mux *authz.AuthorizedMux) {
	if m.dependencies == nil {
		return
	}
	infra := m.dependencies.infra
	(&discoveryAdmin{logger: infra.Logger}).RegisterRoutes(mux)
	nexuslifecycle.NewServer(infra.Logger, nexuslifecycle.Store{Pool: infra.Pool}).RegisterRoutes(mux)
}

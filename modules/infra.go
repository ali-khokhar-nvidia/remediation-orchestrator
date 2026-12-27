// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package modules

import (
	"context"
	"fmt"
	"io"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// Infra is the platform a module is handed at construction, the process
// services plus the tenant's top-level config. It lives in modules because a
// module constructor names it and moduleloader imports every module package.
// A singleton that belongs to one module stays in that module's package.
type Infra struct {
	Pool   *pgxpool.Pool
	Logger *slog.Logger
	Store  store.Store
	// runtime is the one the module will belong to. A module doesn't get it: Maestro starts
	// workflows with it, and REPL runs code.
	runtime *scriptrt.Runtime
	// TenantWorkflowExecutor resolves the tenant a workflow runs as. Nil is a
	// wiring bug: workflowexec.MustTenantExecutor panics on it, since a silent
	// single-tenant default would leave a multitenant process unscoped.
	// NoopInfra sets a single-tenant one.
	TenantWorkflowExecutor *workflowexec.TenantExecutor
	// Config is the top-level, module-independent part of the tenant's TOML:
	// datacenter, CSP, hostnames, plus the cluster ID the loader resolves.
	// Constructors read it instead of the parsed file, which stays private to
	// the loader.
	Config Config
	// Core provides access to the process-level Remediation Orchestrator
	// instance. The static loader supplies it, but the dynamic loader leaves
	// it nil. A registered module that needs it declares SingleTenantOnly on
	// its config, and any other constructor calls RequireCore, which returns
	// ErrSingleTenantOnly when it is nil.
	Core *core.Maestro
	// WarnUnresolvedName logs that a module name an operator set loads no
	// module. The loader sets it for each build and leaves it nil when the
	// build does not run modules. LoadConfiguredNamed calls it.
	WarnUnresolvedName func(setting, name string)
	// MetadataOnly marks a build that reads registrations and bindings and
	// never runs an activity. A constructor may then skip a dependency only
	// activities use, as claim does with the pool.
	MetadataOnly bool
}

// SetRuntime sets the runtime that the modules are built for. The dynamic loader calls it. The
// static loader sets Core instead, which has the runtime.
func (infra *Infra) SetRuntime(rt *scriptrt.Runtime) {
	infra.runtime = rt
}

// HasRuntime reports whether the modules are built for a runtime. Without one, Maestro can't start
// workflows and REPL can't run code.
func (infra Infra) HasRuntime() bool {
	return infra.Core != nil || infra.runtime != nil
}

// REPL runs code with the modules of the runtime that the module will belong to.
func (infra Infra) REPL() scriptrt.REPL {
	if infra.Core != nil {
		return infra.Core.REPL()
	}
	return scriptrt.NewREPL(infra.runtime)
}

// Maestro is the workflow-flavoured Maestro a constructor hands its module:
// the process one under the static loader, a minimal one otherwise.
func (infra Infra) Maestro(w worker.Worker) *core.Maestro {
	if infra.Core != nil {
		return infra.Core
	}
	return core.NewWorkflowMinimal(infra.Store, infra.runtime, w, infra.TenantWorkflowExecutor)
}

// MaestroCtx is Maestro for context-flavoured operations, which need the
// Temporal client; the minimal form takes it from ctx at call time.
func (infra Infra) MaestroCtx(ctx context.Context, w worker.Worker) *core.Maestro {
	if infra.Core != nil {
		return infra.Core
	}
	return core.NewMinimal(ctx, infra.Store, infra.runtime, w, infra.TenantWorkflowExecutor)
}

// GetWorkflowArgs reads a workflow's arguments through the process client when
// there is one, else through the client the activity context carries.
func (infra Infra) GetWorkflowArgs(ctx context.Context, workflowID, runID string, out any) error {
	if infra.Core != nil {
		return infra.Core.GetWorkflowArgs(ctx, workflowID, runID, out)
	}
	tc := temporalutil.ClientFromContext(ctx)
	if tc == nil {
		return fmt.Errorf("temporal client missing from context for workflow_id=%s run_id=%s", workflowID, runID)
	}
	return (&core.Maestro{Client: tc}).GetWorkflowArgs(ctx, workflowID, runID, out)
}

// RequireCore gates the modules that only run under the static loader: they
// hold the process Temporal client, take the whole core.Maestro, or keep
// process-wide state keyed by module name. Without Core it returns
// ErrSingleTenantOnly, so under the dynamic loader they read as not configured
// and LoadAll skips them.
func (infra Infra) RequireCore(name string) error {
	if infra.Core == nil {
		return fmt.Errorf("%q: %w", name, ErrSingleTenantOnly)
	}
	return nil
}

// NoopInfra returns an Infra with safe defaults for fields that are unavailable
// inside a workflow context. Modules constructed with it produce valid starlark
// bindings; actual work is dispatched via activities to the Temporal worker
// where real infra is available.
func NoopInfra() Infra {
	return Infra{
		Logger:                 slog.New(slog.NewTextHandler(io.Discard, nil)),
		TenantWorkflowExecutor: workflowexec.NewTenantExecutor(workflowexec.ModeSingle),
	}
}

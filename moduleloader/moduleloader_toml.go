// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package moduleloader

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

var DynamicLoading bool

type scopedRouteProvider interface {
	RegisterAuthorizedRoutes(*authz.AuthorizedMux)
}

// clusterIDSource is a module config that names the deployment's cluster.
type clusterIDSource interface {
	ResolveClusterID() string
}

// maintenanceModeManager is a module that switches the deployment in and out
// of maintenance mode.
type maintenanceModeManager interface {
	SetMaintenanceMode(ctx context.Context, enabled bool, updatedBy string) error
}

func registerModuleRoutes(authMux *authz.AuthorizedMux, mods map[string]scriptrt.Module) {
	if authMux == nil {
		return
	}
	for _, mod := range mods {
		if scoped, ok := mod.(scopedRouteProvider); ok {
			scoped.RegisterAuthorizedRoutes(authMux)
		}
	}
}

type persistentWorkflowProvider interface {
	PersistentWorkflowSpecs() []temporalutil.PersistentWorkflowSpec
}

type fileSourceProvider interface {
	FileSourceSpecs() []scriptrt.FileSourceSpec
}

// ModuleLoadResult holds the output of NewModulesFromParsedTOMLConfig.
type ModuleLoadResult struct {
	Modules    *scriptrt.Modules
	UIRegistry *tenant.UIRegistry
	// MaintenanceModeSetter is wired up here (inside the moduleloader) to avoid
	// Bazel duplicate-package type-identity issues that break type assertions in main.
	MaintenanceModeSetter func(ctx context.Context, enabled bool, updatedBy string) error
}

type moduleLoadOptions struct {
	constructors    map[string]modules.Constructor
	additionalSpecs []ModuleSpecConstructor
}

// ModuleLoadOption supplies construction-only module dependencies.
type ModuleLoadOption func(*moduleLoadOptions)

// WithConstructorForTest builds the named registered module with construct
// instead of its registered constructor, for a dependency its config cannot
// carry, such as a simulator transport. It matches exact registrations only,
// so a family member keeps its family's constructor. Production callers do
// not pass this option.
func WithConstructorForTest[T any, PT interface {
	*T
	modules.ModuleConfig
}](name string, construct func(cfg PT, l *modules.Loader, infra modules.Infra, w worker.Worker) (scriptrt.Module, error)) ModuleLoadOption {
	return func(loadOptions *moduleLoadOptions) {
		if loadOptions.constructors == nil {
			loadOptions.constructors = map[string]modules.Constructor{}
		}
		loadOptions.constructors[name] = modules.NewConstructor(name, construct)
	}
}

// WithModuleForTest adds a module that is not registered and has no config. It
// loads together with the registered ones. With DynamicLoading it is left out,
// like every module that a tenant's runtime loads. Production callers do not
// pass this option.
func WithModuleForTest(name string, construct func(w worker.Worker) scriptrt.Module) ModuleLoadOption {
	return func(loadOptions *moduleLoadOptions) {
		loadOptions.additionalSpecs = append(loadOptions.additionalSpecs, newModuleSpec(name, false, true,
			func(_ *ParsedTOMLConfig, _ ModuleInfra, _ *modules.Loader, w worker.Worker) (scriptrt.Module, error) {
				module := construct(w)
				if module == nil {
					return nil, fmt.Errorf("test module %q is nil", name)
				}
				return module, nil
			}))
	}
}

// resolveClusterID returns the validated, nonempty ID from the configured
// source, or the override if that configuration is absent or invalid.
// Slurm is the sole supported source, so no provider precedence is needed.
func resolveClusterID(p *ParsedTOMLConfig) string {
	for _, r := range modules.RegisteredConstructs() {
		if _, ok := r.NewConfig().(clusterIDSource); !ok {
			continue
		}
		if cfg, err := registryConfig(p, r); err == nil {
			return cfg.(clusterIDSource).ResolveClusterID()
		}
	}
	return p.clusterIDOverride
}

// ValidateConfiguredModuleConfigs applies the same typed decoding and
// ModuleConfig checks used by the runtime loader to every recognized
// [modules] table. A table with a registered constructor, or a member of a
// registered family, validates through the registry. Other tables are left
// opaque for extension modules.
func ValidateConfiguredModuleConfigs(config *ParsedTOMLConfig) error {
	names := make([]string, 0, len(config.modules))
	for name := range config.modules {
		names = append(names, name)
	}
	sort.Strings(names)

	for _, name := range names {
		if err := validateConfiguredModuleConfig(config, name); err != nil {
			return err
		}
	}
	return nil
}

// validateConfiguredModuleConfig validates a table the way the loader decodes
// it. A table that is neither registered nor a member of a registered family
// belongs to an extension, which onboarding does not validate.
func validateConfiguredModuleConfig(config *ParsedTOMLConfig, name string) error {
	if r, ok := modules.LookupConstruct(name); ok {
		return validateRegistered(config, r)
	}
	if family, isMember := modules.FamilyFor(name); isMember {
		return validateRegistered(config, family.Instance(name))
	}
	return nil
}

// validateRegistered decodes and validates r's table the way the loader does
// before it builds r.
func validateRegistered(config *ParsedTOMLConfig, r modules.Registered) error {
	if _, err := registryConfig(config, r); err != nil {
		return fmt.Errorf("module config %q: %w", r.Name, err)
	}
	return nil
}

// inProcessRuntime reports whether the static loader builds name under
// DynamicLoading, into the process-wide runtime that compiles scripts before
// any tenant is known. A builtin always joins, since scripts call its
// functions by bare name. Any other module joins by declaring ProcessRuntime
// on its config. Everything else is per tenant.
func inProcessRuntime(name string) bool {
	r, ok := modules.LookupConstruct(name)
	return ok && (r.Builtin || r.ProcessRuntime)
}

// loadStaticModules loads specs and returns the load error of any registered
// builtin LoadAll did not build. A builtin is never optional, since scripts
// call its functions by bare name, but LoadAll skips a module that reads as
// not configured, such as one whose hard dependency is a tenant module stubbed
// under DynamicLoading.
func loadStaticModules(specs []modules.ModuleSpec) ([]modules.ModuleFeatures, error) {
	loader := modules.NewLoader(specs...)
	loaded, err := loader.LoadAll()
	if err != nil {
		return nil, err
	}
	for _, r := range modules.RegisteredConstructs() {
		if !r.Builtin {
			continue
		}
		if _, err = loader.LoadByName(r.Name); err != nil {
			return nil, fmt.Errorf("builtin %q did not load: %w", r.Name, err)
		}
	}
	return loaded, nil
}

// NewModulesFromParsedTOMLConfig builds the single-tenant module set from the
// same spec list the dynamic loader uses, against the process worker and
// Maestro, then wires routes, file sources, materialized views, persistent
// workflows and the UI registry, which stay process-wide.
func NewModulesFromParsedTOMLConfig(
	ctx context.Context,
	parsedTOMLConfig *ParsedTOMLConfig,
	authMux *authz.AuthorizedMux,
	dbPool *pgxpool.Pool,
	logger *slog.Logger,
	m *core.Maestro,
	opts ...ModuleLoadOption,
) (*ModuleLoadResult, error) {
	loadOptions := moduleLoadOptions{}
	for _, opt := range opts {
		opt(&loadOptions)
	}
	c := parsedTOMLConfig.moduleConfig
	w := m.Worker
	tc := m.Client

	infra := ModuleInfra{
		Infra: modules.Infra{
			Pool:                   dbPool,
			Logger:                 logger,
			Store:                  m.Store,
			Runtime:                m.Runtime,
			TenantWorkflowExecutor: m.TenantWorkflowExecutor,
			Config:                 c,
			Core:                   m,
		},
		constructors: loadOptions.constructors,
	}

	specs := moduleSpecs(parsedTOMLConfig, infra, loadOptions.additionalSpecs...)
	if DynamicLoading {
		// Tenant modules stay in the list as not-configured stubs rather than
		// vanishing, so a process-runtime module's optional dependency on one
		// reads as absent, the way it does on a deployment without that table.
		for i, spec := range specs {
			if inProcessRuntime(spec.Name) {
				continue
			}
			name := spec.Name
			specs[i].Load = func(*modules.Loader) (modules.ModuleFeatures, error) {
				return modules.ModuleFeatures{}, fmt.Errorf("%w: %q is loaded per tenant", modules.ErrDependencyNotConfigured, name)
			}
		}
	}
	loaded, err := loadStaticModules(specs)
	if err != nil {
		return nil, err
	}
	maintenanceModeSetter, err := findMaintenanceModeSetter(loaded)
	if err != nil {
		return nil, err
	}
	slices.SortFunc(loaded, func(a, b modules.ModuleFeatures) int { return strings.Compare(a.Name, b.Name) })

	mods := map[string]scriptrt.Module{}
	var options []scriptrt.ModuleOptions
	for _, features := range loaded {
		if features.Module == nil {
			continue
		}
		if features.IsBuiltin {
			options = append(options, scriptrt.WithBuiltin(features.Module))
			continue
		}
		mods[features.Name] = features.Module
		options = append(options, scriptrt.WithModule(features.Name, features.Module))
	}

	registerModuleRoutes(authMux, mods)
	registerFileSources(mods)

	// Register materialized view refresh schedules for modules that implement MaterializedViewProvider
	if dbPool != nil {
		m.MaterializedViewManager = core.NewMaterializedViewManager(dbPool, tc, w, logger)

		for moduleName, mod := range mods {
			if provider, ok := mod.(core.MaterializedViewProvider); ok {
				for _, mvConfig := range provider.MaterializedViewManagerConfigs() {
					if err := m.MaterializedViewManager.Register(ctx, mvConfig); err != nil {
						logger.Warn("Failed to register materialized view refresh",
							"module", moduleName,
							"view", mvConfig.Name,
							"error", err)
					}
				}
			}
		}
	}

	runtimeCtx := tenantcontext.WithTenantUUIDInContext(ctx, tenant.DefaultTenantUUID.String())
	if err := registerPersistentWorkflows(runtimeCtx, mods, w, tc); err != nil {
		return nil, err
	}

	// Collect UI registrations from modules that implement UIRegistrar
	reg := tenant.NewUIRegistry()
	for _, mod := range mods {
		if registrar, ok := mod.(tenant.UIRegistrar); ok {
			reg.Register(registrar.RegisterUI())
		}
	}

	return &ModuleLoadResult{
		Modules:               scriptrt.NewModules(options...),
		UIRegistry:            reg,
		MaintenanceModeSetter: maintenanceModeSetter,
	}, nil
}

// findMaintenanceModeSetter returns SetMaintenanceMode of the one loaded
// module that is a maintenanceModeManager, or nil when none is loaded. Two
// would leave the switch ambiguous, so they fail the load.
func findMaintenanceModeSetter(loaded []modules.ModuleFeatures) (func(ctx context.Context, enabled bool, updatedBy string) error, error) {
	var names []string
	var manager maintenanceModeManager
	for _, features := range loaded {
		if m, ok := features.Module.(maintenanceModeManager); ok {
			names = append(names, features.Name)
			manager = m
		}
	}
	switch len(names) {
	case 0:
		return nil, nil
	case 1:
		return manager.SetMaintenanceMode, nil
	default:
		slices.Sort(names)
		return nil, fmt.Errorf("maintenance mode has more than one module to switch it: %s", strings.Join(names, ", "))
	}
}

func registerPersistentWorkflows(ctx context.Context, moduleMap map[string]scriptrt.Module, w worker.Worker, tc client.Client) error {
	for _, registration := range modules.RegisteredConstructs() {
		for _, spec := range registration.GlobalPersistentWorkflows {
			if err := registerPersistentWorkflow(ctx, registration.Name, spec, w, tc); err != nil {
				return err
			}
		}
	}
	for moduleName, mod := range moduleMap {
		provider, ok := mod.(persistentWorkflowProvider)
		if !ok {
			continue
		}
		for _, spec := range provider.PersistentWorkflowSpecs() {
			if err := registerPersistentWorkflow(ctx, moduleName, spec, w, tc); err != nil {
				return err
			}
		}
	}
	return nil
}

func registerPersistentWorkflow(ctx context.Context, moduleName string, spec temporalutil.PersistentWorkflowSpec, w worker.Worker, tc client.Client) error {
	w.RegisterWorkflow(spec.WorkflowName, spec.Workflow)
	if err := temporalutil.StartOrSignalGlobalPersistentWorkflow(ctx, tc, w.TaskQueue(), spec); err != nil {
		return fmt.Errorf("failed to apply persistent workflow %s for module %s: %w", spec.WorkflowID, moduleName, err)
	}
	return nil
}

func registerFileSources(moduleMap map[string]scriptrt.Module) {
	registerFileSourceSpecs(moduleMap, scriptrt.RegisterFileSource)
}

func registerFileSourceSpecs(moduleMap map[string]scriptrt.Module, register func(string, scriptrt.FileSource)) {
	for _, mod := range moduleMap {
		provider, ok := mod.(fileSourceProvider)
		if !ok {
			continue
		}
		for _, spec := range provider.FileSourceSpecs() {
			register(spec.Name, spec.Source)
		}
	}
}

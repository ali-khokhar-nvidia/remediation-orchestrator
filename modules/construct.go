// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package modules

import (
	"fmt"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// Constructor builds a module from its decoded config and the platform. The
// config is the pointer type the module registered with RegisterConstruct.
// The loader decodes it before calling, so a constructor never sees raw TOML
// or JSON. w is a real Temporal worker under the static loader and a
// capturing one under the dynamic loader, which is why a constructor must
// register everything through w and never keep it.
type Constructor func(cfg ModuleConfig, l *Loader, infra Infra, w worker.Worker) (scriptrt.Module, error)

// AutoLoader marks a config whose module loads on every tenant whether or not
// its table appears in the TOML. The constructor then receives the zero value.
type AutoLoader interface {
	AutoLoad() bool
}

// Builtin marks a config whose module exposes its Starlark functions at the
// top level (register_workflow) rather than under the module name.
type Builtin interface {
	Builtin() bool
}

// ProcessRuntime marks a config whose module the static loader builds under
// DynamicLoading too, into the process-wide runtime that compiles scripts
// before any tenant is known. A builtin joins without it, since scripts call
// a builtin's functions by bare name. The marker is for any other module the
// runtime needs to compile scripts.
type ProcessRuntime interface {
	ProcessRuntime() bool
}

// SingleTenantOnly marks a config whose module only the static loader builds,
// since the module needs Infra.Core. A tenant build still decodes and
// validates the module's table, then reads the module as not configured with
// ErrSingleTenantOnly, which the tenant skip report counts as by design.
type SingleTenantOnly interface {
	SingleTenantOnly() bool
}

// Submodule marks a config whose module loads whenever the named parent's
// table is present, whether or not it has a table of its own.
type Submodule interface {
	ParentModule() string
}

// LegacyWorkflowNamer marks a config whose module registers workflows under
// bare names instead of "<module>/<func>". The dynamic dispatcher routes each
// listed bare name to "<module>/<name>", including in-flight executions whose
// history recorded the bare name.
type LegacyWorkflowNamer interface {
	LegacyWorkflowNames() []string
}

// PageServer marks a config whose module serves UI pages under a path prefix.
// A tenant that does not load the module answers GETs under that prefix with a
// "not enabled" page named PageName, since navigation can still link there.
type PageServer interface {
	PagePrefix() string
	PageName() string
}

// RegisterConstruct records how to build the named module and the config type
// the loaders decode its table into. It is the one call a module makes to
// exist in both loaders. Onboarding offers the module only after
// RegisterModuleDescriptor, which can then leave ParseConfig nil to decode
// into this config type.
// A second registration for the same name panics, since two constructors for
// one name can only mean a copy-paste in an init.
func RegisterConstruct[T any, PT interface {
	*T
	ModuleConfig
}](name string, construct func(cfg PT, l *Loader, infra Infra, w worker.Worker) (scriptrt.Module, error)) {
	reg := moduleRegistry[name]
	if reg.construct != nil {
		panic(fmt.Sprintf("modules: constructor for %q registered twice", name))
	}
	reg.construct = NewConstructor(name, construct)
	reg.newConfig = func() ModuleConfig { return PT(new(T)) }
	putRegistration(name, reg)
}

// NewConstructor adapts a constructor that takes the module's own config type
// to a Constructor. A test that builds a registered module with different
// construction options goes through it too, so both check the config type the
// same way.
func NewConstructor[T any, PT interface {
	*T
	ModuleConfig
}](name string, construct func(cfg PT, l *Loader, infra Infra, w worker.Worker) (scriptrt.Module, error)) Constructor {
	return func(cfg ModuleConfig, l *Loader, infra Infra, w worker.Worker) (scriptrt.Module, error) {
		typed, ok := cfg.(PT)
		if !ok {
			return nil, fmt.Errorf("module %q: config is %T, want %T", name, cfg, PT(nil))
		}
		return construct(typed, l, infra, w)
	}
}

// Registered is a module that registered a constructor, with the loading
// shape its config declares through the optional interfaces.
type Registered struct {
	Name                      string
	Construct                 Constructor
	GlobalPersistentWorkflows []temporalutil.PersistentWorkflowSpec
	// The fields below mirror AutoLoader, Builtin, ProcessRuntime,
	// SingleTenantOnly, Submodule, LegacyWorkflowNamer and PageServer on the
	// config type, read once at lookup so loaders do not type-assert.
	AutoLoad            bool
	Builtin             bool
	ProcessRuntime      bool
	SingleTenantOnly    bool
	Parent              string
	LegacyWorkflowNames []string
	PagePrefix          string
	PageName            string

	newConfig func() ModuleConfig
}

// NewConfig returns a fresh config of the registered type for a loader to
// decode the module's table into. It is the zero value the constructor sees
// for an AutoLoad module whose table is absent.
func (r Registered) NewConfig() ModuleConfig {
	return r.newConfig()
}

// LookupConstruct returns the registered constructor for name, if any.
func LookupConstruct(name string) (Registered, bool) {
	reg, ok := moduleRegistry[name]
	if !ok || reg.construct == nil {
		return Registered{}, false
	}
	return describe(name, reg), true
}

// RegisteredConstructs returns every module with a constructor, in
// registration order, so both loaders build the same set from one source.
func RegisteredConstructs() []Registered {
	out := make([]Registered, 0, len(moduleOrder))
	for _, name := range moduleOrder {
		reg := moduleRegistry[name]
		if reg.construct == nil {
			continue
		}
		out = append(out, describe(name, reg))
	}
	return out
}

func describe(name string, reg ModuleRegistration) Registered {
	r := Registered{Name: name, Construct: reg.construct, GlobalPersistentWorkflows: reg.GlobalPersistentWorkflows, newConfig: reg.newConfig}
	cfg := reg.newConfig()
	if a, ok := cfg.(AutoLoader); ok {
		r.AutoLoad = a.AutoLoad()
	}
	if b, ok := cfg.(Builtin); ok {
		r.Builtin = b.Builtin()
	}
	if p, ok := cfg.(ProcessRuntime); ok {
		r.ProcessRuntime = p.ProcessRuntime()
	}
	if s, ok := cfg.(SingleTenantOnly); ok {
		r.SingleTenantOnly = s.SingleTenantOnly()
	}
	if s, ok := cfg.(Submodule); ok {
		r.Parent = s.ParentModule()
	}
	if n, ok := cfg.(LegacyWorkflowNamer); ok {
		r.LegacyWorkflowNames = n.LegacyWorkflowNames()
	}
	if p, ok := cfg.(PageServer); ok {
		r.PagePrefix = p.PagePrefix()
		r.PageName = p.PageName()
	}
	return r
}

// RegisteredNames reports constructor names without creating configs or modules.
// Documentation inventory must remain available even when services are offline.
func RegisteredNames() []string {
	names := make([]string, 0, len(moduleOrder))
	for _, name := range moduleOrder {
		if moduleRegistry[name].construct != nil {
			names = append(names, name)
		}
	}
	return names
}

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package modules

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"

	"github.com/BurntSushi/toml"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

// ModuleInputParser parses module-specific JSON into a ModuleConfig.
type ModuleInputParser func(raw json.RawMessage) (ModuleConfig, error)

// DependencyDeclarer is an optional interface a ModuleConfig may implement to
// declare other modules that must be configured whenever this one is.
// The returned names must match the registration key of the depended-on module.
type DependencyDeclarer interface {
	Dependencies() []string
}

// ModuleDependencies returns the dependency names declared by the named
// module's ModuleConfig, or nil if the module is not registered or its config
// does not implement DependencyDeclarer.
func ModuleDependencies(name string) []string {
	reg, ok := moduleRegistry[name]
	if !ok {
		return nil
	}
	dep, ok := prototypeConfig(name, reg).(DependencyDeclarer)
	if !ok {
		return nil
	}
	return dep.Dependencies()
}

// ModuleRegistration bundles what a module registers: an onboarding parser and
// form descriptor, and a constructor for the loaders. Each part is optional.
type ModuleRegistration struct {
	// ParseConfig decodes the module's config for tenant onboarding. When it
	// is nil and the module registered a constructor, the registry decodes
	// into the constructor's config type through its toml tags. It must turn
	// a JSON null into the empty config, which the registry reads the form
	// and dependencies from, and registration panics when it cannot.
	ParseConfig ModuleInputParser
	// ConfigDescriptor is a hand-written form. A config with a
	// ConfigDescriptor method carries its form there instead, and setting
	// both panics.
	// TODO: delete once every hand-written form is a ConfigDescriptor method on its config.
	ConfigDescriptor *ModuleConfigDescriptor

	// GlobalPersistentWorkflows are process resources that do not depend on
	// tenant configuration. They start even when this module is tenant-only.
	GlobalPersistentWorkflows []temporalutil.PersistentWorkflowSpec

	// construct builds the module for both loaders, and newConfig returns the
	// empty config they decode its table into. Only RegisterConstruct sets
	// them, together, so the config type is checked.
	construct Constructor
	newConfig func() ModuleConfig

	// onboard records a RegisterModuleDescriptor call, a module's one opt-in
	// to onboarding, so a constructor alone never puts a module, single-tenant
	// ones included, in the wizard.
	onboard bool
}

var (
	moduleRegistry = map[string]ModuleRegistration{}
	// moduleOrder preserves the order in which modules were registered, so callers
	// that want to iterate the registry (e.g. the onboarding form) get a deterministic
	// order that mirrors package import order rather than Go's randomized map iteration.
	moduleOrder []string
)

// RegisterModuleDescriptor offers a module in tenant onboarding. Each module
// calls this in its init() function. A registration may leave ParseConfig
// nil, and the registry then derives one from the module's constructor, and
// may leave ConfigDescriptor nil when the config has a ConfigDescriptor
// method. A constructor already registered for the name is kept, so
// RegisterConstruct and this call can appear in either order within a
// module's init.
func RegisterModuleDescriptor(name string, reg ModuleRegistration) {
	existing := moduleRegistry[name]
	reg.construct, reg.newConfig = existing.construct, existing.newConfig
	reg.onboard = true
	putRegistration(name, reg)
}

func putRegistration(name string, reg ModuleRegistration) {
	prototypeConfig(name, reg)
	checkOneForm(name, reg)
	if _, exists := moduleRegistry[name]; !exists {
		moduleOrder = append(moduleOrder, name)
	}
	moduleRegistry[name] = reg
}

// checkOneForm panics when a module has a hand-written form and its config
// also has a ConfigDescriptor method, since the registry could only show one
// of them and the other would drift unseen.
func checkOneForm(name string, reg ModuleRegistration) {
	if reg.ConfigDescriptor == nil {
		return
	}
	if _, ok := prototypeConfig(name, reg).(ConfigDescriber); ok {
		panic(fmt.Sprintf("modules: %q sets ConfigDescriptor and its config has a ConfigDescriptor method", name))
	}
}

// parserOf returns the module's onboarding parser: its ParseConfig, else one
// that decodes into the constructor's config through toml tags. A module
// that never called RegisterModuleDescriptor has none.
func parserOf(reg ModuleRegistration) ModuleInputParser {
	switch {
	case reg.ParseConfig != nil:
		return reg.ParseConfig
	case reg.onboard && reg.newConfig != nil:
		return parseThroughTOML(reg.newConfig)
	}
	return nil
}

// prototypeConfig returns the module's empty config, or nil when the module
// has no parser. putRegistration calls it for every registration, so a parser
// that rejects null panics at init and never reaches a later caller.
func prototypeConfig(name string, reg ModuleRegistration) ModuleConfig {
	parse := parserOf(reg)
	if parse == nil {
		return nil
	}
	cfg, err := parse(json.RawMessage("null"))
	if err != nil {
		panic(fmt.Sprintf("modules: %q ParseConfig rejects null, so the registry has no empty config to read its form from: %v", name, err))
	}
	return cfg
}

// parserFor returns the onboarding parser for the named module. A name with
// no registration of its own, such as bcm_primary, parses through its
// family's config, the config the loaders build it from, once OnboardFamily
// offers the family. A registered name never falls back to a family, so a
// module with only a constructor stays unknown whatever its prefix.
func parserFor(name string) ModuleInputParser {
	if reg, ok := moduleRegistry[name]; ok {
		return parserOf(reg)
	}
	if family, ok := FamilyFor(name); ok && family.onboard {
		return parseThroughTOML(family.newConfig)
	}
	return nil
}

// ParseModuleInput dispatches to the named module's parser, or to its
// family's config for a named member.
func ParseModuleInput(name string, raw json.RawMessage) (ModuleConfig, error) {
	parse := parserFor(name)
	if parse == nil {
		return nil, fmt.Errorf("unknown module: %s", name)
	}
	return parse(raw)
}

// HasParseConfig reports whether the named module registered its own
// ParseConfig, which decodes JSON input itself. Without one, JSON input
// decodes through the toml tags of the constructor's config.
func HasParseConfig(name string) bool {
	return moduleRegistry[name].ParseConfig != nil
}

// ParseModuleTOMLInput decodes a module's TOML table body into the same
// concrete config type registered for JSON input. This keeps TOML-native
// values such as time.Duration strings typed correctly instead of routing
// them through JSON, where a value like "5s" cannot unmarshal into an int64.
func ParseModuleTOMLInput(name, raw string) (ModuleConfig, error) {
	parse := parserFor(name)
	if parse == nil {
		return nil, fmt.Errorf("unknown module: %s", name)
	}
	prototype, err := parse(json.RawMessage(`{}`))
	if err != nil {
		return nil, fmt.Errorf("create module config %s: %w", name, err)
	}
	if prototype == nil {
		return nil, fmt.Errorf("module config parser %s returned nil", name)
	}

	value := reflect.ValueOf(prototype)
	var target any
	if value.Kind() == reflect.Pointer {
		if value.IsNil() {
			return nil, fmt.Errorf("module config parser %s returned a nil pointer", name)
		}
		target = prototype
	} else {
		pointer := reflect.New(value.Type())
		pointer.Elem().Set(value)
		target = pointer.Interface()
	}
	if _, err := toml.Decode(raw, target); err != nil {
		return nil, fmt.Errorf("decode module config %s from TOML: %w", name, err)
	}
	if config, ok := target.(ModuleConfig); ok {
		return config, nil
	}
	if config, ok := reflect.ValueOf(target).Elem().Interface().(ModuleConfig); ok {
		return config, nil
	}
	return nil, fmt.Errorf("decoded module config %s does not implement ModuleConfig", name)
}

// GetModuleConfigDescriptor returns the onboarding form descriptor for the
// named module: the config's ConfigDescriptor method, else the registered
// ConfigDescriptor field.
func GetModuleConfigDescriptor(name string) (ModuleConfigDescriptor, bool) {
	reg, ok := moduleRegistry[name]
	if !ok {
		return ModuleConfigDescriptor{}, false
	}
	var desc ModuleConfigDescriptor
	if d, ok := prototypeConfig(name, reg).(ConfigDescriber); ok {
		desc = d.ConfigDescriptor()
	} else if reg.ConfigDescriptor != nil {
		desc = *reg.ConfigDescriptor
	} else {
		return ModuleConfigDescriptor{}, false
	}
	desc.ModuleName = name
	desc.FieldGroups = withFieldIDs(name, desc.FieldGroups)
	if deps := ModuleDependencies(name); len(deps) > 0 {
		desc.Dependencies = append([]string(nil), deps...)
	}
	return desc, true
}

// withFieldIDs returns a copy of groups with each empty field ID set to
// "<module>-<path>", the shape hand-written forms use, since the wizard keys
// inputs and labels on it. The copy keeps a registered form unchanged, and
// copies each group and row whole so a field added to them later survives.
func withFieldIDs(module string, groups []FormFieldGroup) []FormFieldGroup {
	ids := strings.NewReplacer(".", "-", "_", "-")
	prefix := ids.Replace(module) + "-"
	out := slices.Clone(groups)
	for i := range out {
		out[i].Rows = slices.Clone(out[i].Rows)
		for j := range out[i].Rows {
			fields := slices.Clone(out[i].Rows[j].Fields)
			for k := range fields {
				if fields[k].ID == "" {
					fields[k].ID = prefix + ids.Replace(fields[k].JSONPath)
				}
			}
			out[i].Rows[j].Fields = fields
		}
	}
	return out
}

// ListModuleConfigDescriptors returns the form GetModuleConfigDescriptor finds
// for each registered module, in registration order, and skips a module
// without one.
func ListModuleConfigDescriptors() []ModuleConfigDescriptor {
	descriptors := make([]ModuleConfigDescriptor, 0, len(moduleOrder))
	for _, name := range moduleOrder {
		desc, ok := GetModuleConfigDescriptor(name)
		if !ok {
			continue
		}
		descriptors = append(descriptors, desc)
	}
	return descriptors
}

// ListModuleConfigDescriptorsTopo returns the same descriptors as
// ListModuleConfigDescriptors but sorted so that every module declared
// dependency appears before the modules that depend on it. The onboarding
// wizard uses this so that, by the time a module's smoke tests fire, every
// dependency it declared has already produced a tenant_configs row containing
// its TOML.
//
// Algorithm: Kahn's, with ties broken by registration order so that a
// dependency-free graph produces an identical result to ListModuleConfigDescriptors.
// Dependency edges that point at modules without their own form descriptor
// (or at completely unregistered modules) are treated as no-ops rather than
// errors. A true cycle would be a programming bug; we log a warning and fall
// back to registration order rather than panicking, so the wizard still loads.
func ListModuleConfigDescriptorsTopo() []ModuleConfigDescriptor {
	nodes := make([]string, 0, len(moduleOrder))
	descByName := make(map[string]ModuleConfigDescriptor, len(moduleOrder))
	rank := make(map[string]int, len(moduleOrder))
	for _, name := range moduleOrder {
		desc, ok := GetModuleConfigDescriptor(name)
		if !ok {
			continue
		}
		rank[name] = len(nodes)
		nodes = append(nodes, name)
		descByName[name] = desc
	}

	inDegree := make(map[string]int, len(nodes))
	children := make(map[string][]string, len(nodes))
	for _, name := range nodes {
		inDegree[name] = 0
	}
	for _, name := range nodes {
		for _, dep := range ModuleDependencies(name) {
			if _, ok := descByName[dep]; !ok {
				continue
			}
			children[dep] = append(children[dep], name)
			inDegree[name]++
		}
	}

	ready := make([]string, 0, len(nodes))
	for _, name := range nodes {
		if inDegree[name] == 0 {
			ready = append(ready, name)
		}
	}

	out := make([]ModuleConfigDescriptor, 0, len(nodes))
	for len(ready) > 0 {
		// Pick the ready node with the smallest registration rank so the
		// tie-break is deterministic and matches registration order in the
		// degenerate (no-edges) case.
		pickIdx := 0
		for i := 1; i < len(ready); i++ {
			if rank[ready[i]] < rank[ready[pickIdx]] {
				pickIdx = i
			}
		}
		name := ready[pickIdx]
		ready = append(ready[:pickIdx], ready[pickIdx+1:]...)

		out = append(out, descByName[name])
		// Stable child order: walk children in registration order so that the
		// queue stays deterministic for downstream tie-breaks too.
		kids := children[name]
		for _, c := range kids {
			inDegree[c]--
			if inDegree[c] == 0 {
				ready = append(ready, c)
			}
		}
	}

	if len(out) != len(nodes) {
		slog.Warn("module dependency cycle detected; falling back to registration order",
			"resolved", len(out), "total", len(nodes))
		return ListModuleConfigDescriptors()
	}
	return out
}

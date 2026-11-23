// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package modules

import (
	"fmt"
	"slices"
	"strings"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// Family is a module kind a deployment configures once per table, each table
// named Prefix plus a suffix the operator picks, such as bcm_primary.
type Family struct {
	Prefix    string
	construct func(name string) Constructor
	newConfig func() ModuleConfig

	// onboard records an OnboardFamily call, a family's one opt-in to
	// onboarding, so a family alone never puts its members, single-tenant
	// ones included, in tenant create.
	onboard bool
}

// registeredFamilies lives apart from moduleRegistry because every reader of
// that registry, the onboarding lists among them, takes its keys for module
// names, and a prefix is not one.
var registeredFamilies []Family

// newFamily builds a family without registering it, so a test can build
// members of a family that no init registered. construct takes a member's
// decoded config and its table name, which is the module's name.
func newFamily[T any, PT interface {
	*T
	ModuleConfig
}](prefix string, construct func(cfg PT, name string, l *Loader, infra Infra, w worker.Worker) (scriptrt.Module, error)) Family {
	return Family{
		Prefix: prefix,
		construct: func(name string) Constructor {
			return NewConstructor(name, func(cfg PT, l *Loader, infra Infra, w worker.Worker) (scriptrt.Module, error) {
				return construct(cfg, name, l, infra, w)
			})
		},
		newConfig: func() ModuleConfig { return PT(new(T)) },
	}
}

// RegisterFamily records how to build each configured table whose name starts
// with prefix. A table with an exact registration is never a member, so a
// module can register its plain table through RegisterConstruct and its named
// tables as a family. A second registration of a prefix panics, since two
// constructors for one prefix can only mean a copy-paste in an init.
// Members stay out of onboarding until OnboardFamily offers them.
func RegisterFamily[T any, PT interface {
	*T
	ModuleConfig
}](prefix string, construct func(cfg PT, name string, l *Loader, infra Infra, w worker.Worker) (scriptrt.Module, error)) {
	// An empty prefix would claim every table nothing else builds, such as an
	// extension's or a retired module's, and fail it on this family's config.
	if prefix == "" {
		panic("modules: family registered with an empty prefix")
	}
	for _, f := range registeredFamilies {
		switch {
		case f.Prefix == prefix:
			panic(fmt.Sprintf("modules: family %q registered twice", prefix))
		// A table that both prefixes match would go to whichever family
		// registered first, which package init order decides.
		case strings.HasPrefix(prefix, f.Prefix) || strings.HasPrefix(f.Prefix, prefix):
			panic(fmt.Sprintf("modules: family %q overlaps family %q", prefix, f.Prefix))
		}
	}
	registeredFamilies = append(registeredFamilies, newFamily(prefix, construct))
}

// OnboardFamily offers the members of the family registered with prefix in
// tenant onboarding, as RegisterModuleDescriptor offers a module, so tenant
// create parses a table such as bcm_primary through the family's config. It
// panics when no family has that prefix, so call it after RegisterFamily in
// the same init.
func OnboardFamily(prefix string) {
	for i := range registeredFamilies {
		if registeredFamilies[i].Prefix == prefix {
			registeredFamilies[i].onboard = true
			return
		}
	}
	panic(fmt.Sprintf("modules: OnboardFamily(%q) has no family registered with that prefix", prefix))
}

// RegisteredFamilies returns every registered family in registration order.
func RegisteredFamilies() []Family {
	return slices.Clone(registeredFamilies)
}

// FamilyFor returns the registered family whose prefix begins name.
// RegisterFamily refuses overlapping prefixes, so at most one family matches.
// It does not check exact registrations, so callers check those first, since
// a table with one is never a member.
func FamilyFor(name string) (Family, bool) {
	for _, family := range registeredFamilies {
		if strings.HasPrefix(name, family.Prefix) {
			return family, true
		}
	}
	return Family{}, false
}

// Instance returns the member named name, for a loader to build like a
// registered module. A member has no loading shape: a loader builds it only
// for a table that is present.
func (f *Family) Instance(name string) Registered {
	return Registered{Name: name, Construct: f.construct(name), newConfig: f.newConfig}
}

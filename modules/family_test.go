// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package modules

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func noopMember(_ *plainConfig, _ string, _ *Loader, _ Infra, _ worker.Worker) (scriptrt.Module, error) {
	return stubModule{}, nil
}

// withFamiliesForTest empties the registered families for one test, so the
// test neither sees the families linked into this binary nor leaks its own.
func withFamiliesForTest(t *testing.T) {
	t.Helper()
	saved := registeredFamilies
	registeredFamilies = nil
	t.Cleanup(func() { registeredFamilies = saved })
}

func TestFamilyInstanceBuildsTheNamedMember(t *testing.T) {
	var gotName string
	var gotCfg *plainConfig
	family := newFamily("fam_", func(cfg *plainConfig, name string, _ *Loader, _ Infra, _ worker.Worker) (scriptrt.Module, error) {
		gotName, gotCfg = name, cfg
		return stubModule{}, nil
	})

	member := family.Instance("fam_a")
	if member.Name != "fam_a" {
		t.Fatalf("Instance(fam_a).Name = %q, want the table name", member.Name)
	}
	cfg, ok := member.NewConfig().(*plainConfig)
	if !ok {
		t.Fatalf("NewConfig() = %T, want *modules.plainConfig", member.NewConfig())
	}
	if _, err := member.Construct(cfg, nil, Infra{}, nil); err != nil {
		t.Fatalf("Construct: %v", err)
	}
	if gotName != "fam_a" || gotCfg != cfg {
		t.Fatalf("constructor got name %q and config %p, want fam_a and %p", gotName, gotCfg, cfg)
	}
	_, err := member.Construct(&childConfig{}, nil, Infra{}, nil)
	if err == nil || !strings.Contains(err.Error(), `module "fam_a"`) || !strings.Contains(err.Error(), "*modules.childConfig") {
		t.Fatalf("Construct with the wrong config type: err = %v, want a mismatch naming fam_a and *modules.childConfig", err)
	}
}

func TestRegisteredFamiliesKeepRegistrationOrder(t *testing.T) {
	withFamiliesForTest(t)
	RegisterFamily("zeta_", noopMember)
	RegisterFamily("alpha_", noopMember)

	got := RegisteredFamilies()
	if len(got) != 2 || got[0].Prefix != "zeta_" || got[1].Prefix != "alpha_" {
		t.Fatalf("RegisteredFamilies() = %+v, want zeta_ then alpha_", got)
	}
	got[0].Prefix = "changed_"
	if again := RegisteredFamilies(); again[0].Prefix != "zeta_" {
		t.Fatalf("editing the returned slice changed the registered prefix to %q", again[0].Prefix)
	}
}

func TestFamilyForMatchesARegisteredPrefix(t *testing.T) {
	withFamiliesForTest(t)
	RegisterFamily("fam_", noopMember)

	if family, ok := FamilyFor("fam_a"); !ok || family.Prefix != "fam_" {
		t.Fatalf("FamilyFor(fam_a) = %q, %t, want fam_ and true", family.Prefix, ok)
	}
	// The prefix must begin the name, so a table that only contains it is
	// not a member.
	for _, name := range []string{"other_a", "x_fam_a"} {
		if family, ok := FamilyFor(name); ok {
			t.Fatalf("FamilyFor(%s) = %q, want no family", name, family.Prefix)
		}
	}
}

// Onboarding create decodes a named table such as bcm_primary through its
// family's config, from JSON and from TOML.
func TestParseModuleInputDecodesANamedMemberThroughItsFamily(t *testing.T) {
	withFamiliesForTest(t)
	RegisterFamily("fam_", noopMember)
	OnboardFamily("fam_")

	fromJSON, err := ParseModuleInput("fam_a", json.RawMessage(`{"name":"from-json"}`))
	if err != nil {
		t.Fatalf("ParseModuleInput(fam_a): %v", err)
	}
	if cfg, ok := fromJSON.(*plainConfig); !ok || cfg.Name != "from-json" {
		t.Fatalf("ParseModuleInput(fam_a) = %#v, want *plainConfig named from-json", fromJSON)
	}
	fromTOML, err := ParseModuleTOMLInput("fam_a", `name = "from-toml"`)
	if err != nil {
		t.Fatalf("ParseModuleTOMLInput(fam_a): %v", err)
	}
	if cfg, ok := fromTOML.(*plainConfig); !ok || cfg.Name != "from-toml" {
		t.Fatalf("ParseModuleTOMLInput(fam_a) = %#v, want *plainConfig named from-toml", fromTOML)
	}
}

// A family that OnboardFamily never offered, such as a single-tenant one,
// keeps its members out of tenant create.
func TestParseModuleInputLeavesAFamilyWithoutOnboardingUnknown(t *testing.T) {
	withFamiliesForTest(t)
	RegisterFamily("fam_", noopMember)

	if _, err := ParseModuleInput("fam_a", json.RawMessage(`{}`)); err == nil || !strings.Contains(err.Error(), "unknown module: fam_a") {
		t.Fatalf("ParseModuleInput(fam_a) err = %v, want unknown module: fam_a", err)
	}
	if _, err := ParseModuleTOMLInput("fam_a", ""); err == nil || !strings.Contains(err.Error(), "unknown module: fam_a") {
		t.Fatalf("ParseModuleTOMLInput(fam_a) err = %v, want unknown module: fam_a", err)
	}
}

// A registered name is never a member, so its own parser wins, and a name
// registered with only a constructor stays out of onboarding.
func TestParseModuleInputKeepsARegisteredNameOutOfItsFamily(t *testing.T) {
	withFamiliesForTest(t)
	RegisterFamily("fam", noopMember)
	OnboardFamily("fam")
	registerTestModule(t, "fam_onboarded", ModuleRegistration{
		ParseConfig: func(raw json.RawMessage) (ModuleConfig, error) {
			var c stubConfig
			if err := json.Unmarshal(raw, &c); err != nil {
				return nil, err
			}
			return c, nil
		},
	})
	registerConstructForTest(t, "fam_built", func(_ *plainConfig, _ *Loader, _ Infra, _ worker.Worker) (scriptrt.Module, error) {
		return stubModule{}, nil
	})

	got, err := ParseModuleInput("fam_onboarded", json.RawMessage(`{"name":"own"}`))
	if err != nil {
		t.Fatalf("ParseModuleInput(fam_onboarded): %v", err)
	}
	if cfg, ok := got.(stubConfig); !ok || cfg.Name != "own" {
		t.Fatalf("ParseModuleInput(fam_onboarded) = %#v, want its own stubConfig named own", got)
	}
	if _, err := ParseModuleInput("fam_built", json.RawMessage(`{}`)); err == nil || !strings.Contains(err.Error(), "unknown module: fam_built") {
		t.Fatalf("ParseModuleInput(fam_built) err = %v, want unknown module: fam_built", err)
	}
	if _, err := ParseModuleTOMLInput("fam_built", ""); err == nil || !strings.Contains(err.Error(), "unknown module: fam_built") {
		t.Fatalf("ParseModuleTOMLInput(fam_built) err = %v, want unknown module: fam_built", err)
	}
}

// Each bad prefix panics with a message naming it, whichever of two
// overlapping prefixes registers first.
func TestRegisterFamilyPanicsOnABadPrefix(t *testing.T) {
	for _, tc := range []struct {
		name       string
		registered []string
		prefix     string
		want       string
	}{
		{name: "empty", prefix: "", want: "family registered with an empty prefix"},
		{name: "repeated", registered: []string{"fam_"}, prefix: "fam_", want: `family "fam_" registered twice`},
		{name: "extends a registered prefix", registered: []string{"llm"}, prefix: "llm_", want: `family "llm_" overlaps family "llm"`},
		{name: "starts a registered prefix", registered: []string{"llm_"}, prefix: "llm", want: `family "llm" overlaps family "llm_"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withFamiliesForTest(t)
			for _, prefix := range tc.registered {
				RegisterFamily(prefix, noopMember)
			}
			defer func() {
				if r := recover(); r == nil || !strings.Contains(fmt.Sprint(r), tc.want) {
					t.Fatalf("RegisterFamily(%q) recovered %v, want a panic containing %q", tc.prefix, r, tc.want)
				}
			}()
			RegisterFamily(tc.prefix, noopMember)
		})
	}
}

// OnboardFamily needs a family with exactly that prefix, so a typo or a call
// before RegisterFamily fails at init.
func TestOnboardFamilyPanicsWithoutAFamilyOfThatPrefix(t *testing.T) {
	withFamiliesForTest(t)
	RegisterFamily("fam", noopMember)
	defer func() {
		if r := recover(); r == nil || !strings.Contains(fmt.Sprint(r), `OnboardFamily("fam_") has no family`) {
			t.Fatalf("OnboardFamily(fam_) recovered %v, want a panic naming the prefix", r)
		}
	}()
	OnboardFamily("fam_")
}

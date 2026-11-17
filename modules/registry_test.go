// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package modules

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

type stubConfig struct {
	Name string `json:"name"`
}

func (s stubConfig) Validate() error { return nil }

type depConfig struct {
	Name string `json:"name"`
}

func (depConfig) Validate() error { return nil }

func (depConfig) Dependencies() []string { return []string{"depA", "depB"} }

type durationConfig struct {
	Timeout time.Duration `json:"timeout" toml:"timeout"`
}

func (durationConfig) Validate() error { return nil }

// describedConfig carries its form in a ConfigDescriptor method.
type describedConfig struct {
	Host string `json:"host" toml:"host"`
}

func (describedConfig) Validate() error { return nil }

func (describedConfig) ConfigDescriptor() ModuleConfigDescriptor {
	return ModuleConfigDescriptor{
		DisplayName: "Described",
		FieldGroups: []FormFieldGroup{{Rows: []FormRow{
			{Fields: []FormField{{JSONPath: "host", Label: "Host", Type: "text"}}},
			{Fields: []FormField{{JSONPath: "tls.ca_path", Label: "CA Path", Type: "text"}}},
			{Fields: []FormField{{ID: "kept-id", JSONPath: "port", Label: "Port", Type: "number"}}},
		}}},
	}
}

func describedParser(raw json.RawMessage) (ModuleConfig, error) {
	var c describedConfig
	if err := json.Unmarshal(raw, &c); err != nil {
		return nil, err
	}
	return &c, nil
}

func fieldIDs(desc ModuleConfigDescriptor) []string {
	var ids []string
	for _, g := range desc.FieldGroups {
		for _, r := range g.Rows {
			for _, f := range r.Fields {
				ids = append(ids, f.ID)
			}
		}
	}
	return ids
}

func TestGetModuleConfigDescriptorReadsTheMethod(t *testing.T) {
	registerTestModule(t, "described", ModuleRegistration{ParseConfig: describedParser})

	desc, ok := GetModuleConfigDescriptor("described")
	if !ok || desc.DisplayName != "Described" || desc.ModuleName != "described" {
		t.Fatalf("descriptor = %+v, %t; want the config's method, named described", desc, ok)
	}
	if names := namesOf(ListModuleConfigDescriptors()); !slices.Contains(names, "described") {
		t.Fatalf("ListModuleConfigDescriptors = %v, want described listed", names)
	}
}

func TestRegistryFillsEmptyFieldIDsFromTheModuleAndPath(t *testing.T) {
	registerTestModule(t, "described_cloud", ModuleRegistration{ParseConfig: describedParser})

	desc, _ := GetModuleConfigDescriptor("described_cloud")
	if got, want := fieldIDs(desc), []string{"described-cloud-host", "described-cloud-tls-ca-path", "kept-id"}; !slices.Equal(got, want) {
		t.Fatalf("field IDs = %v, want %v", got, want)
	}
}

func TestRegistryLeavesAHandWrittenFormUnchanged(t *testing.T) {
	form := describedConfig{}.ConfigDescriptor()
	registerTestModule(t, "handwritten", ModuleRegistration{
		ParseConfig:      func(json.RawMessage) (ModuleConfig, error) { return stubConfig{}, nil },
		ConfigDescriptor: &form,
	})

	desc, _ := GetModuleConfigDescriptor("handwritten")
	if got := fieldIDs(desc); got[0] != "handwritten-host" {
		t.Fatalf("field IDs = %v, want the empty one filled", got)
	}
	if got := fieldIDs(form); got[0] != "" {
		t.Fatalf("registered form IDs = %v after a lookup, want the first still empty", got)
	}
}

func TestRegisterModuleDescriptorPanicsOnAFormInBothPlaces(t *testing.T) {
	t.Cleanup(func() {
		delete(moduleRegistry, "twoforms")
		if idx := slices.Index(moduleOrder, "twoforms"); idx >= 0 {
			moduleOrder = slices.Delete(moduleOrder, idx, idx+1)
		}
	})
	defer func() {
		if r := recover(); r == nil || !strings.Contains(fmt.Sprint(r), `"twoforms" sets ConfigDescriptor`) {
			t.Fatalf("recover() = %v, want a panic naming twoforms", r)
		}
	}()
	RegisterModuleDescriptor("twoforms", ModuleRegistration{
		ParseConfig:      describedParser,
		ConfigDescriptor: &ModuleConfigDescriptor{DisplayName: "Hand-written"},
	})
}

func TestRegisterModuleDescriptorPanicsOnAParserThatRejectsNull(t *testing.T) {
	t.Cleanup(func() {
		delete(moduleRegistry, "rejectsnull")
		if idx := slices.Index(moduleOrder, "rejectsnull"); idx >= 0 {
			moduleOrder = slices.Delete(moduleOrder, idx, idx+1)
		}
	})
	defer func() {
		if r := recover(); r == nil || !strings.Contains(fmt.Sprint(r), `"rejectsnull" ParseConfig rejects null`) {
			t.Fatalf("recover() = %v, want a panic naming rejectsnull", r)
		}
	}()
	RegisterModuleDescriptor("rejectsnull", ModuleRegistration{
		ParseConfig: func(json.RawMessage) (ModuleConfig, error) { return nil, errors.New("rejected") },
	})
}

// Filling IDs copies the form, and a form whose IDs are all set comes back
// equal to it, group labels and nil lists included.
func TestRegistryChangesOnlyEmptyFieldIDs(t *testing.T) {
	for name, groups := range map[string][]FormFieldGroup{
		"nil groups": nil,
		"labelled group": {{
			Label: "Connection",
			Rows:  []FormRow{{Fields: []FormField{{ID: "set-id", JSONPath: "host", Label: "Host", Type: "text"}}}, {}},
		}},
	} {
		t.Run(name, func(t *testing.T) {
			module := "unchanged_" + strings.ReplaceAll(name, " ", "_")
			registerTestModule(t, module, ModuleRegistration{
				ParseConfig:      func(json.RawMessage) (ModuleConfig, error) { return stubConfig{}, nil },
				ConfigDescriptor: &ModuleConfigDescriptor{FieldGroups: groups},
			})
			desc, _ := GetModuleConfigDescriptor(module)
			if !reflect.DeepEqual(desc.FieldGroups, groups) {
				t.Fatalf("FieldGroups = %#v, want %#v", desc.FieldGroups, groups)
			}
		})
	}
}

func TestHasParseConfig(t *testing.T) {
	registerTestModule(t, "own_parser", ModuleRegistration{ParseConfig: describedParser})
	registerConstructForTest(t, "derived_parser", noopFormConstructor)
	RegisterModuleDescriptor("derived_parser", ModuleRegistration{})

	for name, want := range map[string]bool{"own_parser": true, "derived_parser": false, "unregistered": false} {
		if got := HasParseConfig(name); got != want {
			t.Errorf("HasParseConfig(%q) = %v, want %v", name, got, want)
		}
	}
}

func registerTestModule(t *testing.T, name string, reg ModuleRegistration) {
	t.Helper()
	RegisterModuleDescriptor(name, reg)
	t.Cleanup(func() {
		delete(moduleRegistry, name)
		if idx := slices.Index(moduleOrder, name); idx >= 0 {
			moduleOrder = slices.Delete(moduleOrder, idx, idx+1)
		}
	})
}

func TestParseModuleTOMLInputPreservesDurationTypes(t *testing.T) {
	registerTestModule(t, "duration", ModuleRegistration{
		ParseConfig: func(raw json.RawMessage) (ModuleConfig, error) {
			var config durationConfig
			if err := json.Unmarshal(raw, &config); err != nil {
				return nil, err
			}
			return &config, nil
		},
	})

	got, err := ParseModuleTOMLInput("duration", `timeout = "5s"`)
	if err != nil {
		t.Fatalf("ParseModuleTOMLInput() error = %v", err)
	}
	config, ok := got.(*durationConfig)
	if !ok {
		t.Fatalf("ParseModuleTOMLInput() type = %T, want *durationConfig", got)
	}
	if config.Timeout != 5*time.Second {
		t.Errorf("Timeout = %v, want 5s", config.Timeout)
	}
}

func TestRegisterModuleDescriptor_ParseAndFormTogether(t *testing.T) {
	registerTestModule(t, "testmod", ModuleRegistration{
		ParseConfig: func(raw json.RawMessage) (ModuleConfig, error) {
			var c stubConfig
			if err := json.Unmarshal(raw, &c); err != nil {
				return nil, err
			}
			return c, nil
		},
		ConfigDescriptor: &ModuleConfigDescriptor{
			DisplayName: "Test Module",
			Description: "desc",
			FieldGroups: []FormFieldGroup{
				{Rows: []FormRow{{Fields: []FormField{
					{ID: "f1", JSONPath: "name", Label: "Name", Type: "text"},
				}}}},
			},
		},
	})

	cfg, err := ParseModuleInput("testmod", json.RawMessage(`{"name":"hello"}`))
	if err != nil {
		t.Fatalf("ParseModuleInput: %v", err)
	}
	sc, ok := cfg.(stubConfig)
	if !ok {
		t.Fatalf("unexpected type %T", cfg)
	}
	if sc.Name != "hello" {
		t.Errorf("Name = %q, want %q", sc.Name, "hello")
	}

	desc, ok := GetModuleConfigDescriptor("testmod")
	if !ok {
		t.Fatal("GetModuleConfigDescriptor returned false")
	}
	if desc.ModuleName != "testmod" {
		t.Errorf("ModuleName = %q, want %q", desc.ModuleName, "testmod")
	}
	if desc.DisplayName != "Test Module" {
		t.Errorf("DisplayName = %q, want %q", desc.DisplayName, "Test Module")
	}
	if len(desc.FieldGroups) != 1 {
		t.Fatalf("FieldGroups len = %d, want 1", len(desc.FieldGroups))
	}
	if desc.FieldGroups[0].Rows[0].Fields[0].ID != "f1" {
		t.Errorf("first field ID = %q, want %q", desc.FieldGroups[0].Rows[0].Fields[0].ID, "f1")
	}
}

func TestParseModuleInput_UnknownModule(t *testing.T) {
	_, err := ParseModuleInput("nonexistent", nil)
	if err == nil {
		t.Fatal("expected error for unknown module")
	}
}

func TestGetModuleConfigDescriptor_UnknownModule(t *testing.T) {
	_, ok := GetModuleConfigDescriptor("nonexistent")
	if ok {
		t.Fatal("expected false for unknown module")
	}
}

func TestGetModuleConfigDescriptor_NilConfigDescriptor(t *testing.T) {
	registerTestModule(t, "noform", ModuleRegistration{
		ParseConfig: func(raw json.RawMessage) (ModuleConfig, error) {
			return stubConfig{}, nil
		},
		ConfigDescriptor: nil,
	})

	_, ok := GetModuleConfigDescriptor("noform")
	if ok {
		t.Fatal("expected false when ConfigDescriptor is nil")
	}

	cfg, err := ParseModuleInput("noform", json.RawMessage(`{}`))
	if err != nil {
		t.Fatalf("ParseModuleInput should still work: %v", err)
	}
	if cfg == nil {
		t.Fatal("expected non-nil config")
	}
}

func TestGetModuleConfigDescriptor_SetsModuleName(t *testing.T) {
	registerTestModule(t, "autoname", ModuleRegistration{
		ParseConfig: func(raw json.RawMessage) (ModuleConfig, error) {
			return stubConfig{}, nil
		},
		ConfigDescriptor: &ModuleConfigDescriptor{
			DisplayName: "Auto Named",
		},
	})

	desc, ok := GetModuleConfigDescriptor("autoname")
	if !ok {
		t.Fatal("expected true")
	}
	if desc.ModuleName != "autoname" {
		t.Errorf("ModuleName = %q, want %q", desc.ModuleName, "autoname")
	}
}

func TestGetModuleConfigDescriptor_PopulatesDependencies(t *testing.T) {
	registerTestModule(t, "withdeps", ModuleRegistration{
		ParseConfig: func(raw json.RawMessage) (ModuleConfig, error) {
			var c depConfig
			if err := json.Unmarshal(raw, &c); err != nil {
				return nil, err
			}
			return c, nil
		},
		ConfigDescriptor: &ModuleConfigDescriptor{DisplayName: "With Deps"},
	})

	desc, ok := GetModuleConfigDescriptor("withdeps")
	if !ok {
		t.Fatal("expected true")
	}
	want := []string{"depA", "depB"}
	if !slices.Equal(desc.Dependencies, want) {
		t.Errorf("Dependencies = %v, want %v", desc.Dependencies, want)
	}
}

func TestGetModuleConfigDescriptor_NoDependencies(t *testing.T) {
	registerTestModule(t, "nodeps", ModuleRegistration{
		ParseConfig: func(raw json.RawMessage) (ModuleConfig, error) {
			return stubConfig{}, nil
		},
		ConfigDescriptor: &ModuleConfigDescriptor{DisplayName: "No Deps"},
	})

	desc, ok := GetModuleConfigDescriptor("nodeps")
	if !ok {
		t.Fatal("expected true")
	}
	if len(desc.Dependencies) != 0 {
		t.Errorf("Dependencies = %v, want empty", desc.Dependencies)
	}
}

func TestModuleDependencies(t *testing.T) {
	registerTestModule(t, "withdeps2", ModuleRegistration{
		ParseConfig: func(raw json.RawMessage) (ModuleConfig, error) {
			return depConfig{}, nil
		},
	})
	registerTestModule(t, "nodeps2", ModuleRegistration{
		ParseConfig: func(raw json.RawMessage) (ModuleConfig, error) {
			return stubConfig{}, nil
		},
	})

	if got := ModuleDependencies("withdeps2"); !slices.Equal(got, []string{"depA", "depB"}) {
		t.Errorf("ModuleDependencies(withdeps2) = %v, want [depA depB]", got)
	}
	if got := ModuleDependencies("nodeps2"); len(got) != 0 {
		t.Errorf("ModuleDependencies(nodeps2) = %v, want empty", got)
	}
	if got := ModuleDependencies("missing"); got != nil {
		t.Errorf("ModuleDependencies(missing) = %v, want nil", got)
	}
}

// depsConfig is a ModuleConfig whose Dependencies() returns whatever is
// recorded in topoTestDeps[name] at lookup time. Lets each topo test declare
// edges without having to introduce a new Go type per node.
var topoTestDeps = map[string][]string{}

type depsConfig struct{ name string }

func (depsConfig) Validate() error          { return nil }
func (c depsConfig) Dependencies() []string { return topoTestDeps[c.name] }

func registerTopoModule(t *testing.T, name string, deps []string) {
	t.Helper()
	topoTestDeps[name] = deps
	t.Cleanup(func() { delete(topoTestDeps, name) })
	registerTestModule(t, name, ModuleRegistration{
		ParseConfig: func(raw json.RawMessage) (ModuleConfig, error) {
			return depsConfig{name: name}, nil
		},
		ConfigDescriptor: &ModuleConfigDescriptor{DisplayName: name},
	})
}

func namesOf(descs []ModuleConfigDescriptor) []string {
	out := make([]string, len(descs))
	for i, d := range descs {
		out[i] = d.ModuleName
	}
	return out
}

func TestListModuleConfigDescriptorsTopo_NoDeps_MatchesRegistrationOrder(t *testing.T) {
	registerTopoModule(t, "topoA", nil)
	registerTopoModule(t, "topoB", nil)
	registerTopoModule(t, "topoC", nil)

	plain := namesOf(ListModuleConfigDescriptors())
	topo := namesOf(ListModuleConfigDescriptorsTopo())
	if !slices.Equal(plain, topo) {
		t.Errorf("topo order = %v, want identical to registration order %v", topo, plain)
	}
}

func TestListModuleConfigDescriptorsTopo_SimpleEdge_PutsDependencyFirst(t *testing.T) {
	// Register A first to prove the topo sort actually re-orders, not just
	// returns registration order.
	registerTopoModule(t, "edgeA", []string{"edgeB"})
	registerTopoModule(t, "edgeB", nil)

	got := namesOf(ListModuleConfigDescriptorsTopo())
	idxA := slices.Index(got, "edgeA")
	idxB := slices.Index(got, "edgeB")
	if idxA < 0 || idxB < 0 {
		t.Fatalf("missing module in topo output: got %v", got)
	}
	if idxB > idxA {
		t.Errorf("expected edgeB before edgeA, got %v", got)
	}
}

func TestListModuleConfigDescriptorsTopo_Diamond(t *testing.T) {
	// D -> B,C ; B,C -> A. So A must be first, D last.
	registerTopoModule(t, "diaA", nil)
	registerTopoModule(t, "diaB", []string{"diaA"})
	registerTopoModule(t, "diaC", []string{"diaA"})
	registerTopoModule(t, "diaD", []string{"diaB", "diaC"})

	got := namesOf(ListModuleConfigDescriptorsTopo())
	pos := map[string]int{}
	for i, n := range got {
		pos[n] = i
	}
	for _, pair := range [][2]string{
		{"diaA", "diaB"}, {"diaA", "diaC"}, {"diaB", "diaD"}, {"diaC", "diaD"},
	} {
		if pos[pair[0]] >= pos[pair[1]] {
			t.Errorf("expected %s before %s, got %v", pair[0], pair[1], got)
		}
	}
}

func TestListModuleConfigDescriptorsTopo_MissingDep_TreatedAsNoOp(t *testing.T) {
	// Depending on a module that isn't registered at all should not panic and
	// should not prevent the dependent from appearing.
	registerTopoModule(t, "ghostDep", []string{"definitely_not_registered"})

	got := namesOf(ListModuleConfigDescriptorsTopo())
	if !slices.Contains(got, "ghostDep") {
		t.Errorf("ghostDep missing from topo output: %v", got)
	}
}

func TestListModuleConfigDescriptorsTopo_IndependentGroups_PreserveRegistrationOrder(t *testing.T) {
	// Two disjoint chains. Registering G1->G2 first and then G3->G4 should
	// emit G1,G2,G3,G4 (chain-internal order plus tie-break = registration).
	registerTopoModule(t, "grp1A", nil)
	registerTopoModule(t, "grp1B", []string{"grp1A"})
	registerTopoModule(t, "grp2A", nil)
	registerTopoModule(t, "grp2B", []string{"grp2A"})

	got := namesOf(ListModuleConfigDescriptorsTopo())
	// Filter to just the four under test (other tests may have leftover state
	// within this test binary's process, but t.Cleanup unregisters between
	// subtests, so we only need to project here for clarity).
	var filtered []string
	want := []string{"grp1A", "grp1B", "grp2A", "grp2B"}
	for _, n := range got {
		if slices.Contains(want, n) {
			filtered = append(filtered, n)
		}
	}
	if !slices.Equal(filtered, want) {
		t.Errorf("got %v, want %v (full output %v)", filtered, want, got)
	}
}

func TestParseModuleInput_ParserError(t *testing.T) {
	registerTestModule(t, "badparser", ModuleRegistration{
		ParseConfig: func(raw json.RawMessage) (ModuleConfig, error) {
			if string(raw) == "null" {
				return stubConfig{}, nil
			}
			return nil, fmt.Errorf("parse failed")
		},
	})

	_, err := ParseModuleInput("badparser", json.RawMessage(`{}`))
	if err == nil {
		t.Fatal("expected error from parser")
	}
}

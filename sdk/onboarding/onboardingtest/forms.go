// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package onboardingtest

import (
	"bytes"
	"encoding"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/BurntSushi/toml"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
)

// ConfigOf returns the empty config a module's form describes.
type ConfigOf func(module string) (modules.ModuleConfig, error)

// RegisteredConfig is the ConfigOf for registered modules: the config the
// module's onboarding parser returns for an empty table.
func RegisteredConfig(module string) (modules.ModuleConfig, error) {
	return modules.ParseModuleInput(module, json.RawMessage("{}"))
}

// FormProblems returns one error per field or form that cannot work the way
// the wizard uses it. A field must name a key its config decodes, with a form
// type that submits a value that key accepts, under an ID unique across the
// page, since the wizard keys inputs and labels on it. A declared dependency
// must have a form, or the wizard rejects the module without offering a way
// to configure what it is missing.
func FormProblems(forms []modules.ModuleConfigDescriptor, configOf ConfigOf) []error {
	var problems []error
	withForm := make(map[string]bool, len(forms))
	for _, form := range forms {
		withForm[form.ModuleName] = true
	}
	idOwner := map[string]string{}
	for _, form := range forms {
		cfg, err := configOf(form.ModuleName)
		if err != nil {
			problems = append(problems, fmt.Errorf("%s: parse an empty config: %w", form.ModuleName, err))
			continue
		}
		for _, group := range form.FieldGroups {
			for _, row := range group.Rows {
				for _, field := range row.Fields {
					problems = append(problems, fieldProblems(form.ModuleName, reflect.TypeOf(cfg), field, idOwner)...)
				}
			}
		}
		for _, dep := range form.Dependencies {
			if !withForm[dep] {
				problems = append(problems, fmt.Errorf("%s: declares dependency %q, which has no form; give %s a form or drop the dependency", form.ModuleName, dep, dep))
			}
		}
	}
	return problems
}

func fieldProblems(module string, cfg reflect.Type, field modules.FormField, idOwner map[string]string) []error {
	var problems []error
	where := fmt.Sprintf("%s field %q", module, field.JSONPath)
	switch owner, taken := idOwner[field.ID]; {
	case field.ID == "":
		problems = append(problems, fmt.Errorf("%s: has no ID; set one or leave the registry to fill it", where))
	case taken:
		problems = append(problems, fmt.Errorf("%s: ID %q is also used by %s; IDs must be unique across forms", where, field.ID, owner))
	default:
		idOwner[field.ID] = where
	}
	target, err := resolvePath(cfg, field.JSONPath)
	if err != nil {
		return append(problems, fmt.Errorf("%s: %w", where, err))
	}
	if !typeFits(field.Type, target) {
		problems = append(problems, fmt.Errorf("%s: type %q cannot hold a %s; pick the form type for that Go type", where, field.Type, target))
	}
	return problems
}

// resolvePath walks a dotted path the way the TOML decoder does: struct
// fields by toml key, including untagged embedded structs, pointers, and
// string-keyed map entries by any key.
func resolvePath(t reflect.Type, path string) (reflect.Type, error) {
	for _, key := range strings.Split(path, ".") {
		base := deref(t)
		switch {
		case base.Kind() == reflect.Struct:
			next, ok := fieldByTOMLKey(base, key)
			if !ok {
				return nil, fmt.Errorf("%s has no toml key %q; fix the path or the tag", base, key)
			}
			t = next
		case base.Kind() == reflect.Map && base.Key().Kind() == reflect.String:
			t = base.Elem()
		default:
			return nil, fmt.Errorf("path continues past %s at %q, which has no keys", base, key)
		}
	}
	return t, nil
}

// fieldByTOMLKey returns the type of the field both decoders fill for key.
// A direct field wins over a promoted one, only embedded structs are
// searched, and a field tagged "-" never matches.
func fieldByTOMLKey(t reflect.Type, key string) (reflect.Type, bool) {
	var embedded []reflect.Type
	for i := range t.NumField() {
		f := t.Field(i)
		name, _, _ := strings.Cut(f.Tag.Get("toml"), ",")
		if f.Anonymous && name == "" && isStruct(f.Type) {
			embedded = append(embedded, deref(f.Type))
			continue
		}
		if !f.IsExported() || name == "-" {
			continue
		}
		if name == "" {
			name = f.Name
		}
		if name == key {
			return f.Type, true
		}
	}
	for _, e := range embedded {
		if found, ok := fieldByTOMLKey(e, key); ok {
			return found, true
		}
	}
	return nil, false
}

func typeFits(formType string, t reflect.Type) bool {
	base := deref(t)
	switch formType {
	case "text":
		return base.Kind() == reflect.String || decodesText(base)
	case "duration":
		return base == durationType || base.Kind() == reflect.String || acceptsDuration(base)
	case "number":
		switch base.Kind() {
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
			reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
			reflect.Float32, reflect.Float64:
			return base != durationType
		}
	case "checkbox":
		return t.Kind() == reflect.Bool
	case "tristate":
		return t.Kind() == reflect.Pointer && t.Elem().Kind() == reflect.Bool
	case "text_list":
		return base.Kind() == reflect.Slice && base.Elem().Kind() == reflect.String
	case "key_value_map":
		return base.Kind() == reflect.Map && base.Key().Kind() == reflect.String && base.Elem().Kind() == reflect.String
	}
	return false
}

func deref(t reflect.Type) reflect.Type {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return t
}

func decodesText(t reflect.Type) bool {
	return reflect.PointerTo(t).Implements(textDecoder)
}

// acceptsDuration reports whether a type that decodes itself from text takes
// a duration string, as a duration wrapper does and an IP address does not.
func acceptsDuration(t reflect.Type) bool {
	if !decodesText(t) {
		return false
	}
	target, _ := reflect.New(t).Interface().(encoding.TextUnmarshaler)
	return target.UnmarshalText([]byte("1m30s")) == nil
}

// CheckForms reports every problem FormProblems finds in the registered forms.
func CheckForms(t *testing.T) {
	t.Helper()
	forms := modules.ListModuleConfigDescriptors()
	if len(forms) == 0 {
		t.Fatal("no onboarding forms are registered; the test binary must link the modules")
	}
	for _, problem := range FormProblems(forms, RegisteredConfig) {
		t.Error(problem)
	}
}

// EditRoundTrip sends a module table through the server's edit path, a
// typed decode and EncodeModuleConfigSectionToTOML, and returns an error when
// decoding the stored section gives a different config, since an edit would
// then change settings the operator never touched.
func EditRoundTrip(module string, table map[string]any) error {
	before, err := decodeTable(module, table)
	if err != nil {
		return err
	}
	section, err := modules.EncodeModuleConfigSectionToTOML(module, before)
	if err != nil {
		return fmt.Errorf("%s: encode the edited section: %w", module, err)
	}
	var stored struct {
		Modules map[string]map[string]any `toml:"modules"`
	}
	if _, err = toml.Decode(section, &stored); err != nil {
		return fmt.Errorf("%s: read the stored section back: %w\n%s", module, err, section)
	}
	after, err := decodeTable(module, stored.Modules[module])
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(before, after) {
		return fmt.Errorf("%s: an edit changes the config\n before: %+v\n after:  %+v\nstored section:\n%s", module, before, after, section)
	}
	return nil
}

func decodeTable(module string, table map[string]any) (modules.ModuleConfig, error) {
	var body bytes.Buffer
	if err := toml.NewEncoder(&body).Encode(table); err != nil {
		return nil, fmt.Errorf("%s: encode the table as TOML: %w", module, err)
	}
	cfg, err := modules.ParseModuleTOMLInput(module, body.String())
	if err != nil {
		return nil, fmt.Errorf("%s: decode the table: %w", module, err)
	}
	return cfg, nil
}

// CheckFormsSurviveTheEditPath runs EditRoundTrip, one subtest per module,
// over a synthesized table for every module with a form.
func CheckFormsSurviveTheEditPath(t *testing.T) {
	t.Helper()
	forms := modules.ListModuleConfigDescriptors()
	if len(forms) == 0 {
		t.Fatal("no onboarding forms are registered; the test binary must link the modules")
	}
	for _, form := range forms {
		t.Run(form.ModuleName, func(t *testing.T) {
			cfg, err := RegisteredConfig(form.ModuleName)
			if err != nil {
				t.Fatalf("parse an empty %s table: %v", form.ModuleName, err)
			}
			if err := EditRoundTrip(form.ModuleName, SynthesizeTable(cfg)); err != nil {
				t.Error(err)
			}
		})
	}
}

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package onboardingtest holds checks that run over every registered
// onboarding form.
package onboardingtest

import (
	"bytes"
	"encoding"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/BurntSushi/toml"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
)

// SynthesizeTable returns a module table for cfg's type that sets every key
// of a kind a form field can hold: strings, booleans, numbers and pointers
// to them, time.Duration, []string, map[string]string, and nested tables of
// those, alone, behind a pointer, or as one element of a slice or a
// string-keyed map. A field's key is its toml tag, or its Go name when it has
// none, since both decoders fall back to the name. A field whose type
// decodes itself through UnmarshalText alone, such as a UUID or an IP
// address, gets the first sample text it accepts, since both decoders call
// that one method. One that also decodes JSON or TOML itself is left out,
// since the two decoders call different methods on it by design.
func SynthesizeTable(cfg any) map[string]any {
	var s synthesizer
	return s.table(reflect.TypeOf(cfg), "")
}

// synthesizer builds a sample table and records each field it leaves out.
// active holds the struct types on the path being filled, so a config that
// holds its own type stops instead of expanding forever.
type synthesizer struct {
	unsampled []unsampledField
	active    map[reflect.Type]bool
}

// unsampledField is a field no sample value reaches, with its Go path from
// the config, such as "Nodes[].Name".
type unsampledField struct {
	path  string
	field reflect.StructField
}

func (s *synthesizer) table(t reflect.Type, path string) map[string]any {
	table := map[string]any{}
	s.into(t, table, path)
	return table
}

func (s *synthesizer) into(t reflect.Type, table map[string]any, path string) {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct || s.active[t] {
		return
	}
	if s.active == nil {
		s.active = map[reflect.Type]bool{}
	}
	s.active[t] = true
	defer delete(s.active, t)
	var embedded []reflect.StructField
	for i := range t.NumField() {
		f := t.Field(i)
		key, _, _ := strings.Cut(f.Tag.Get("toml"), ",")
		if f.Anonymous && key == "" && isStruct(f.Type) {
			embedded = append(embedded, f)
			continue
		}
		if !f.IsExported() || key == "-" {
			continue
		}
		if key == "" {
			key = f.Name
		}
		fieldPath := joinPath(path, f.Name)
		if value, ok := s.value(f.Type, fieldPath); ok {
			table[key] = value
		} else {
			s.unsampled = append(s.unsampled, unsampledField{path: fieldPath, field: f})
		}
	}
	// A promoted field loses to a direct field with the same key in both
	// decoders, so an embedded struct fills only the keys still open.
	for _, f := range embedded {
		promoted := map[string]any{}
		s.into(f.Type, promoted, path)
		for key, value := range promoted {
			if _, taken := table[key]; !taken {
				table[key] = value
			}
		}
	}
}

// isStruct reports whether t is a struct or a pointer to one. Both decoders
// flatten only those when embedded; any other embedded type is a field named
// after its type.
func isStruct(t reflect.Type) bool {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return t.Kind() == reflect.Struct
}

func joinPath(path, name string) string {
	if path == "" {
		return name
	}
	return path + "." + name
}

var (
	durationType = reflect.TypeFor[time.Duration]()
	textDecoder  = reflect.TypeFor[encoding.TextUnmarshaler]()
	jsonDecoder  = reflect.TypeFor[json.Unmarshaler]()
	tomlDecoder  = reflect.TypeFor[toml.Unmarshaler]()
)

// value returns an ordinary value for a field of type t, written the way an
// operator writes it in TOML, so a duration is a string. A string carries its
// field path, so two fields whose json tags are swapped decode differently.
func (s *synthesizer) value(t reflect.Type, path string) (any, bool) {
	if t == durationType {
		return "1m30s", true
	}
	if decodesItself(t) {
		return sampleText(t)
	}
	switch t.Kind() {
	case reflect.String:
		return "sample-" + path, true
	case reflect.Bool:
		return true, true
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return 7, true
	case reflect.Float32, reflect.Float64:
		return 1.5, true
	case reflect.Pointer:
		return s.value(t.Elem(), path)
	case reflect.Slice:
		if t.Elem().Kind() == reflect.String && !decodesItself(t.Elem()) {
			return []any{"first-" + path, "second-" + path}, true
		}
		if element, ok := s.element(t.Elem(), path+"[]"); ok {
			return []any{element}, true
		}
	case reflect.Map:
		if t.Key().Kind() != reflect.String {
			break
		}
		if t.Elem().Kind() == reflect.String && !decodesItself(t.Elem()) {
			return map[string]any{"key": "value-" + path}, true
		}
		if element, ok := s.element(t.Elem(), path+"[]"); ok {
			return map[string]any{"key": element}, true
		}
	case reflect.Struct:
		if nested := s.table(t, path); len(nested) > 0 {
			return nested, true
		}
	}
	return nil, false
}

// element returns one filled table for a collection element that is a
// struct or a pointer to one, so a list or map of tables still carries every
// nested key through both decoders.
func (s *synthesizer) element(t reflect.Type, path string) (any, bool) {
	element := t
	if element.Kind() == reflect.Pointer {
		element = element.Elem()
	}
	if element.Kind() != reflect.Struct {
		return nil, false
	}
	return s.value(t, path)
}

// sampleTexts are tried in order until a type's UnmarshalText accepts one.
var sampleTexts = []string{"sample", "192.0.2.7", "123e4567-e89b-12d3-a456-426614174000"}

// sampleText returns a value for a type that decodes itself through
// UnmarshalText only. A type that also has UnmarshalJSON or UnmarshalTOML,
// or accepts none of the samples, gets none.
func sampleText(t reflect.Type) (any, bool) {
	p := reflect.PointerTo(t)
	if p.Implements(jsonDecoder) || p.Implements(tomlDecoder) || !p.Implements(textDecoder) {
		return nil, false
	}
	for _, text := range sampleTexts {
		target, _ := reflect.New(t).Interface().(encoding.TextUnmarshaler)
		if target.UnmarshalText([]byte(text)) == nil {
			return text, true
		}
	}
	return nil, false
}

func decodesItself(t reflect.Type) bool {
	p := reflect.PointerTo(t)
	return p.Implements(textDecoder) || p.Implements(jsonDecoder) || p.Implements(tomlDecoder)
}

// CompareInputDecoding decodes table as JSON input through ParseModuleInput
// and as TOML input through ParseModuleTOMLInput, the two ways a tenant
// create request can carry a module's settings. It returns an error naming
// the difference when the configs differ or either decode fails, since a
// table neither input accepts would check nothing.
func CompareInputDecoding(module string, table map[string]any) error {
	raw, err := json.Marshal(table)
	if err != nil {
		return fmt.Errorf("encode %s table as JSON: %w", module, err)
	}
	var body bytes.Buffer
	if err := toml.NewEncoder(&body).Encode(table); err != nil {
		return fmt.Errorf("encode %s table as TOML: %w", module, err)
	}
	fromJSON, jsonErr := modules.ParseModuleInput(module, raw)
	fromTOML, tomlErr := modules.ParseModuleTOMLInput(module, body.String())
	switch {
	case jsonErr != nil && tomlErr != nil:
		return fmt.Errorf("%s: neither input decoded: JSON: %w; TOML: %w", module, jsonErr, tomlErr)
	case jsonErr != nil:
		return fmt.Errorf("%s: JSON input failed where TOML decoded: %w", module, jsonErr)
	case tomlErr != nil:
		return fmt.Errorf("%s: TOML input failed where JSON decoded: %w", module, tomlErr)
	case !reflect.DeepEqual(fromJSON, fromTOML):
		return fmt.Errorf("%s: JSON and TOML input decode differently\n json: %+v\n toml: %+v", module, fromJSON, fromTOML)
	}
	return nil
}

// keyMismatches describes each field among unsampled, and each field nested
// in one, whose json key differs from its toml key. encoding/json drops such
// a field from JSON input, and no sample value shows it.
func keyMismatches(unsampled []unsampledField) []string {
	w := keyWalker{seen: map[string]bool{}, open: map[reflect.Type]bool{}}
	for _, u := range unsampled {
		w.field(u.path, u.field)
	}
	return w.notes
}

// keyWalker visits a field once per path, and open stops a type that
// contains itself.
type keyWalker struct {
	seen  map[string]bool
	open  map[reflect.Type]bool
	notes []string
}

func (w *keyWalker) field(path string, f reflect.StructField) {
	tomlKey, tomlTagged := tagName(f, "toml")
	if w.seen[path] || tomlKey == "-" {
		return
	}
	w.seen[path] = true
	jsonKey, jsonTagged := tagName(f, "json")
	// Each decoder matches a fallback Go name without regard to case.
	agree := strings.EqualFold(tomlKey, jsonKey)
	if tomlTagged && jsonTagged {
		agree = tomlKey == jsonKey
	}
	if !agree {
		w.notes = append(w.notes, fmt.Sprintf("%s has toml key %q and json key %q", path, tomlKey, jsonKey))
	}
	w.nested(path, f.Type)
}

func (w *keyWalker) nested(path string, t reflect.Type) {
	for {
		switch t.Kind() {
		case reflect.Pointer:
			t = t.Elem()
			continue
		case reflect.Slice, reflect.Array, reflect.Map:
			t, path = t.Elem(), path+"[]"
			continue
		}
		break
	}
	if t.Kind() != reflect.Struct || w.open[t] {
		return
	}
	w.open[t] = true
	defer delete(w.open, t)
	for i := range t.NumField() {
		f := t.Field(i)
		if _, tagged := tagName(f, "toml"); f.Anonymous && !tagged {
			w.nested(path, f.Type)
			continue
		}
		if f.IsExported() {
			w.field(joinPath(path, f.Name), f)
		}
	}
}

// tagName returns f's name in its key tag, or its Go name and false when the
// tag gives none.
func tagName(f reflect.StructField, key string) (string, bool) {
	name, _, _ := strings.Cut(f.Tag.Get(key), ",")
	if name == "" {
		return f.Name, false
	}
	return name, true
}

// CheckFormInputsDecodeAlike runs formInputProblems, one subtest per module,
// for every module with a form.
//
// The table holds ordinary values, so differences that only edge values
// reach stay outside this check: a parser that trims or validates JSON input
// that the TOML path decodes as written (screentest refuses negative
// intervals only in its UnmarshalJSON), or one that accepts legacy key
// spellings in only one format.
func CheckFormInputsDecodeAlike(t *testing.T) {
	t.Helper()
	descriptors := modules.ListModuleConfigDescriptors()
	if len(descriptors) == 0 {
		t.Fatal("no onboarding forms are registered; the test binary must link the modules")
	}
	for _, d := range descriptors {
		t.Run(d.ModuleName, func(t *testing.T) {
			for _, err := range formInputProblems(d) {
				t.Error(err)
			}
		})
	}
}

// formInputProblems runs CompareInputDecoding over a table synthesized for
// form d's module. A module with its own ParseConfig reads JSON through json
// tags, so each field the table leaves out must also keep its json key equal
// to its toml key. A form with fields whose table comes out empty is a
// problem too, since the comparison would then check nothing.
func formInputProblems(d modules.ModuleConfigDescriptor) []error {
	cfg, err := modules.ParseModuleInput(d.ModuleName, json.RawMessage("{}"))
	if err != nil {
		return []error{fmt.Errorf("parse an empty %s table: %w", d.ModuleName, err)}
	}
	var s synthesizer
	table := s.table(reflect.TypeOf(cfg), "")
	var problems []error
	if len(table) == 0 && hasFields(d) {
		problems = append(problems, fmt.Errorf("%s: the synthesized table is empty, so no form field is compared", d.ModuleName))
	}
	if err := CompareInputDecoding(d.ModuleName, table); err != nil {
		problems = append(problems, err)
	}
	if modules.HasParseConfig(d.ModuleName) {
		for _, note := range keyMismatches(s.unsampled) {
			problems = append(problems, fmt.Errorf("%s: %s, so JSON input drops it", d.ModuleName, note))
		}
	}
	return problems
}

func hasFields(d modules.ModuleConfigDescriptor) bool {
	for _, g := range d.FieldGroups {
		for _, r := range g.Rows {
			if len(r.Fields) > 0 {
				return true
			}
		}
	}
	return false
}

// CheckDescribedConfigsAreOffered fails for a registered constructor whose
// config has a ConfigDescriptor method while its module never called
// RegisterModuleDescriptor, since onboarding would skip that form silently.
func CheckDescribedConfigsAreOffered(t *testing.T) {
	t.Helper()
	for _, r := range modules.RegisteredConstructs() {
		if _, ok := r.NewConfig().(modules.ConfigDescriber); !ok {
			continue
		}
		if _, ok := modules.GetModuleConfigDescriptor(r.Name); !ok {
			t.Errorf("%s: its config has a ConfigDescriptor method, but the module never calls RegisterModuleDescriptor, so onboarding never shows the form", r.Name)
		}
	}
}

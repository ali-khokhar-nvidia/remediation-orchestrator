// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package onboardingtest

import (
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

type SharedSettings struct {
	Region string `toml:"region"`
}

// FormLabel is a scalar a config can embed. Both decoders key it by its type
// name, so field lookup must not walk into it.
type FormLabel string

// graceDuration decodes a duration from text, as a duration wrapper does.
type graceDuration time.Duration

func (d *graceDuration) UnmarshalText(text []byte) error {
	parsed, err := time.ParseDuration(string(text))
	*d = graceDuration(parsed)
	return err
}

type formClient struct {
	Token string `toml:"token"`
}

type formConfig struct {
	FormLabel
	SharedSettings
	Name     string                `toml:"name"`
	Address  net.IP                `toml:"address"`
	Interval string                `toml:"interval"`
	Wait     time.Duration         `toml:"wait"`
	Grace    graceDuration         `toml:"grace"`
	Skipped  string                `toml:"-"`
	Count    int                   `toml:"count"`
	Ratio    *float64              `toml:"ratio"`
	Enabled  bool                  `toml:"enabled"`
	Override *bool                 `toml:"override"`
	Tags     []string              `toml:"tags"`
	Labels   map[string]string     `toml:"labels"`
	Clients  map[string]formClient `toml:"clients"`
	Nested   *struct {
		Host string `toml:"host"`
	} `toml:"nested"`
	ByPort   map[int]string `toml:"by_port"`
	Ports    []int          `toml:"ports"`
	Untagged string
	hidden   string
}

func (formConfig) Validate() error { return nil }

// shadowConfig has a direct field and a promoted one with the same key, and
// both decoders fill the direct one.
type shadowConfig struct {
	SharedSettings
	Region bool `toml:"region"`
}

func (shadowConfig) Validate() error { return nil }

func configs(byModule map[string]modules.ModuleConfig) ConfigOf {
	return func(module string) (modules.ModuleConfig, error) {
		if cfg, ok := byModule[module]; ok {
			return cfg, nil
		}
		return nil, errors.New("unknown module")
	}
}

func form(module string, fields ...modules.FormField) modules.ModuleConfigDescriptor {
	return modules.ModuleConfigDescriptor{
		ModuleName:  module,
		FieldGroups: []modules.FormFieldGroup{{Rows: []modules.FormRow{{Fields: fields}}}},
	}
}

func field(id, path, typ string) modules.FormField {
	return modules.FormField{ID: id, JSONPath: path, Type: typ}
}

func TestFormProblemsAcceptsEveryFieldShape(t *testing.T) {
	alpha := form("alpha",
		field("a-region", "region", "text"),
		field("a-name", "name", "text"),
		field("a-address", "address", "text"),
		field("a-interval", "interval", "duration"),
		field("a-wait", "wait", "duration"),
		field("a-grace", "grace", "duration"),
		field("a-label", "FormLabel", "text"),
		field("a-count", "count", "number"),
		field("a-ratio", "ratio", "number"),
		field("a-enabled", "enabled", "checkbox"),
		field("a-override", "override", "tristate"),
		field("a-tags", "tags", "text_list"),
		field("a-labels", "labels", "key_value_map"),
		field("a-client-token", "clients.primary.token", "text"),
		field("a-nested-host", "nested.host", "text"),
		field("a-untagged", "Untagged", "text"),
	)
	alpha.Dependencies = []string{"beta"}
	beta := form("beta", field("b-name", "name", "text"))
	shadow := form("shadow", field("s-region", "region", "checkbox"))
	byModule := map[string]modules.ModuleConfig{"alpha": formConfig{}, "beta": &formConfig{}, "shadow": shadowConfig{}}

	if problems := FormProblems([]modules.ModuleConfigDescriptor{alpha, beta, shadow}, configs(byModule)); len(problems) > 0 {
		t.Fatalf("FormProblems = %v, want none", problems)
	}
}

func TestFormProblemsCatchesEachMismatch(t *testing.T) {
	tests := []struct {
		name  string
		forms []modules.ModuleConfigDescriptor
		want  string
	}{
		{
			name:  "config that does not parse",
			forms: []modules.ModuleConfigDescriptor{form("missing", field("m-name", "name", "text"))},
			want:  "missing: parse an empty config: unknown module",
		},
		{
			name:  "unknown key",
			forms: []modules.ModuleConfigDescriptor{form("alpha", field("a-x", "nmae", "text"))},
			want:  `alpha field "nmae": onboardingtest.formConfig has no toml key "nmae"; fix the path or the tag`,
		},
		{
			name:  "path past a value",
			forms: []modules.ModuleConfigDescriptor{form("alpha", field("a-x", "name.first", "text"))},
			want:  `alpha field "name.first": path continues past string at "first", which has no keys`,
		},
		{
			name:  "path into a map without string keys",
			forms: []modules.ModuleConfigDescriptor{form("alpha", field("a-x", "by_port.80", "text"))},
			want:  `alpha field "by_port.80": path continues past map[int]string at "80", which has no keys`,
		},
		{
			name:  "text on a number",
			forms: []modules.ModuleConfigDescriptor{form("alpha", field("a-x", "count", "text"))},
			want:  `alpha field "count": type "text" cannot hold a int; pick the form type for that Go type`,
		},
		{
			name:  "duration on an address",
			forms: []modules.ModuleConfigDescriptor{form("alpha", field("a-x", "address", "duration"))},
			want:  `alpha field "address": type "duration" cannot hold a net.IP`,
		},
		{
			name:  "path to a field tagged -",
			forms: []modules.ModuleConfigDescriptor{form("alpha", field("a-x", "-", "text"))},
			want:  `alpha field "-": onboardingtest.formConfig has no toml key "-"`,
		},
		{
			name:  "duration on a number",
			forms: []modules.ModuleConfigDescriptor{form("alpha", field("a-x", "count", "duration"))},
			want:  `alpha field "count": type "duration" cannot hold a int`,
		},
		{
			name:  "number on a duration",
			forms: []modules.ModuleConfigDescriptor{form("alpha", field("a-x", "wait", "number"))},
			want:  `alpha field "wait": type "number" cannot hold a time.Duration`,
		},
		{
			name:  "number on a string",
			forms: []modules.ModuleConfigDescriptor{form("alpha", field("a-x", "name", "number"))},
			want:  `alpha field "name": type "number" cannot hold a string`,
		},
		{
			name:  "checkbox on an optional bool",
			forms: []modules.ModuleConfigDescriptor{form("alpha", field("a-x", "override", "checkbox"))},
			want:  `alpha field "override": type "checkbox" cannot hold a *bool`,
		},
		{
			name:  "tristate on a plain bool",
			forms: []modules.ModuleConfigDescriptor{form("alpha", field("a-x", "enabled", "tristate"))},
			want:  `alpha field "enabled": type "tristate" cannot hold a bool`,
		},
		{
			name:  "tristate on another pointer",
			forms: []modules.ModuleConfigDescriptor{form("alpha", field("a-x", "ratio", "tristate"))},
			want:  `alpha field "ratio": type "tristate" cannot hold a *float64`,
		},
		{
			name:  "text_list on a map",
			forms: []modules.ModuleConfigDescriptor{form("alpha", field("a-x", "labels", "text_list"))},
			want:  `alpha field "labels": type "text_list" cannot hold a map[string]string`,
		},
		{
			name:  "key_value_map on a list",
			forms: []modules.ModuleConfigDescriptor{form("alpha", field("a-x", "tags", "key_value_map"))},
			want:  `alpha field "tags": type "key_value_map" cannot hold a []string`,
		},
		{
			name:  "key_value_map on a map of tables",
			forms: []modules.ModuleConfigDescriptor{form("alpha", field("a-x", "clients", "key_value_map"))},
			want:  `alpha field "clients": type "key_value_map" cannot hold a map[string]onboardingtest.formClient`,
		},
		{
			name:  "text_list on a list of numbers",
			forms: []modules.ModuleConfigDescriptor{form("alpha", field("a-x", "ports", "text_list"))},
			want:  `alpha field "ports": type "text_list" cannot hold a []int`,
		},
		{
			name:  "key_value_map on a map with number keys",
			forms: []modules.ModuleConfigDescriptor{form("alpha", field("a-x", "by_port", "key_value_map"))},
			want:  `alpha field "by_port": type "key_value_map" cannot hold a map[int]string`,
		},
		{
			name:  "unexported field",
			forms: []modules.ModuleConfigDescriptor{form("alpha", field("a-x", "hidden", "text"))},
			want:  `alpha field "hidden": onboardingtest.formConfig has no toml key "hidden"`,
		},
		{
			name:  "unknown form type",
			forms: []modules.ModuleConfigDescriptor{form("alpha", field("a-x", "name", "textarea"))},
			want:  `alpha field "name": type "textarea" cannot hold a string`,
		},
		{
			name:  "missing ID",
			forms: []modules.ModuleConfigDescriptor{form("alpha", field("", "name", "text"))},
			want:  `alpha field "name": has no ID; set one or leave the registry to fill it`,
		},
		{
			name: "ID shared across forms",
			forms: []modules.ModuleConfigDescriptor{
				form("alpha", field("shared", "name", "text")),
				form("beta", field("shared", "region", "text")),
			},
			want: `beta field "region": ID "shared" is also used by alpha field "name"; IDs must be unique across forms`,
		},
		{
			name: "dependency without a form",
			forms: func() []modules.ModuleConfigDescriptor {
				alpha := form("alpha", field("a-name", "name", "text"))
				alpha.Dependencies = []string{"signals"}
				return []modules.ModuleConfigDescriptor{alpha}
			}(),
			want: `alpha: declares dependency "signals", which has no form; give signals a form or drop the dependency`,
		},
	}
	byModule := map[string]modules.ModuleConfig{"alpha": formConfig{}, "beta": formConfig{}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			problems := FormProblems(tt.forms, configs(byModule))
			if len(problems) != 1 || !strings.Contains(problems[0].Error(), tt.want) {
				t.Fatalf("FormProblems = %v, want one problem containing %q", problems, tt.want)
			}
		})
	}
}

// shouting stores its value as written and encodes it upper-cased, the way
// a config type with its own MarshalText can drift from what it decoded.
type shouting string

func (s *shouting) UnmarshalText(text []byte) error {
	*s = shouting(text)
	return nil
}

func (s shouting) MarshalText() ([]byte, error) {
	return []byte(strings.ToUpper(string(s))), nil
}

type editConfig struct {
	Name  string   `toml:"name"`
	Count int      `toml:"count"`
	Mode  shouting `toml:"mode"`
}

func (editConfig) Validate() error { return nil }

// registerEditFixture registers the round-trip module once per process,
// since RegisterConstruct panics on a second registration under -count.
var registerEditFixture sync.Once

func TestEditRoundTrip(t *testing.T) {
	registerEditFixture.Do(func() {
		// No ParseConfig, so the registry decodes through editConfig's toml tags.
		modules.RegisterConstruct("edit_round_trip", func(*editConfig, *modules.Loader, modules.Infra, worker.Worker) (scriptrt.Module, error) {
			return nil, nil
		})
		modules.RegisterModuleDescriptor("edit_round_trip", modules.ModuleRegistration{})
	})
	tests := []struct {
		name  string
		table map[string]any
		want  string
	}{
		{name: "keeps every setting", table: map[string]any{"name": "sample", "count": 7, "mode": "LOUD"}},
		{name: "changed by the encoder", table: map[string]any{"mode": "quiet"}, want: "edit_round_trip: an edit changes the config"},
		{name: "table that does not decode", table: map[string]any{"count": "seven"}, want: "edit_round_trip: decode the table"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := EditRoundTrip("edit_round_trip", tt.table)
			switch {
			case tt.want == "" && err != nil:
				t.Fatalf("EditRoundTrip: %v", err)
			case tt.want != "" && (err == nil || !strings.Contains(err.Error(), tt.want)):
				t.Fatalf("EditRoundTrip = %v, want an error containing %q", err, tt.want)
			}
		})
	}
}

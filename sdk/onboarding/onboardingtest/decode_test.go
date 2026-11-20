// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package onboardingtest

import (
	"encoding/json"
	"errors"
	"net/netip"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

type synthTLS struct {
	CAPath  string    `toml:"ca_path"`
	Expires time.Time `toml:"expires"`
}

type synthBase struct {
	Region string `toml:"region"`
}

type synthNode struct {
	Name string    `toml:"name"`
	Seen time.Time `toml:"seen"`
}

// level decodes itself through UnmarshalText alone, so a table sets it to the
// first sample text, though never as a list or map element.
type level string

func (l *level) UnmarshalText(text []byte) error {
	*l = level(text)
	return nil
}

// bothWays accepts any text but also decodes JSON itself, so the two inputs
// reach different methods and a table never sets it.
type bothWays string

func (b *bothWays) UnmarshalText(text []byte) error {
	*b = bothWays(text)
	return nil
}

func (b *bothWays) UnmarshalJSON(data []byte) error {
	*b = bothWays(data)
	return nil
}

// rejectsAll decodes itself through UnmarshalText and accepts no sample text.
type rejectsAll string

func (*rejectsAll) UnmarshalText([]byte) error { return errors.New("never") }

type synthEmpty struct{}

type synthConfig struct {
	synthBase
	Host     string            `toml:"host,omitempty"`
	Port     int               `toml:"port"`
	Ratio    float64           `toml:"ratio"`
	Enabled  bool              `toml:"enabled"`
	Verify   *bool             `toml:"verify"`
	Retries  *int              `toml:"retries"`
	Timeout  time.Duration     `toml:"timeout"`
	Channels []string          `toml:"channels"`
	Labels   map[string]string `toml:"labels"`
	TLS      synthTLS          `toml:"tls"`

	Nodes    []synthNode           `toml:"nodes"`
	ByName   map[string]synthNode  `toml:"by_name"`
	Proxy    *synthTLS             `toml:"proxy"`
	Peers    []*synthNode          `toml:"peers"`
	ByPeer   map[string]*synthNode `toml:"by_peer"`
	Stamps   []time.Time           `toml:"stamps"`
	Ports    []int                 `toml:"ports"`
	Empties  []synthEmpty          `toml:"empties"`
	ByCount  map[int]synthNode     `toml:"by_count"`
	Level    level                 `toml:"level"`
	Levels   []level               `toml:"levels"`
	ByLevel  map[string]level      `toml:"by_level"`
	Stamp    time.Time             `toml:"stamp"`
	Addr     netip.Addr            `toml:"addr"`
	Never    rejectsAll            `toml:"never"`
	Both     bothWays              `toml:"both"`
	Empty    synthEmpty            `toml:"empty"`
	Skipped  string                `toml:"-"`
	Untagged string
	hidden   string `toml:"hidden"`
}

func (synthConfig) Validate() error { return nil }

func TestSynthesizeTableSetsEveryKindAFormHolds(t *testing.T) {
	want := map[string]any{
		"region":   "sample-Region",
		"host":     "sample-Host",
		"port":     7,
		"ratio":    1.5,
		"enabled":  true,
		"verify":   true,
		"retries":  7,
		"timeout":  "1m30s",
		"channels": []any{"first-Channels", "second-Channels"},
		"labels":   map[string]any{"key": "value-Labels"},
		"tls":      map[string]any{"ca_path": "sample-TLS.CAPath"},
		"nodes":    []any{map[string]any{"name": "sample-Nodes[].Name"}},
		"by_name":  map[string]any{"key": map[string]any{"name": "sample-ByName[].Name"}},
		"proxy":    map[string]any{"ca_path": "sample-Proxy.CAPath"},
		"peers":    []any{map[string]any{"name": "sample-Peers[].Name"}},
		"by_peer":  map[string]any{"key": map[string]any{"name": "sample-ByPeer[].Name"}},
		"level":    "sample",
		"addr":     "192.0.2.7",
		"Untagged": "sample-Untagged",
	}
	if got := SynthesizeTable(&synthConfig{hidden: "unused"}); !reflect.DeepEqual(got, want) {
		t.Fatalf("SynthesizeTable = %v\nwant              %v", got, want)
	}
}

func TestSynthesizeTableRecordsTheFieldsItLeavesOut(t *testing.T) {
	var s synthesizer
	s.table(reflect.TypeFor[*synthConfig](), "")
	var got []string
	for _, u := range s.unsampled {
		got = append(got, u.path)
	}
	want := []string{
		"TLS.Expires", "Nodes[].Seen", "ByName[].Seen", "Proxy.Expires", "Peers[].Seen", "ByPeer[].Seen",
		"Stamps", "Ports", "Empties", "ByCount", "Levels", "ByLevel", "Stamp", "Never", "Both", "Empty",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("unsampled = %v\nwant        %v", got, want)
	}
}

func TestSynthesizeTableStopsAtARecurringType(t *testing.T) {
	var s synthesizer
	if got := s.table(reflect.TypeFor[keyLoop](), ""); len(got) != 0 {
		t.Fatalf("table = %v, want it empty", got)
	}
	if len(s.unsampled) != 1 || s.unsampled[0].path != "Next" {
		t.Fatalf("unsampled = %v, want only Next", s.unsampled)
	}
}

type promotedMode struct {
	Mode string `toml:"mode"`
}

// directFirst and embeddedFirst give a direct field and a promoted one the
// same key, in both orders.
type directFirst struct {
	Mode bool `toml:"mode"`
	promotedMode
}

type embeddedFirst struct {
	promotedMode
	Mode bool `toml:"mode"`
}

func TestSynthesizeTableKeepsTheDirectField(t *testing.T) {
	for _, cfg := range []any{directFirst{}, embeddedFirst{}} {
		if got := SynthesizeTable(cfg)["mode"]; got != true {
			t.Errorf("%T mode = %v, want the direct bool", cfg, got)
		}
	}
}

// Label is a scalar a config can embed. Both decoders key it by its type name.
type Label string

type labelled struct {
	Label
	Name string `toml:"name"`
}

func TestSynthesizeTableSamplesAnEmbeddedScalar(t *testing.T) {
	want := map[string]any{"Label": "sample-Label", "name": "sample-Name"}
	if got := SynthesizeTable(labelled{}); !reflect.DeepEqual(got, want) {
		t.Fatalf("SynthesizeTable = %v, want %v", got, want)
	}
}

type keyChild struct {
	Deep string `toml:"deep_field"`
}

type keyLoop struct {
	Next *keyLoop `toml:"next" json:"next"`
}

type keySample struct {
	Good      string           `toml:"good" json:"good"`
	MissingJS string           `toml:"missing_js"`
	Excluded  string           `toml:"excluded" json:"-"`
	Mismatch  string           `toml:"a_key" json:"b_key"`
	CaseOnly  string           `toml:"case" json:"Case"`
	Named     string           `json:"named"`
	Renamed   string           `json:"other"`
	Untagged  string           // both decoders key it by its Go name
	DashTOML  string           `toml:"-" json:"dash"`
	ByCount   map[int]keyChild `toml:"by_count" json:"by_count"`
	Loop      keyLoop          `toml:"loop" json:"loop"`
	keyChild
	hidden string `toml:"hidden"`
}

type keyHolder struct {
	Sample keySample `toml:"sample" json:"sample"`
}

func TestKeyMismatches(t *testing.T) {
	field, _ := reflect.TypeFor[keyHolder]().FieldByName("Sample")
	sample := unsampledField{path: "Sample", field: field}
	got := keyMismatches([]unsampledField{sample, sample})
	want := []string{
		`Sample.MissingJS has toml key "missing_js" and json key "MissingJS"`,
		`Sample.Excluded has toml key "excluded" and json key "-"`,
		`Sample.Mismatch has toml key "a_key" and json key "b_key"`,
		`Sample.CaseOnly has toml key "case" and json key "Case"`,
		`Sample.Renamed has toml key "Renamed" and json key "other"`,
		`Sample.ByCount[].Deep has toml key "deep_field" and json key "Deep"`,
		`Sample.Deep has toml key "deep_field" and json key "Deep"`,
	}
	if !slices.Equal(got, want) {
		t.Fatalf("keyMismatches =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// unsampledConfig has a field each decoder sets through its own method, so
// no sample reaches it, and its json tag names another key.
type unsampledConfig struct {
	Host string   `toml:"host" json:"host"`
	Both bothWays `toml:"both" json:"other"`
}

func (unsampledConfig) Validate() error { return nil }

// nothingSampledConfig has no field a sample reaches.
type nothingSampledConfig struct {
	Both bothWays `toml:"both" json:"both"`
}

func (nothingSampledConfig) Validate() error { return nil }

// swappedConfig has two string fields whose json tags name each other's
// toml key, so JSON input fills the wrong fields.
type swappedConfig struct {
	Primary   string `toml:"primary" json:"secondary"`
	Secondary string `toml:"secondary" json:"primary"`
}

func (swappedConfig) Validate() error { return nil }

// untaggedConfig has no tags, so both inputs key its fields by Go name.
type untaggedConfig struct {
	Domain string
	Zone   string
}

func (untaggedConfig) Validate() error { return nil }

// RegisterConstruct panics on a second registration, so each test registers
// its fixture modules once per process, and -count reruns still pass.
var (
	registerInputFixtures  sync.Once
	registerDecodeFixtures sync.Once
)

func registerInputModules() {
	modules.RegisterModuleDescriptor("inputs_unsampled_json", modules.ModuleRegistration{ParseConfig: jsonParser[unsampledConfig]()})
	// No ParseConfig, so JSON input decodes through the toml tags as well.
	modules.RegisterConstruct("inputs_unsampled_toml", func(*unsampledConfig, *modules.Loader, modules.Infra, worker.Worker) (scriptrt.Module, error) {
		return nil, nil
	})
	modules.RegisterModuleDescriptor("inputs_unsampled_toml", modules.ModuleRegistration{})
	modules.RegisterModuleDescriptor("inputs_nothing_sampled", modules.ModuleRegistration{ParseConfig: jsonParser[nothingSampledConfig]()})
	modules.RegisterModuleDescriptor("inputs_untagged", modules.ModuleRegistration{ParseConfig: jsonParser[untaggedConfig]()})
	modules.RegisterModuleDescriptor("inputs_untagged_drops", modules.ModuleRegistration{
		ParseConfig: func(raw json.RawMessage) (modules.ModuleConfig, error) {
			cfg := &untaggedConfig{}
			if err := json.Unmarshal(raw, cfg); err != nil {
				return nil, err
			}
			cfg.Domain = ""
			return cfg, nil
		},
	})
	modules.RegisterModuleDescriptor("inputs_swapped_json", modules.ModuleRegistration{ParseConfig: jsonParser[swappedConfig]()})
}

func TestFormInputProblems(t *testing.T) {
	registerInputFixtures.Do(registerInputModules)
	withFields := []modules.FormFieldGroup{{Rows: []modules.FormRow{{Fields: []modules.FormField{{JSONPath: "host"}}}}}}

	tests := []struct {
		name   string
		module string
		groups []modules.FormFieldGroup
		want   []string
	}{
		{
			name: "own parser, unsampled field with another json key", module: "inputs_unsampled_json", groups: withFields,
			want: []string{`inputs_unsampled_json: Both has toml key "both" and json key "other", so JSON input drops it`},
		},
		{name: "derived parser reads JSON through toml tags", module: "inputs_unsampled_toml", groups: withFields},
		{
			name: "form with fields and an empty table", module: "inputs_nothing_sampled", groups: withFields,
			want: []string{"inputs_nothing_sampled: the synthesized table is empty, so no form field is compared"},
		},
		{name: "fieldless form and an empty table", module: "inputs_nothing_sampled"},
		{
			name: "form with an empty row and an empty table", module: "inputs_nothing_sampled",
			groups: []modules.FormFieldGroup{{Label: "Rowless", Rows: []modules.FormRow{{}}}},
		},
		{name: "untagged fields decode alike", module: "inputs_untagged", groups: withFields},
		{
			name: "parser drops an untagged field", module: "inputs_untagged_drops", groups: withFields,
			want: []string{"inputs_untagged_drops: JSON and TOML input decode differently"},
		},
		{
			name: "own parser, json tags swapped between two fields", module: "inputs_swapped_json", groups: withFields,
			want: []string{"inputs_swapped_json: JSON and TOML input decode differently"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			problems := formInputProblems(modules.ModuleConfigDescriptor{ModuleName: tc.module, FieldGroups: tc.groups})
			if len(problems) != len(tc.want) {
				t.Fatalf("formInputProblems = %v, want %d problems: %q", problems, len(tc.want), tc.want)
			}
			for i, want := range tc.want {
				if !strings.HasPrefix(problems[i].Error(), want) {
					t.Errorf("problem %d = %q, want prefix %q", i, problems[i], want)
				}
			}
		})
	}
}

// tagsOnlyConfig decodes through its toml tags, so both inputs agree.
type tagsOnlyConfig struct {
	Host    string        `toml:"host"`
	Timeout time.Duration `toml:"timeout"`
}

func (tagsOnlyConfig) Validate() error { return nil }

// mismatchedConfig still parses with encoding/json, and its json tag names a
// different key than its toml tag.
type mismatchedConfig struct {
	Host string `toml:"a_key" json:"b_key"`
}

func (mismatchedConfig) Validate() error { return nil }

// mismatchedListConfig carries the mismatched tag one level down, inside a
// list of tables.
type mismatchedListConfig struct {
	Items []*mismatchedConfig `toml:"items" json:"items"`
}

func (mismatchedListConfig) Validate() error { return nil }

// mismatchedAddrConfig parses with encoding/json, and the json tag on a field
// that decodes itself through UnmarshalText names a different key.
type mismatchedAddrConfig struct {
	Addr netip.Addr `toml:"addr" json:"address"`
}

func (mismatchedAddrConfig) Validate() error { return nil }

// jsonDurationConfig parses with encoding/json, which cannot read "1m30s"
// into a time.Duration.
type jsonDurationConfig struct {
	Timeout time.Duration `toml:"timeout" json:"timeout"`
}

func (jsonDurationConfig) Validate() error { return nil }

// portConfig is returned unread by a parser that ignores its JSON input, so
// only the TOML path sees a wrongly typed port.
type portConfig struct {
	Port int `toml:"port"`
}

func (portConfig) Validate() error { return nil }

func jsonParser[T any, PT interface {
	*T
	modules.ModuleConfig
}]() modules.ModuleInputParser {
	return func(raw json.RawMessage) (modules.ModuleConfig, error) {
		cfg := PT(new(T))
		if err := json.Unmarshal(raw, cfg); err != nil {
			return nil, err
		}
		return cfg, nil
	}
}

func registerDecodeModules() {
	// No ParseConfig, so the registry derives one through the toml tags.
	modules.RegisterConstruct("decode_tags_only", func(*tagsOnlyConfig, *modules.Loader, modules.Infra, worker.Worker) (scriptrt.Module, error) {
		return nil, nil
	})
	modules.RegisterModuleDescriptor("decode_tags_only", modules.ModuleRegistration{})
	modules.RegisterModuleDescriptor("decode_mismatched_tag", modules.ModuleRegistration{ParseConfig: jsonParser[mismatchedConfig]()})
	modules.RegisterModuleDescriptor("decode_mismatched_list", modules.ModuleRegistration{ParseConfig: jsonParser[mismatchedListConfig]()})
	modules.RegisterModuleDescriptor("decode_mismatched_addr", modules.ModuleRegistration{ParseConfig: jsonParser[mismatchedAddrConfig]()})
	modules.RegisterModuleDescriptor("decode_json_duration", modules.ModuleRegistration{ParseConfig: jsonParser[jsonDurationConfig]()})
	modules.RegisterModuleDescriptor("decode_ignores_input", modules.ModuleRegistration{
		ParseConfig: func(json.RawMessage) (modules.ModuleConfig, error) { return &portConfig{}, nil },
	})
	// Registration needs null to decode, so this parser rejects all else.
	modules.RegisterModuleDescriptor("decode_rejects_all", modules.ModuleRegistration{
		ParseConfig: func(raw json.RawMessage) (modules.ModuleConfig, error) {
			if string(raw) == "null" {
				return &portConfig{}, nil
			}
			return nil, errors.New("rejected")
		},
	})
}

func TestCompareInputDecoding(t *testing.T) {
	registerDecodeFixtures.Do(registerDecodeModules)

	tests := []struct {
		module  string
		cfg     any
		table   map[string]any
		wantErr string
	}{
		{module: "decode_tags_only", cfg: tagsOnlyConfig{}},
		{module: "decode_mismatched_tag", cfg: mismatchedConfig{}, wantErr: "decode_mismatched_tag: JSON and TOML input decode differently"},
		{module: "decode_mismatched_list", cfg: mismatchedListConfig{}, wantErr: "decode_mismatched_list: JSON and TOML input decode differently"},
		{module: "decode_mismatched_addr", cfg: mismatchedAddrConfig{}, wantErr: "decode_mismatched_addr: JSON and TOML input decode differently"},
		{module: "decode_json_duration", cfg: jsonDurationConfig{}, wantErr: "decode_json_duration: JSON input failed where TOML decoded"},
		{module: "decode_ignores_input", table: map[string]any{"port": "seven"}, wantErr: "decode_ignores_input: TOML input failed where JSON decoded"},
		{module: "decode_rejects_all", cfg: tagsOnlyConfig{}, wantErr: "decode_rejects_all: neither input decoded"},
	}
	for _, tc := range tests {
		t.Run(tc.module, func(t *testing.T) {
			table := tc.table
			if table == nil {
				table = SynthesizeTable(tc.cfg)
			}
			err := CompareInputDecoding(tc.module, table)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("CompareInputDecoding: %v", err)
				}
				return
			}
			if err == nil || !strings.HasPrefix(err.Error(), tc.wantErr) {
				t.Fatalf("CompareInputDecoding err = %v, want prefix %q", err, tc.wantErr)
			}
		})
	}
}

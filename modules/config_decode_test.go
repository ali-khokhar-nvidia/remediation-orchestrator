// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package modules

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"
)

type decodeNode struct {
	Name string `toml:"name"`
}

type decodeTLS struct {
	CAPath string `toml:"ca_path"`
}

// decodeConfig has toml tags only, as a config decoded through them would.
type decodeConfig struct {
	Host     string            `toml:"host"`
	Port     int               `toml:"port"`
	Ratio    float64           `toml:"ratio"`
	Enabled  bool              `toml:"enabled"`
	Verify   *bool             `toml:"verify"`
	Timeout  time.Duration     `toml:"timeout"`
	Backoff  time.Duration     `toml:"backoff"`
	Channels []string          `toml:"channels"`
	Labels   map[string]string `toml:"labels"`
	TLS      decodeTLS         `toml:"tls"`
	Nodes    []decodeNode      `toml:"nodes"`
	Region   string            `toml:"region"`
}

func (decodeConfig) Validate() error { return nil }

var parseDecodeConfig = parseThroughTOML(func() ModuleConfig { return &decodeConfig{} })

func TestParseThroughTOMLDecodesEveryShape(t *testing.T) {
	parse := parseDecodeConfig
	got, err := parse(json.RawMessage(`{
		"host": "db1",
		"port": 5432,
		"ratio": 2,
		"enabled": true,
		"verify": false,
		"timeout": "5m",
		"backoff": 3000000000,
		"channels": ["a", "b"],
		"labels": {"team.name": "infra"},
		"tls": {"ca_path": "/ca.pem"},
		"nodes": [{"name": "n1"}, {"name": "n2"}],
		"region": null,
		"unknown": "ignored"
	}`))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	verify := false
	want := &decodeConfig{
		Host: "db1", Port: 5432, Ratio: 2, Enabled: true, Verify: &verify,
		Timeout: 5 * time.Minute, Backoff: 3 * time.Second,
		Channels: []string{"a", "b"}, Labels: map[string]string{"team.name": "infra"},
		TLS: decodeTLS{CAPath: "/ca.pem"}, Nodes: []decodeNode{{Name: "n1"}, {Name: "n2"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("decoded %+v\nwant    %+v", got, want)
	}
}

func TestParseThroughTOMLNullIsTheZeroConfig(t *testing.T) {
	got, err := parseDecodeConfig(json.RawMessage(`null`))
	if err != nil {
		t.Fatalf("parse null: %v", err)
	}
	if !reflect.DeepEqual(got, &decodeConfig{}) {
		t.Fatalf("parse null = %+v, want the zero config", got)
	}
}

// Module input can hold credentials, so no rejection may echo the value.
func TestParseThroughTOMLRejectsBadInputWithoutEchoingIt(t *testing.T) {
	const secret = "s3cr3t-token"
	tests := []struct {
		name    string
		raw     string
		wantErr string
	}{
		{name: "malformed JSON", raw: `{"name": "` + secret + `"`, wantErr: "decode JSON module input: "},
		{name: "null array element", raw: `{"nodes": [{"name": "` + secret + `"}, null]}`, wantErr: "encode JSON module input as TOML: "},
		{name: "string", raw: `"` + secret + `"`, wantErr: "JSON module input must be an object, got a string"},
		{name: "boolean", raw: `true`, wantErr: "JSON module input must be an object, got a boolean"},
		{name: "number", raw: `1234567`, wantErr: "JSON module input must be an object, got a number"},
		{name: "array", raw: `["` + secret + `"]`, wantErr: "JSON module input must be an object, got an array"},
		{name: "trailing data", raw: `{"host": "db1"} "` + secret + `"`, wantErr: "decode JSON module input: unexpected data after the JSON value"},
		{name: "second object", raw: `{"host": "db1"} {"host": "` + secret + `"}`, wantErr: "decode JSON module input: unexpected data after the JSON value"},
		{name: "invalid duration", raw: `{"timeout": "` + secret + `"}`, wantErr: `decode JSON module input through toml tags: invalid value for "timeout"`},
		{name: "number out of range", raw: `{"port": 1234567e9999}`, wantErr: `encode JSON module input as TOML: "port" holds a number out of range`},
		{name: "nested number out of range", raw: `{"nodes": [{"name": "a"}, {"port": -1234567e9999}]}`, wantErr: `encode JSON module input as TOML: "nodes[1].port" holds a number out of range`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseDecodeConfig(json.RawMessage(tc.raw))
			if err == nil || !strings.HasPrefix(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want prefix %q", err, tc.wantErr)
			}
			if strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "1234567") {
				t.Fatalf("err %q echoes the submitted value", err)
			}
		})
	}
}

// A number too large for an int64 still fits a float64, so it decodes.
func TestParseThroughTOMLKeepsANumberAFloatHolds(t *testing.T) {
	got, err := parseDecodeConfig(json.RawMessage(`{"ratio": 1e300}`))
	if err != nil {
		t.Fatalf("parse ratio 1e300: %v", err)
	}
	if ratio := got.(*decodeConfig).Ratio; ratio != 1e300 {
		t.Fatalf("ratio = %v, want 1e300", ratio)
	}
}

func TestParseThroughTOMLRejectsAFractionInAnIntField(t *testing.T) {
	if _, err := parseDecodeConfig(json.RawMessage(`{"port": 1.5}`)); err == nil {
		t.Fatal("port 1.5 decoded into an int field, want an error")
	}
}

func TestParseThroughTOMLBoundsNesting(t *testing.T) {
	nested := func(open, close string, levels int) json.RawMessage {
		return json.RawMessage(`{"extra": ` + strings.Repeat(open, levels-1) + `1` + strings.Repeat(close, levels-1) + `}`)
	}
	tests := []struct {
		name    string
		raw     json.RawMessage
		wantErr bool
	}{
		{name: "objects at the limit", raw: nested(`{"a": `, `}`, maxJSONInputDepth)},
		{name: "objects past the limit", raw: nested(`{"a": `, `}`, maxJSONInputDepth+1), wantErr: true},
		{name: "arrays past the limit", raw: nested(`[`, `]`, maxJSONInputDepth+1), wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseDecodeConfig(tc.raw)
			want := "JSON module input nests deeper than 20 levels"
			if tc.wantErr && (err == nil || err.Error() != want) {
				t.Fatalf("err = %v, want %q", err, want)
			}
			if !tc.wantErr && err != nil && strings.Contains(err.Error(), "nests deeper") {
				t.Fatalf("err = %v, want the depth check to pass", err)
			}
		})
	}
}

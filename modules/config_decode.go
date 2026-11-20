// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package modules

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"

	"github.com/BurntSushi/toml"
)

// parseThroughTOML returns a parser that decodes JSON module input into a
// fresh newConfig() through its toml tags, the same tags the loaders decode
// with. A config then needs no json tags, and a time.Duration field accepts
// "5m" from JSON as it does from TOML.
func parseThroughTOML(newConfig func() ModuleConfig) ModuleInputParser {
	return func(raw json.RawMessage) (ModuleConfig, error) {
		cfg := newConfig()
		if err := decodeThroughTOML(raw, cfg); err != nil {
			return nil, err
		}
		return cfg, nil
	}
}

// decodeThroughTOML re-encodes a JSON object as TOML and decodes that into
// target. Numbers stay json.Number, so an integer is written as a TOML integer
// that an int field accepts, where a float64 would be rejected. A JSON null,
// at the top or as an object value, leaves the default in place. A null
// inside an array is rejected, since TOML has no null element. Errors before
// the final decode never quote the input, and a scalar the final decode
// rejects, such as an invalid duration, is named by its key alone.
func decodeThroughTOML(raw json.RawMessage, target any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var value any
	if err := dec.Decode(&value); err != nil {
		return fmt.Errorf("decode JSON module input: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("decode JSON module input: unexpected data after the JSON value")
	}
	if value == nil {
		return nil
	}
	object, ok := value.(map[string]any)
	if !ok {
		return fmt.Errorf("JSON module input must be an object, got %s", jsonKind(value))
	}
	if jsonDepth(object) > maxJSONInputDepth {
		return fmt.Errorf("JSON module input nests deeper than %d levels", maxJSONInputDepth)
	}
	// The TOML encoder quotes a number it cannot convert, so name its key first.
	if path, ok := numberOutOfRange(object, ""); ok {
		return fmt.Errorf("encode JSON module input as TOML: %q holds a number out of range", path)
	}
	var buf bytes.Buffer
	enc := toml.NewEncoder(&buf)
	enc.Indent = ""
	if err := enc.Encode(object); err != nil {
		return fmt.Errorf("encode JSON module input as TOML: %w", err)
	}
	if _, err := toml.Decode(buf.String(), target); err != nil {
		// The decoder reports a rejected scalar as a ParseError that quotes it.
		var parseErr toml.ParseError
		if errors.As(err, &parseErr) {
			return fmt.Errorf("decode JSON module input through toml tags: invalid value for %q", parseErr.LastKey)
		}
		return fmt.Errorf("decode JSON module input through toml tags: %w", err)
	}
	return nil
}

// maxJSONInputDepth bounds how deeply JSON module input may nest before it is
// re-encoded as TOML. The deepest module config is a few tables deep, so 20
// leaves room while keeping a hostile request from costing TOML encode and
// decode work at every level.
const maxJSONInputDepth = 20

// jsonDepth returns how many objects and arrays deep value nests. A scalar
// is depth 0.
func jsonDepth(value any) int {
	deepest := 0
	switch v := value.(type) {
	case map[string]any:
		for _, child := range v {
			deepest = max(deepest, jsonDepth(child))
		}
	case []any:
		for _, child := range v {
			deepest = max(deepest, jsonDepth(child))
		}
	default:
		return 0
	}
	return deepest + 1
}

// numberOutOfRange returns the path of the first number, in key order, that
// fits neither an int64 nor a float64, the two forms the TOML encoder writes.
func numberOutOfRange(value any, path string) (string, bool) {
	switch v := value.(type) {
	case map[string]any:
		for _, key := range slices.Sorted(maps.Keys(v)) {
			child := key
			if path != "" {
				child = path + "." + key
			}
			if found, ok := numberOutOfRange(v[key], child); ok {
				return found, true
			}
		}
	case []any:
		for i, element := range v {
			if found, ok := numberOutOfRange(element, path+"["+strconv.Itoa(i)+"]"); ok {
				return found, true
			}
		}
	case json.Number:
		_, intErr := v.Int64()
		_, floatErr := v.Float64()
		return path, intErr != nil && floatErr != nil
	}
	return "", false
}

// jsonKind names a decoded JSON value's kind without echoing it, since module
// input can hold credentials.
func jsonKind(value any) string {
	switch value.(type) {
	case []any:
		return "an array"
	case string:
		return "a string"
	case bool:
		return "a boolean"
	default:
		return "a number"
	}
}

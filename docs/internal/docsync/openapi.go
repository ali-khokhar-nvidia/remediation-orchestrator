// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package docsync

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
)

const definitionsRef = "#/definitions/"

// CanonicalSpec rewrites a generated Swagger document so that it is the same
// on every machine. swag emits each model twice, as "_.Name" and as the
// package-qualified name, and which of the two a "$ref" points at differs
// between environments. The result names every definition by its type name
// alone, merges the twins and sorts every key. Two definitions that share a
// type name but differ are an error, because merging them would lose one.
func CanonicalSpec(data []byte) ([]byte, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var doc map[string]any
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("decode OpenAPI document: %w", err)
	}
	renameRefs(doc)

	if defs, ok := doc["definitions"].(map[string]any); ok {
		merged := make(map[string]any, len(defs))
		origin := make(map[string]string, len(defs))
		for name, def := range defs {
			short := typeName(name)
			if prev, dup := merged[short]; dup {
				if !reflect.DeepEqual(prev, def) {
					return nil, fmt.Errorf("definitions %q and %q share the type name %q but differ", origin[short], name, short)
				}
				continue
			}
			merged[short], origin[short] = def, name
		}
		doc["definitions"] = merged
	}

	var out bytes.Buffer
	enc := json.NewEncoder(&out)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(doc); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

// typeName is a definition name without its package qualifier.
func typeName(name string) string {
	if i := strings.LastIndex(name, "."); i >= 0 {
		return name[i+1:]
	}
	return name
}

// renameRefs rewrites every definition reference below v to the short name.
func renameRefs(v any) {
	switch node := v.(type) {
	case map[string]any:
		for key, child := range node {
			if ref, ok := child.(string); ok && key == "$ref" && strings.HasPrefix(ref, definitionsRef) {
				node[key] = definitionsRef + typeName(strings.TrimPrefix(ref, definitionsRef))
				continue
			}
			renameRefs(child)
		}
	case []any:
		for _, child := range node {
			renameRefs(child)
		}
	}
}

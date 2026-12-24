// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package patterns

import (
	"encoding/json"
	"reflect"
	"slices"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

func (m *Module) metadataStarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("A collection of metadata.", &Metadata{}),
	}
}

// Metadata provides a store for values that can be shared between code so that keys can be collision-proof.
type Metadata struct {
	values map[any]any
}

func NewMetadata() *Metadata {
	return &Metadata{
		values: make(map[any]any),
	}
}

func (m *Metadata) Value(key any) any {
	if m.values == nil {
		return nil
	}
	v, ok := m.values[key]
	if ok {
		return v
	}
	return nil
}

func (m *Metadata) Set(key, value any) {
	if m.values == nil {
		m.values = make(map[any]any)
	}
	m.values[key] = value
}

func (m *Metadata) Append(key any, values ...any) {
	if m.values == nil {
		m.values = make(map[any]any)
	}
	v, ok := m.values[key]
	if !ok {
		m.Set(key, values)
		return
	}
	switch vt := v.(type) {
	case []any:
		m.Set(key, append(vt, values...))
	default:
		rv := reflect.ValueOf(v)
		if rv.Kind() == reflect.Slice || rv.Kind() == reflect.Array {
			var els []any
			for i := 0; i < rv.Len(); i++ {
				els = append(els, rv.Index(i).Interface())
			}
			m.Set(key, append(els, values...))
			return
		}
		m.Set(key, append([]any{vt}, values...))
	}
}

func (m *Metadata) Clone() *Metadata {
	return NewMetadata().Merge(m)
}

func (m *Metadata) Merge(m2 *Metadata) *Metadata {
	if m == nil {
		return m2
	}
	if m.values == nil {
		m.values = make(map[any]any)
	}
	if m2 == nil || m2.values == nil {
		return m
	}
	//workflowcheck:ignore each key goes to its own place, so the order does not matter
	for key, value := range m2.values {
		if list, ok := value.([]any); ok {
			value = slices.Clip(list) // so that an Append to m copies the list, which m2 also has
		}
		m.values[key] = value
	}
	return m
}

func (m *Metadata) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"value": scriptrt.MakeStarFn("Retrive a metadata value by key.",
			[]scriptrt.Param{
				{Name: "key", Doc: "The key of the metadata item to retrieve."},
			},
			[]scriptrt.Return{
				{Name: "value", Doc: "the value of the metadata item."},
			},
			func(key string) (any, error) {
				return m.Value(key), nil
			}),
		"set": scriptrt.MakeStarFn("Set a metadata value by key.",
			[]scriptrt.Param{
				{Name: "key", Doc: "The key of the metadata item to set."},
				{Name: "value", Doc: "the value of the metadata item."},
			},
			[]scriptrt.Return{},
			func(key string, value any) error {
				m.Set(key, value)
				return nil
			}),
		"append": scriptrt.MakeStarFn("Append to a list of metadata values.",
			[]scriptrt.Param{
				{Name: "key", Doc: "The key of the metadata item to append to."},
				{Name: "value", Doc: "the value of the metadata item."},
			},
			[]scriptrt.Return{},
			func(key string, value any) error {
				m.Append(key, value)
				return nil
			}),
	}
}

type metadataEntry struct {
	Key   *scriptrt.DurableValue `json:"key"`
	Value *scriptrt.DurableValue `json:"value"`
}

func (m *Metadata) MarshalJSON() ([]byte, error) {
	if m == nil || m.values == nil {
		return json.Marshal([]metadataEntry{})
	}

	// Convert map[any]any to []metadataEntry
	entries := make([]metadataEntry, 0, len(m.values))
	for k, v := range m.values {
		entries = append(entries, metadataEntry{
			Key:   &scriptrt.DurableValue{Value: k},
			Value: &scriptrt.DurableValue{Value: v},
		})
	}

	return json.Marshal(entries)
}

func (m *Metadata) UnmarshalJSON(data []byte) error {
	// Unmarshal to []metadataEntry
	var entries []metadataEntry
	if err := json.Unmarshal(data, &entries); err != nil {
		return err
	}

	// Convert back to map[any]any
	m.values = make(map[any]any, len(entries))
	for _, entry := range entries {
		if entry.Key != nil && entry.Value != nil {
			m.values[entry.Key.Value] = entry.Value.Value
		}
	}

	return nil
}

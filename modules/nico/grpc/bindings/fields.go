// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package bindings

import (
	"fmt"
	"slices"
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/starvalue"
)

type messageField struct {
	scriptrt.StarValue
	catalog    *Catalog
	descriptor protoreflect.FieldDescriptor
	value      protoreflect.Value
	present    bool
}

func (f *messageField) StarType(rt *scriptrt.Runtime) (string, error) {
	return f.catalog.fieldType(rt, f.descriptor)
}

func (f *messageField) ToStarValue(rt *scriptrt.Runtime, name string) (starvalue.Value, error) {
	if !f.present {
		return starvalue.None, nil
	}
	return f.catalog.fieldValue(rt, name, f.descriptor, f.value)
}

func (f *messageField) MarshalJSON() ([]byte, error) {
	return nil, fmt.Errorf("serialize the containing protobuf message instead")
}

func (c *Catalog) fieldType(rt *scriptrt.Runtime, field protoreflect.FieldDescriptor) (string, error) {
	if field.IsMap() {
		keyType, err := c.fieldType(rt, field.MapKey())
		if err != nil {
			return "", err
		}
		valueType, err := c.fieldType(rt, field.MapValue())
		return "dict[" + keyType + ":" + valueType + "]", err
	}
	typeName := "int"
	if field.Message() != nil {
		var err error
		typeName, err = c.messageType(rt, field.Message())
		if err != nil {
			return "", err
		}
	} else {
		switch field.Kind() {
		case protoreflect.BoolKind:
			typeName = "bool"
		case protoreflect.StringKind:
			typeName = "string"
		case protoreflect.BytesKind:
			typeName = "bytes"
		case protoreflect.FloatKind, protoreflect.DoubleKind:
			typeName = "float"
		case protoreflect.EnumKind:
			typeName = "string | int"
		}
	}
	if field.IsList() {
		typeName = "list[" + typeName + "]"
	}
	return typeName, nil
}

// fieldValue keeps nested messages typed and traverses maps in sorted order
// so inspecting a message remains deterministic inside a workflow.
func (c *Catalog) fieldValue(rt *scriptrt.Runtime, name string, field protoreflect.FieldDescriptor, value protoreflect.Value) (starvalue.Value, error) {
	if field.IsList() {
		list := value.List()
		values := make([]starvalue.Value, 0, list.Len())
		for i := range list.Len() {
			item, err := c.scalarValue(rt, name, field, list.Get(i))
			if err != nil {
				return starvalue.None, err
			}
			values = append(values, item)
		}
		result := starvalue.NewList(values)
		result.Freeze()
		return result, nil
	}
	if field.IsMap() {
		mapping := value.Map()
		keys := make([]protoreflect.MapKey, 0, mapping.Len())
		mapping.Range(func(key protoreflect.MapKey, _ protoreflect.Value) bool {
			keys = append(keys, key)
			return true
		})
		slices.SortFunc(keys, func(a, b protoreflect.MapKey) int {
			return strings.Compare(fmt.Sprint(a.Interface()), fmt.Sprint(b.Interface()))
		})
		dict := starvalue.NewDict(len(keys))
		for _, key := range keys {
			starKey, err := c.scalarValue(rt, name, field.MapKey(), key.Value())
			if err != nil {
				return starvalue.None, err
			}
			starValue, err := c.scalarValue(rt, name, field.MapValue(), mapping.Get(key))
			if err != nil {
				return starvalue.None, err
			}
			if err := dict.SetKey(starKey, starValue); err != nil {
				return starvalue.None, err
			}
		}
		dict.Freeze()
		return dict, nil
	}
	return c.scalarValue(rt, name, field, value)
}

func (c *Catalog) scalarValue(rt *scriptrt.Runtime, name string, field protoreflect.FieldDescriptor, value protoreflect.Value) (starvalue.Value, error) {
	converted := value.Interface()
	switch field.Kind() {
	case protoreflect.MessageKind, protoreflect.GroupKind:
		converted = c.Wrap(value.Message().Interface())
	case protoreflect.BytesKind:
		converted = starvalue.Bytes(value.Bytes())
	case protoreflect.EnumKind:
		converted = int32(value.Enum())
		if enum := field.Enum().Values().ByNumber(value.Enum()); enum != nil {
			converted = string(enum.Name())
		}
	}
	return scriptrt.MakeStarValue("", converted).ToStarValue(rt, name)
}

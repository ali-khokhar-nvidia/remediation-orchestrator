// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package bindings

import (
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/starvalue"
)

func (c *Catalog) fieldType(field protoreflect.FieldDescriptor) string {
	if field.IsMap() {
		return "dict[" + c.fieldType(field.MapKey()) + ":" + c.fieldType(field.MapValue()) + "]"
	}
	fieldType := "int"
	switch field.Kind() {
	case protoreflect.MessageKind, protoreflect.GroupKind:
		fieldType = typeName(c.byName[field.Message().FullName()])
	case protoreflect.BoolKind:
		fieldType = "bool"
	case protoreflect.StringKind:
		fieldType = "string"
	case protoreflect.BytesKind:
		fieldType = "bytes"
	case protoreflect.FloatKind, protoreflect.DoubleKind:
		fieldType = "float"
	case protoreflect.EnumKind:
		fieldType = "string | int"
	}
	if field.IsList() {
		fieldType = "list[" + fieldType + "]"
	}
	return fieldType
}

// fieldValue keeps nested messages typed.
func (c *Catalog) fieldValue(field protoreflect.FieldDescriptor, value protoreflect.Value) any {
	if field.IsList() {
		list := value.List()
		values := make([]any, 0, list.Len())
		for i := range list.Len() {
			values = append(values, c.scalarValue(field, list.Get(i)))
		}
		return values
	}
	if field.IsMap() {
		values := make(map[any]any, value.Map().Len())
		value.Map().Range(func(key protoreflect.MapKey, item protoreflect.Value) bool {
			values[key.Interface()] = c.scalarValue(field.MapValue(), item)
			return true
		})
		return values
	}
	return c.scalarValue(field, value)
}

func (c *Catalog) scalarValue(field protoreflect.FieldDescriptor, value protoreflect.Value) any {
	switch field.Kind() {
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return c.Wrap(value.Message().Interface())
	case protoreflect.BytesKind:
		return starvalue.Bytes(value.Bytes())
	case protoreflect.EnumKind:
		if enum := field.Enum().Values().ByNumber(value.Enum()); enum != nil {
			return string(enum.Name())
		}
		return int32(value.Enum())
	}
	return value.Interface()
}

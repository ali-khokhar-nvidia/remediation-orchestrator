// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package bindings

import (
	"encoding/json"
	"fmt"
	"reflect"

	gen "github.com/dsx-ai-factory/remediation-orchestrator/modules/nico/grpc/gen"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type messageConstructor struct {
	catalog *Catalog
	spec    gen.MessageSpec
}

// Constructors uses the protobuf field binder to preserve omission and oneof presence.
func (c *Catalog) Constructors() scriptrt.StarDict {
	dict := make(scriptrt.StarDict, len(c.specs))
	for _, spec := range c.specs {
		dict[spec.Name] = &messageConstructor{catalog: c, spec: spec}
	}
	return dict
}

func (c *messageConstructor) StarType(_ *scriptrt.Runtime) (string, error) {
	return "function", nil
}

func (c *messageConstructor) ReflectType() reflect.Type {
	return nil
}

func (c *messageConstructor) Doc() string {
	return c.spec.Documentation + "\nAll fields are optional. None leaves a field unset; supply at most one alternative in each oneof."
}

func (c *messageConstructor) Params(rt *scriptrt.Runtime) ([]scriptrt.ArgType, error) {
	fields := c.spec.NewMessage().ProtoReflect().Descriptor().Fields()
	params := make([]scriptrt.ArgType, 0, fields.Len())
	for i := range fields.Len() {
		field := fields.Get(i)
		fieldType, err := c.catalog.fieldType(rt, field)
		if err != nil {
			return nil, err
		}
		params = append(params, scriptrt.ArgType{
			Name:        string(field.Name()),
			Type:        fieldType,
			Doc:         c.spec.FieldDocumentation[i],
			Optional:    true,
			Default:     starlark.None,
			ReflectType: reflect.TypeFor[starlark.Value](),
		})
	}
	return params, nil
}

func (c *messageConstructor) Returns(rt *scriptrt.Runtime) ([]scriptrt.ArgType, error) {
	typeName, err := c.catalog.messageType(rt, c.spec.NewMessage().ProtoReflect().Descriptor())
	if err != nil {
		return nil, err
	}
	return []scriptrt.ArgType{{Name: "message", Type: typeName, Doc: c.spec.Documentation}}, nil
}

// ToStarValue binds optional fields directly because ordinary Go zero-value
// defaults cannot distinguish omission from explicitly selecting a oneof field.
func (c *messageConstructor) ToStarValue(rt *scriptrt.Runtime, name string) (starlark.Value, error) {
	return scriptrt.MakeArgsFn(rt, name, func(args starlark.Tuple, kwargs []starlark.Tuple) (any, error) {
		message := c.spec.NewMessage()
		fields := message.ProtoReflect().Descriptor().Fields()
		values := make([]starlark.Value, fields.Len())
		unpack := make([]any, 0, fields.Len()*2)
		for i := range fields.Len() {
			values[i] = starlark.None
			unpack = append(unpack, string(fields.Get(i).Name())+"?", &values[i])
		}
		if err := starlark.UnpackArgs(name, args, kwargs, unpack...); err != nil {
			return nil, err
		}
		jsonFields := make(map[string]any, fields.Len())
		for i, value := range values {
			if value == starlark.None {
				continue
			}
			field := fields.Get(i)
			converted, err := messageFieldJSON(field, value)
			if err != nil {
				return nil, fmt.Errorf("%s: field %q: %w", name, field.Name(), err)
			}
			jsonFields[string(field.Name())] = converted
		}
		encoded, err := json.Marshal(jsonFields)
		if err != nil {
			return nil, fmt.Errorf("%s: encode fields: %w", name, err)
		}
		if err := decodeMessageFields(encoded, message); err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		return c.catalog.Wrap(message), nil
	}), nil
}

func (c *messageConstructor) MarshalJSON() ([]byte, error) {
	return nil, fmt.Errorf("message constructors cannot be serialized")
}

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package bindings

import (
	"encoding/json"
	"fmt"
	"reflect"

	gen "github.com/dsx-ai-factory/remediation-orchestrator/modules/nico/grpc/gen"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/starvalue"
)

// Constructors uses the protobuf field binder to preserve omission and oneof presence.
func (c *Catalog) Constructors() scriptrt.StarDict {
	dict := make(scriptrt.StarDict, len(c.specs))
	for _, spec := range c.specs {
		dict[spec.Name] = c.constructor(spec)
	}
	return dict
}

// constructor binds optional fields directly because ordinary Go zero-value
// defaults cannot distinguish omission from explicitly selecting a oneof field.
func (c *Catalog) constructor(spec gen.MessageSpec) scriptrt.StarFn {
	fields := spec.NewMessage().ProtoReflect().Descriptor().Fields()
	params := make([]scriptrt.ArgType, 0, fields.Len())
	for i := range fields.Len() {
		params = append(params, scriptrt.ArgType{
			Name:        string(fields.Get(i).Name()),
			Type:        c.fieldType(fields.Get(i)),
			Doc:         spec.FieldDocumentation[i],
			Optional:    true,
			Default:     starvalue.None,
			ReflectType: reflect.TypeFor[starvalue.Value](),
		})
	}
	name := typeName(spec)
	return scriptrt.MakeArgsStarFn(
		spec.Documentation+"\nAll fields are optional. None leaves a field unset; supply at most one alternative in each oneof.",
		params,
		[]scriptrt.ArgType{{Name: "message", Type: name, Doc: spec.Documentation}},
		func(args starvalue.Tuple, kwargs []starvalue.Tuple) (any, error) {
			message := spec.NewMessage()
			values := make([]starvalue.Value, fields.Len())
			unpack := make([]any, 0, fields.Len()*2)
			for i := range fields.Len() {
				values[i] = starvalue.None
				unpack = append(unpack, string(fields.Get(i).Name())+"?", &values[i])
			}
			if err := starvalue.UnpackArgs(name, args, kwargs, unpack...); err != nil {
				return nil, err
			}
			jsonFields := make(map[string]any, fields.Len())
			for i, value := range values {
				if value == starvalue.None {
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
			return c.Wrap(message), nil
		},
	)
}

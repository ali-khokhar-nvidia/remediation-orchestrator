// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package bindings

import (
	"fmt"
	"reflect"
	"slices"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico/rest/gen"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type constructor struct {
	catalog *Catalog
	name    string
}

// Constructors lets scripts build schema-checked objects while preserving the
// difference between omitted fields and explicit nulls.
func (c *Catalog) Constructors() scriptrt.StarDict {
	constructors := make(scriptrt.StarDict, len(gen.Names()))
	for _, name := range gen.Names() {
		constructors[name] = &constructor{catalog: c, name: name}
	}

	return constructors
}

func (c *constructor) StarType(_ *scriptrt.Runtime) (string, error) { return "function", nil }

func (c *constructor) ReflectType() reflect.Type { return nil }

func (c *constructor) Doc() string {
	return c.catalog.Schemas[c.name].Description + "\nOmitted optional fields are absent from JSON; explicit None sends null when the schema allows it."
}

func (c *constructor) Params(_ *scriptrt.Runtime) ([]scriptrt.ArgType, error) {
	s := c.catalog.Schemas[c.name]
	fields := c.catalog.fields(s)
	required := c.catalog.required(s)
	params := make([]scriptrt.ArgType, 0, len(fields))
	names := c.parameterNames()

	for _, name := range names {
		field := fields[name]
		params = append(params, scriptrt.ArgType{
			Name:        name,
			Type:        c.catalog.typeName(field),
			Doc:         field.Description,
			Optional:    !slices.Contains(required, name),
			Default:     starlark.None,
			ReflectType: reflect.TypeFor[starlark.Value](),
		})
	}

	return params, nil
}

func (c *constructor) Returns(_ *scriptrt.Runtime) ([]scriptrt.ArgType, error) {
	return []scriptrt.ArgType{{Name: "value", Type: "nico.rest." + c.name, Doc: c.catalog.Schemas[c.name].Description}}, nil
}

func (c *constructor) MarshalJSON() ([]byte, error) {
	return nil, fmt.Errorf("REST constructors cannot be serialized")
}

func (c *constructor) ToStarValue(rt *scriptrt.Runtime, name string) (starlark.Value, error) {
	return scriptrt.MakeArgsFn(rt, name, func(args starlark.Tuple, kwargs []starlark.Tuple) (any, error) {
		s := c.catalog.Schemas[c.name]
		required := c.catalog.required(s)
		names := c.parameterNames()

		values := make([]starlark.Value, len(names))
		unpack := make([]any, 0, len(names)*2)
		for i, key := range names {
			param := key
			if !slices.Contains(required, key) {
				param += "?"
			}
			unpack = append(unpack, param, &values[i])
		}
		if err := starlark.UnpackArgs(name, args, kwargs, unpack...); err != nil {
			return nil, err
		}

		data := map[string]any{}
		for i, key := range names {
			if values[i] == nil {
				continue
			}
			v, err := inputJSON(values[i])
			if err != nil {
				return nil, fmt.Errorf("%s.%s: %w", name, key, err)
			}
			data[key] = v
		}

		// Validate the complete object so each alternative keeps its own field constraints.
		if err := c.catalog.validate(s, data); err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}

		return c.catalog.Wrap(c.name, data), nil
	}), nil
}

// Required fields precede optional fields for Starlark's argument binder.
func (c *constructor) parameterNames() []string {
	schema := c.catalog.Schemas[c.name]
	names := workflow.DeterministicKeys(c.catalog.fields(schema))
	required := c.catalog.required(schema)

	slices.SortStableFunc(names, func(a, b string) int {
		aRequired := slices.Contains(required, a)
		bRequired := slices.Contains(required, b)
		if aRequired == bRequired {
			return 0
		}
		if aRequired {
			return -1
		}
		return 1
	})

	return names
}

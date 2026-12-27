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
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/starvalue"
)

// Constructors lets scripts build schema-checked objects while preserving the
// difference between omitted fields and explicit nulls.
func (c *Catalog) Constructors() scriptrt.StarDict {
	constructors := make(scriptrt.StarDict, len(gen.Names()))
	for _, name := range gen.Names() {
		constructors[name] = c.constructor(name)
	}

	return constructors
}

func (c *Catalog) constructor(record string) scriptrt.StarFn {
	s := c.Schemas[record]
	name := "nico.rest." + record
	fields := c.fields(s)
	required := c.required(s)
	names := parameterNames(fields, required)

	params := make([]scriptrt.ArgType, 0, len(fields))
	for _, name := range names {
		field := fields[name]
		params = append(params, scriptrt.ArgType{
			Name:        name,
			Type:        c.typeName(field),
			Doc:         field.Description,
			Optional:    !slices.Contains(required, name),
			Default:     starvalue.None,
			ReflectType: reflect.TypeFor[starvalue.Value](),
		})
	}

	return scriptrt.MakeArgsStarFn(
		s.Description+"\nOmitted optional fields are absent from JSON; explicit None sends null when the schema allows it.",
		params,
		[]scriptrt.ArgType{{Name: "value", Type: name, Doc: s.Description}},
		func(args starvalue.Tuple, kwargs []starvalue.Tuple) (any, error) {
			values := make([]starvalue.Value, len(names))
			unpack := make([]any, 0, len(names)*2)
			for i, key := range names {
				param := key
				if !slices.Contains(required, key) {
					param += "?"
				}
				unpack = append(unpack, param, &values[i])
			}
			if err := starvalue.UnpackArgs(name, args, kwargs, unpack...); err != nil {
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
			if err := c.validate(s, data); err != nil {
				return nil, fmt.Errorf("%s: %w", name, err)
			}

			return c.Wrap(record, data), nil
		},
	)
}

// Required fields precede optional fields for Starlark's argument binder.
func parameterNames(fields map[string]*Schema, required []string) []string {
	names := workflow.DeterministicKeys(fields)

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

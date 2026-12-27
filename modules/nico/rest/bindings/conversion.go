// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package bindings

import (
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"slices"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico/rest/gen"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/starvalue"
)

// fieldValue types the objects in v, a decoded JSON value, by the schema.
func (c *Catalog) fieldValue(s *Schema, v any) (any, error) {
	if v == nil {
		return nil, nil
	}

	if s != nil && s.Ref != "" {
		if gen.HasType(s.Ref) {
			values, ok := v.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("nico.rest.%s: expected an object in response", s.Ref)
			}
			return c.Wrap(s.Ref, values), nil
		}
		return c.fieldValue(c.Schemas[s.Ref], v)
	}

	if s != nil {
		for _, a := range append(slices.Clone(s.OneOf), s.AnyOf...) {
			if c.validate(a, v) == nil {
				return c.fieldValue(a, v)
			}
		}
	}
	switch v := v.(type) {
	case []any:
		values := make([]any, len(v))
		var itemSchema *Schema
		if s != nil {
			itemSchema = s.Items
		}

		for i, item := range v {
			converted, err := c.fieldValue(itemSchema, item)
			if err != nil {
				return nil, err
			}
			values[i] = converted
		}

		return values, nil
	case map[string]any:
		values := make(map[string]any, len(v))
		var valueSchema *Schema
		if s != nil {
			valueSchema = s.Additional
		}

		for _, key := range workflow.DeterministicKeys(v) {
			converted, err := c.fieldValue(valueSchema, v[key])
			if err != nil {
				return nil, err
			}
			values[key] = converted
		}

		return values, nil
	case json.Number:
		// The JSON decoder uses Number so 64-bit IDs and counters retain precision.
		if n, ok := new(big.Int).SetString(string(v), 10); ok {
			return n, nil
		}

		return v.Float64()
	default:
		return v, nil
	}
}

func inputJSON(v starvalue.Value) (any, error) {
	switch v := v.(type) {
	case starvalue.NoneType:
		return nil, nil
	case starvalue.String:
		return string(v), nil
	case starvalue.Bool:
		return bool(v), nil
	case starvalue.Int:
		return json.Number(v.String()), nil
	case starvalue.Float:
		if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
			return nil, fmt.Errorf("JSON numbers must be finite")
		}
		return float64(v), nil
	case *starvalue.Dict:
		values := map[string]any{}
		for _, item := range v.Items() {
			key, ok := starvalue.AsString(item[0])
			if !ok {
				return nil, fmt.Errorf("JSON object keys must be strings")
			}
			value, err := inputJSON(item[1])
			if err != nil {
				return nil, err
			}
			values[key] = value
		}

		return values, nil
	case starvalue.Iterable:
		values := []any{}
		iter := v.Iterate()
		defer iter.Done()
		var item starvalue.Value
		for iter.Next(&item) {
			value, err := inputJSON(item)
			if err != nil {
				return nil, err
			}
			values = append(values, value)
		}

		return values, nil
	default:
		converted, err := scriptrt.FromStarValue(v)
		if err != nil {
			return nil, err
		}

		if r, ok := converted.(Record); ok {
			return r.RESTFields(), nil
		}

		return nil, fmt.Errorf("expected a JSON value or nico.rest object, got %s", v.Type())
	}
}

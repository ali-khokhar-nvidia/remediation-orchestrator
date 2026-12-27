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

func (c *Catalog) starValue(rt *scriptrt.Runtime, name string, s *Schema, v any) (starvalue.Value, error) {
	if v == nil {
		return starvalue.None, nil
	}

	if s != nil && s.Ref != "" {
		if gen.HasType(s.Ref) {
			values, ok := v.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("nico.rest.%s: expected an object in response", s.Ref)
			}
			return scriptrt.MakeStarValue("", c.Wrap(s.Ref, values)).ToStarValue(rt, name)
		}
		return c.starValue(rt, name, c.Schemas[s.Ref], v)
	}

	if s != nil {
		for _, a := range append(slices.Clone(s.OneOf), s.AnyOf...) {
			if c.validate(a, v) == nil {
				return c.starValue(rt, name, a, v)
			}
		}
	}
	switch v := v.(type) {
	case []any:
		values := make([]starvalue.Value, len(v))
		var itemSchema *Schema
		if s != nil {
			itemSchema = s.Items
		}

		for i, item := range v {
			converted, err := c.starValue(rt, name, itemSchema, item)
			if err != nil {
				return nil, err
			}
			values[i] = converted
		}

		result := starvalue.NewList(values)

		result.Freeze()
		return result, nil
	case map[string]any:
		result := starvalue.NewDict(len(v))
		var valueSchema *Schema
		if s != nil {
			valueSchema = s.Additional
		}

		for _, key := range workflow.DeterministicKeys(v) {
			converted, err := c.starValue(rt, name, valueSchema, v[key])
			if err != nil {
				return nil, err
			}
			if err = result.SetKey(starvalue.String(key), converted); err != nil {
				return nil, err
			}
		}

		result.Freeze()
		return result, nil
	case json.Number:
		// The JSON decoder uses Number so 64-bit IDs and counters retain precision.
		if n, ok := new(big.Int).SetString(string(v), 10); ok {
			return starvalue.MakeBigInt(n), nil
		}

		f, err := v.Float64()
		return starvalue.Float(f), err
	default:
		return scriptrt.MakeStarValue("", v).ToStarValue(rt, name)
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

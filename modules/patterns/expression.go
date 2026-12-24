// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package patterns

import (
	"encoding/json"
	"errors"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

func (m *Module) expressionAttrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"halt": scriptrt.MakeStarValue("A value compelling patterns to halt iterating through cases.", Halt{}),
	}
}

func (m *Module) expressionStarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("A value that preceeded the current expression, resulting in the need for it to be computed.", &Precursor{}),
		scriptrt.MakeStarType("A value indicating that a pattern can stop iterating.", Halt{}),
	}
}

type Expression interface {
	Value(ctx workflow.Context, choice *Precursor) (any, error)
}

type ExpressionFunc func(ctx workflow.Context, choice *Precursor) (any, error)

func (fn ExpressionFunc) Value(ctx workflow.Context, choice *Precursor) (any, error) {
	return fn(ctx, choice)
}

type Constant struct {
	value any
}

func (ev *Constant) Value(ctx workflow.Context, choice *Precursor) (any, error) {
	return ev.value, nil
}

func NewConstant(value any) *Constant {
	return &Constant{
		value: value,
	}
}

// SafeExpressionValue gets the value of an expression, even if the expression is nil.
//
// It is the one place that passes p down in the context, so that a pattern called by the
// expression finds its metadata and other info. Without p, the context keeps the one it has.
// This lets us avoid having to manually propagate the precursor in Starlark, which would be
// unwieldy and error prone.
// Other alternatives:
//   - use fluent style in the script, e.g.,
//     { "value": lambda d: d.sequence(...) }. This
//     can pretty easily break scoping and gets kinda
//     confusing.
//   - always pass in the precursor as optional, e.g.,
//     { "value": lambda d: patterns.sequence(..., precursor=d)}.
//     Again, feels pretty brittle.
func SafeExpressionValue(ctx workflow.Context, e Expression, p *Precursor) (any, error) {
	if e == nil {
		return nil, nil
	}
	if p != nil {
		ctx = workflow.WithValue(ctx, precursorKey{}, p)
	}
	v, err := e.Value(ctx, p)
	if err != nil {
		return nil, err
	}
	return v, nil
}

type Conditional struct {
	When Expression
	Then Expression
}

func scriptExpression(value scriptrt.FuncOrValue) Expression {
	if fn, ok := value.(scriptrt.Function); ok {
		return ExpressionFunc(func(ctx workflow.Context, precursor *Precursor) (any, error) {
			return callFunction(ctx, fn, precursor)
		})
	}
	if value == nil {
		return nil
	}
	return NewConstant(value)
}

// callFunction calls a script's function and converts its result like the values that a script passes.
func callFunction(ctx workflow.Context, fn scriptrt.Function, arg any) (any, error) {
	result, err := fn(ctx, arg)
	if err != nil {
		return nil, err
	}
	return scriptrt.FromStarValue(result)
}

func scriptConditionals(cases scriptrt.Dict) []*Conditional {
	conditionals := make([]*Conditional, len(cases))
	for i, c := range cases {
		conditionals[i] = &Conditional{When: scriptExpression(c.Key), Then: scriptExpression(c.Value)}
	}
	return conditionals
}

func scenarioOrParent(ctx workflow.Context, s string) (string, error) {
	if s != "" {
		return s, nil
	}
	// look to see if we're nested in another expression.
	// If we are, then we'll find the most recent precursor
	// in the context. We'll use that to populate
	// metadata so that it flows from the parent.
	if decision := precursorOf(ctx); decision != nil {
		// carry forward scenario name if empty
		return decision.Scenario, nil
	}
	return "", errors.New("a non-empty scenario title must be specified")
}

func MatchConditionals(ctx workflow.Context, conditionals []*Conditional, value any, precursor *Precursor) (*Conditional, error) {
	for _, conditional := range conditionals {
		p := *precursor
		// since we don't yet know if the conditional will be chosen,
		// provide a copy of metadata to it.
		// if we select this conditional, then we'll merge any metadata changes
		// back in.
		p.Metadata = precursor.Metadata.Clone()
		antecedent, err := SafeExpressionValue(ctx, conditional.When, &p)
		if err != nil {
			return nil, err
		}

		v := value
		if expr, ok := v.(Expression); ok {
			p.Value = antecedent

			v, err = SafeExpressionValue(ctx, expr, &p)
			if err != nil {
				return nil, err
			}
		}
		if v == antecedent {
			// merge in any changes that were done above
			precursor.Metadata.Merge(p.Metadata)
			precursor.Value = antecedent
			return conditional, nil
		}
	}
	return nil, nil
}

type Halt struct{}

func (b Halt) Attrs() scriptrt.StarDict {
	return nil
}

type Precursor struct {
	Scenario string
	ID       string
	Value    any
	Metadata *Metadata
}

func (d *Precursor) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"scenario": scriptrt.MakeStarValue("The scenario under which the choice was made.", d.Scenario),
		"id":       scriptrt.MakeStarValue("The identifer for the scenario.", d.ID),
		"value":    scriptrt.MakeStarValue("The chosen value.", d.Value),
		"metadata": scriptrt.MakeStarValue("Metadata about the selection process.", d.Metadata),
	}
}

func (d *Precursor) MarshalJSON() ([]byte, error) {
	type precursorJSON struct {
		Scenario string                 `json:"scenario"`
		ID       string                 `json:"id"`
		Value    *scriptrt.DurableValue `json:"value"`
		Metadata *Metadata              `json:"metadata"`
	}

	return json.Marshal(precursorJSON{
		Scenario: d.Scenario,
		ID:       d.ID,
		Value:    &scriptrt.DurableValue{Value: d.Value},
		Metadata: d.Metadata,
	})
}

func (d *Precursor) UnmarshalJSON(data []byte) error {
	type precursorJSON struct {
		Scenario string                 `json:"scenario"`
		ID       string                 `json:"id"`
		Value    *scriptrt.DurableValue `json:"value"`
		Metadata *Metadata              `json:"metadata"`
	}

	var p precursorJSON
	if err := json.Unmarshal(data, &p); err != nil {
		return err
	}

	d.Scenario = p.Scenario
	d.ID = p.ID
	if p.Value != nil {
		d.Value = p.Value.Value
	}
	d.Metadata = p.Metadata

	return nil
}

type precursorKey struct{}

// precursorOf returns the precursor of the function that makes the call, or nil outside a pattern.
func precursorOf(ctx workflow.Context) *Precursor {
	precursor, _ := ctx.Value(precursorKey{}).(*Precursor)
	return precursor
}

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package patterns

import (
	"fmt"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

func (m *Module) sequenceAttrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"sequence": scriptrt.MakeStarFn(
			`Use a state-machine like architecture to drive behavior. Each step provides the next step in the sequence or a value to return. The key values of the provided dict specifies the set of steps in the sequence. Each dict value defines a handler that may do some work, but returns the next step to execute. If the returned value is not in the dict, then the value is returned from the sequence() call.
			
			patterns.sequence("state machine example", {
				"start": "state1",
				"state1": lambda p: state1_handler(p),
				"state2": "state1",
				"state3": patterns.halt,
			}, start="start", strict=True)`,
			[]scriptrt.Param{
				{Name: "scenario", Doc: "A title for the scenario. This is used to disambiguate and identify scenarios in a script."},
				{Name: "cases", Doc: "A mapping of states that make up the sequence. Each value is either a value that is a key in the map, a function that will compute a key or value that will be returned."},
				{Name: "id", Doc: "An identifier for the pattern. May be used by downstream consumers to differentiate scenarios.", Optional: true, Default: ""},
				{Name: "start", Doc: "The starting step. None by default.", Optional: true, Default: nil},
				{Name: "strict", Doc: "If true, fail for unknown values.", Optional: true, Default: false},
			},
			[]scriptrt.Return{
				{Name: "value", Doc: "The final value."},
			},
			func(ctx workflow.Context, scenario string, cases scriptrt.Dict, id string, start scriptrt.FuncOrValue, strict bool) (any, error) {
				scenario, err := scenarioOrParent(ctx, scenario)
				if err != nil {
					return nil, err
				}

				return Sequence(ctx, scriptConditionals(cases), scriptExpression(start), &Options{Scenario: scenario, Strict: strict, ID: id}).Value(ctx, precursorOf(ctx))
			}),
	}
}

func Sequence(ctx workflow.Context, conditionals []*Conditional, start Expression, options *Options) Expression {
	strict := options.isStrict()
	id := options.id()
	scenario := options.Scenario

	return ExpressionFunc(func(ctx workflow.Context, precursor *Precursor) (any, error) {
		// set up metadata.
		var metadata *Metadata
		if precursor != nil {
			metadata = precursor.Metadata.Clone()
		} else {
			metadata = &Metadata{}
		}

		// step is the current step in the sequence. It begins at start.
		step, err := SafeExpressionValue(ctx, start, precursor)
		if err != nil {
			return nil, err
		}

		for {
			p := &Precursor{
				Scenario: scenario,
				ID:       id,
				Value:    step,
				Metadata: metadata,
			}
			c, err := MatchConditionals(ctx, conditionals, step, p)
			if err != nil {
				return nil, err
			}
			if c == nil {
				if strict {
					return nil, fmt.Errorf("%v is not a valid case", step)
				}
				// if we get a step key not in the conditionals list, then we return it.
				return step, nil
			}
			if c.Then == nil {
				step = nil
				continue
			}
			consequent, err := SafeExpressionValue(ctx, c.Then, p)
			if err != nil {
				return nil, err
			}
			if _, ok := consequent.(Halt); ok {
				// we got a Break signal back, so we should stop and return the last step.
				return step, nil
			}
			// continue on, using the consequent value as the new step.
			step = consequent
		}
	})
}

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
)

type groupsModule struct{}

func (groupsModule) Doc() string { return "Reads its configuration." }

func (groupsModule) Bindings() StarDict {
	read := func(ctx workflow.Context) (string, error) {
		if ctx == nil {
			return "not recorded", nil
		}
		var value string
		err := workflow.SideEffect(ctx, func(workflow.Context) any { return "recorded" }).Get(&value)
		return value, err
	}
	out := []Return{{Name: "value", Doc: "The value."}}
	return StarDict{
		"both":   MakeStarFn("Works everywhere.", nil, out, read, AllowOutsideWorkflow()),
		"strict": MakeStarFn("Needs a workflow.", nil, out, read),
	}
}

func TestAllowOutsideWorkflow(t *testing.T) {
	newRuntime := func() *Runtime {
		rt := NewRuntime(slogt.New(t))
		if err := rt.LoadModules(NewModules(WithModule("groups", groupsModule{}))); err != nil {
			t.Fatal(err)
		}
		return rt
	}
	// The refusal is a mistake in the script, so use_result doesn't turn it into a result.
	for _, call := range []string{`groups.strict()`, `groups.strict(maestro = {"use_result": True})`} {
		_, err := newRuntime().LoadScript(&Script{Name: "strict.star", Contents: call + "\n"})
		if err == nil || !strings.Contains(err.Error(), "from outside temporal workflow") {
			t.Errorf("%s without the option: got %v", call, err)
		}
	}

	// Like in production, the script loads inside the workflow. It still gets no context there.
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) (string, error) {
		s, loadErr := newRuntime().LoadScript(&Script{Name: "both.star", Contents: `
LOADED = groups.both()
def main():
    return LOADED + ", " + groups.both()
`}, WithWorkflowContext(ctx))
		if loadErr != nil {
			return "", loadErr
		}
		handle, callErr := s.Execute(s.globals["main"], &Args{}, WithTemporalThreadModifier(ctx))
		if callErr != nil {
			return "", callErr
		}
		var value string
		callErr = handle.Get(&value)
		return value, callErr
	})
	var got string
	if err := env.GetWorkflowResult(&got); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got, "not recorded, recorded") {
		t.Errorf("got %s", got)
	}
}

func TestAllowOutsideWorkflowRejectsWrongUse(t *testing.T) {
	param := []Param{{Name: "value", Doc: "Value."}}
	for _, tc := range []struct {
		name   string
		params []Param
		fn     any
		want   string
	}{
		{"no workflow", nil, func() error { return nil }, "lists workflow.Context"},
		{"only while loading", nil, func(workflow.Context, *Declarer) error { return nil }, "no *Declarer"},
		{"takes a function", param, func(workflow.Context, Function) error { return nil }, "without AllowOutsideWorkflow"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fn := MakeStarFn("Wrong use.", tc.params, nil, tc.fn, AllowOutsideWorkflow())
			if _, err := fn.ToStarValue(NewRuntime(slogt.New(t)), "example.check"); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("got %v, want %q", err, tc.want)
			}
		})
	}
}

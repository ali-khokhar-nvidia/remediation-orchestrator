// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
)

func makeArgTypesFromList(t *testing.T, rt *Runtime, argTypes []string) (*ArgTypes, error) {
	at := &ArgTypes{
		Args:                make(map[string]ArgType),
		PositionalArgsOrder: []string{},
	}

	for i := 0; i < len(argTypes); i += 2 {
		if err := at.AddArgType(rt, argTypes[i], argTypes[i+1], "", false, true, i/2); err != nil {
			return nil, err
		}
	}

	return at, nil
}

type validStarArgType struct {
	Something string
}

func (v *validStarArgType) Attrs() StarDict {
	return StarDict{
		"something": MakeStarValue("The something.", v.Something),
		"other":     MakeStarValue("Some other value.", "some_other_value"),
	}
}

func TestArgTypes_Validate(t *testing.T) {
	rt := NewRuntime(slogt.New(t))
	rt.registerStarType("scriptrt", MakeStarType("A valid starlark arg type.", &validStarArgType{}))
	rt.indexStarTypes()

	testCases := []struct {
		name     string
		argTypes []string
		args     map[string]any
		jsonArgs string
		wantErr  bool
	}{
		{
			name:     "empty args",
			argTypes: []string{},
			args:     map[string]any{},
		},
		{
			name:     "empty json args",
			argTypes: []string{},
			jsonArgs: `{}`,
		},
		{
			name:     "valid args",
			argTypes: []string{"arg1", "string", "arg2", "int", "arg3", "list[string]", "arg4", "dict[string:string]"},
			args:     map[string]any{"arg1": "one", "arg2": 1, "arg3": []string{"one", "two"}, "arg4": map[string]string{"key1": "value1", "key2": "value2"}},
		},
		{
			name:     "valid json args",
			argTypes: []string{"arg1", "string", "arg2", "int", "arg3", "list[string]", "arg4", "dict[string:string]"},
			jsonArgs: `{"arg1": "one", "arg2": 1, "arg3": ["one", "two"], "arg4": {"key1": "value1", "key2": "value2"}}`,
		},
		{
			name:     "nested types",
			argTypes: []string{"arg1", "list[dict[string:any]]", "arg2", "dict[string:list[int]]"},
			jsonArgs: `{"arg1": [{"key": "value"}], "arg2": {"key": [1, 2]}}`,
		},
		{
			name:     "invalid dict value type",
			argTypes: []string{"arg1", "dict[string:string]"},
			args:     map[string]any{"arg1": map[string]any{"key1": time.Now()}},
			wantErr:  true,
		},
		{
			name:     "mismatched types",
			argTypes: []string{"arg1", "string", "arg2", "int"},
			args:     map[string]any{"arg1": 1, "arg2": "one"},
			wantErr:  true,
		},
		{
			name:     "mismatched json types",
			argTypes: []string{"arg1", "string", "arg2", "int"},
			jsonArgs: `{"arg1": 1, "arg2": "one"}`,
			wantErr:  true,
		},
		{
			name:     "matching types but missing args",
			argTypes: []string{"arg1", "string", "arg2", "int", "arg3", "bool"},
			args:     map[string]any{"arg1": "one", "arg2": 1},
			wantErr:  true,
		},
		{
			name:     "matching types but missing json args",
			argTypes: []string{"arg1", "string", "arg2", "int", "arg3", "bool"},
			jsonArgs: `{"arg1": "one", "arg2": 1}`,
			wantErr:  true,
		},
		{
			name:     "valid struct arg",
			argTypes: []string{"someStruct", "scriptrt.ValidStarArgType"},
			args:     map[string]any{"someStruct": &validStarArgType{Something: "hello"}},
		},
		{
			name:     "valid struct json arg",
			argTypes: []string{"someStruct", "scriptrt.ValidStarArgType"},
			jsonArgs: `{"someStruct": {"something": "hello"}}`,
		},
		{
			name:     "null json args",
			argTypes: []string{"arg1", "string", "arg2", "int", "arg3", "list[string]", "arg4", "any"},
			jsonArgs: `{"arg1": null, "arg2": null, "arg3": null, "arg4": null}`,
		},
		{
			name:     "null struct json arg",
			argTypes: []string{"someStruct", "scriptrt.ValidStarArgType"},
			jsonArgs: `{"someStruct": null}`,
			wantErr:  true,
		},
		{
			name:     "null time json arg",
			argTypes: []string{"arg1", "time"},
			jsonArgs: `{"arg1": null}`,
			wantErr:  true,
		},
		{
			name:     "null dict json arg",
			argTypes: []string{"arg1", "dict[string:string]"},
			jsonArgs: `{"arg1": null}`,
			wantErr:  true,
		},
		{
			name:     "null in a typed list",
			argTypes: []string{"arg1", "list[string]"},
			jsonArgs: `{"arg1": ["a", null]}`,
			wantErr:  true,
		},
		{
			name:     "null in a list of any",
			argTypes: []string{"arg1", "list[any]"},
			jsonArgs: `{"arg1": ["a", null]}`,
		},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			at, err := makeArgTypesFromList(t, rt, tt.argTypes)
			if err != nil {
				t.Fatal(err)
			}

			var args map[string]any
			if tt.jsonArgs == "" {
				args = tt.args
			} else {
				err = json.Unmarshal([]byte(tt.jsonArgs), &args)
				if err != nil {
					t.Fatal(err)
				}
			}

			err = at.Validate(rt, args)
			gotErr := err != nil

			if gotErr != tt.wantErr {
				var want error
				if tt.wantErr {
					want = fmt.Errorf("error")
				}
				t.Errorf("got err = %v, want %v", err, want)
			}
		})
	}
}

func TestArgs_ToStarlarkTupleNestedTypes(t *testing.T) {
	rt := NewRuntime(slogt.New(t))
	at, err := makeArgTypesFromList(t, rt, []string{"rows", "list[dict[string:any]]", "groups", "dict[string:list[int]]"})
	if err != nil {
		t.Fatal(err)
	}
	args, err := at.NewArgsFromMap(rt, map[string]any{
		"rows":   []any{map[string]any{"key": "value"}},
		"groups": map[string]any{"key": []any{1, 2}},
	})
	if err != nil {
		t.Fatal(err)
	}
	values, _, err := args.ToStarlarkTuple(rt)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := values.String(), `([{"key": "value"}], {"key": [1, 2]})`; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}

func TestArgs_ToStarlarkTupleNullArgs(t *testing.T) {
	rt := NewRuntime(slogt.New(t))
	at, err := makeArgTypesFromList(t, rt, []string{"names", "list[string]", "label", "string", "count", "int", "flag", "bool", "value", "any"})
	if err != nil {
		t.Fatal(err)
	}
	var raw map[string]any
	if err = json.Unmarshal([]byte(`{"names": null, "label": null, "count": null, "flag": null, "value": null}`), &raw); err != nil {
		t.Fatal(err)
	}
	args, err := at.NewArgsFromMap(rt, raw)
	if err != nil {
		t.Fatal(err)
	}
	values, _, err := args.ToStarlarkTuple(rt)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := values.String(), `([], "", 0, False, None)`; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}

// TestArgs_AddKwargFollowsDeclaredSlot pins that an added argument reaches the function
// whether its docstring declares it under Args or Kwargs, as on_failure handlers do with error.
func TestArgs_AddKwargFollowsDeclaredSlot(t *testing.T) {
	rt := NewRuntime(slogt.New(t))
	at, err := makeArgTypesFromList(t, rt, []string{"node", "string", "errors", "list[string]"})
	if err != nil {
		t.Fatal(err)
	}
	if err = at.AddArgType(rt, "error", "string", "", true, false, 0); err != nil {
		t.Fatal(err)
	}
	args := &Args{Positional: map[string]any{"node": "n1"}, Types: *at}
	args.AddKwarg("errors", []string{"boom"})
	args.AddKwarg("error", "boom")
	values, kwargs, err := args.ToStarlarkTuple(rt)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := fmt.Sprintf("%s %v", values, kwargs), `("n1", ["boom"]) [("error", "boom")]`; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}

func TestArgs_MarshalJSON(t *testing.T) {
	rt := NewRuntime(slogt.New(t))
	rt.registerStarType("scriptrt", MakeStarType("A valid starlark arg type.", &validStarArgType{}))
	rt.indexStarTypes()

	testCases := []struct {
		name string
		args *Args
		want string
	}{
		{
			name: "basic args",
			args: &Args{
				Positional: map[string]any{
					"string_arg": "string_value",
					"int_arg":    1,
					"float_arg":  1.5,
					"bool_arg":   true,
					"list_arg":   []string{"one", "two"},
					"map_arg":    map[string]string{"key1": "value1", "key2": "value2"},
				},
			},
			want: `{"arg_types":{"args":null,"positional_args_order":null},"keyword":{},"positional":{"bool_arg":true,"float_arg":1.5,"int_arg":1,"list_arg":["one","two"],"map_arg":{"key1":"value1","key2":"value2"},"string_arg":"string_value"}}`,
		},
		{
			name: "star args",
			args: &Args{
				Positional: map[string]any{
					"star_arg": &validStarArgType{
						Something: "string_value",
					},
					"list_star_arg": []*validStarArgType{
						{
							Something: "string_value",
						},
						{
							Something: "string_value",
						},
					},
					"map_star_arg": map[string]*validStarArgType{
						"star1": {
							Something: "string_value",
						},
						"star2": {
							Something: "string_value",
						},
					},
				},
			},
			want: `{"arg_types":{"args":null,"positional_args_order":null},"keyword":{},"positional":{"list_star_arg":[{"other":"some_other_value","something":"string_value"},{"other":"some_other_value","something":"string_value"}],"map_star_arg":{"star1":{"other":"some_other_value","something":"string_value"},"star2":{"other":"some_other_value","something":"string_value"}},"star_arg":{"other":"some_other_value","something":"string_value"}}}`,
		},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			gotBytes, err := json.Marshal(tt.args)
			if err != nil {
				t.Fatal(err)
			}

			got := string(gotBytes)

			if got != tt.want {
				t.Fatalf("got args = %s, want %s", got, tt.want)
			}
		})
	}
}

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/messaging"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/patterns"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/starvalue"
)

const bootDurablePackage = "maestro/modules/runbooks"

// Persisted envelopes must remain compatible in both directions so that
// an older binary can read new output on rollback.
func TestHostBootRecoveryResultIdentity(t *testing.T) {
	t.Parallel()
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("runbooks", &Module{})))
	bindings := (&Module{}).Bindings()
	for _, tc := range []struct {
		name, binding, payload string
		result                 scriptrt.HasAttrs
		attrs                  map[string]starvalue.Value
	}{
		{"WaitBootResult", "wait_boot", `{"Booted":true,"PostCode":"ready","StuckDetected":false}`, &WaitBootResult{Booted: true, PostCode: "ready"}, map[string]starvalue.Value{"booted": starvalue.Bool(true), "post_code": starvalue.String("ready"), "stuck_detected": starvalue.Bool(false)}},
		{"WaitBootResult", "wait_boot", `{"Booted":false,"PostCode":"","StuckDetected":false}`, &WaitBootResult{}, map[string]starvalue.Value{"booted": starvalue.Bool(false), "post_code": starvalue.String(""), "stuck_detected": starvalue.Bool(false)}},
		{"EnsureBootResult", "ensure_boot", `{"Booted":true,"PostCode":"ready","Attempts":2}`, &EnsureBootResult{Booted: true, PostCode: "ready", Attempts: 2}, map[string]starvalue.Value{"booted": starvalue.Bool(true), "post_code": starvalue.String("ready"), "attempts": starvalue.MakeInt(2)}},
		{"EnsureBootResult", "ensure_boot", `{"Booted":false,"PostCode":"","Attempts":0}`, &EnsureBootResult{}, map[string]starvalue.Value{"booted": starvalue.Bool(false), "post_code": starvalue.String(""), "attempts": starvalue.MakeInt(0)}},
		{"GracefulShutdownResult", "graceful_shutdown", `{"Initiated":true}`, &GracefulShutdownResult{Initiated: true}, map[string]starvalue.Value{"initiated": starvalue.Bool(true)}},
		{"GracefulShutdownResult", "graceful_shutdown", `{"Initiated":false}`, &GracefulShutdownResult{}, map[string]starvalue.Value{"initiated": starvalue.Bool(false)}},
		{"EnhancedPowerCycleResult", "enhanced_power_cycle", `{"Outcome":"PoweredOn","FailureReason":"LoginTimeout","InitialPowerState":"Off","FinalPowerState":"On","BootAttempts":1,"LoginAvailable":false,"Message":"test"}`, &EnhancedPowerCycleResult{Outcome: "PoweredOn", FailureReason: "LoginTimeout", InitialPowerState: "Off", FinalPowerState: "On", BootAttempts: 1, Message: "test"}, map[string]starvalue.Value{"outcome": starvalue.String("PoweredOn"), "failure_reason": starvalue.String("LoginTimeout"), "initial_power_state": starvalue.String("Off"), "final_power_state": starvalue.String("On"), "boot_attempts": starvalue.MakeInt(1), "login_available": starvalue.Bool(false), "message": starvalue.String("test")}},
		{"EnhancedPowerCycleResult", "enhanced_power_cycle", `{"Outcome":"","FailureReason":"","InitialPowerState":"","FinalPowerState":"","BootAttempts":0,"LoginAvailable":false,"Message":""}`, &EnhancedPowerCycleResult{}, map[string]starvalue.Value{"outcome": starvalue.String(""), "failure_reason": starvalue.String(""), "initial_power_state": starvalue.String(""), "final_power_state": starvalue.String(""), "boot_attempts": starvalue.MakeInt(0), "login_available": starvalue.Bool(false), "message": starvalue.String("")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			typ := reflect.TypeOf(tc.result)
			if typ.Elem().PkgPath() != "github.com/dsx-ai-factory/remediation-orchestrator/modules/runbooks" || typ.Elem().Name() != tc.name {
				t.Fatalf("type identity changed: %v", typ)
			}
			value := reflect.ValueOf(tc.result).Elem().Interface()
			pointerEnvelope := `{"type":"*` + bootDurablePackage + `.` + tc.name + `","value":` + tc.payload + `}`
			valueEnvelope := `{"type":"` + bootDurablePackage + `.` + tc.name + `","value":` + tc.payload + `}`
			t.Run("plain JSON", func(t *testing.T) {
				got, err := json.Marshal(tc.result)
				if err != nil || string(got) != tc.payload {
					t.Fatalf("plain JSON = %s, %v; want %s", got, err, tc.payload)
				}
			})
			for _, form := range []struct {
				name, envelope string
				value          any
			}{
				{"pointer", pointerEnvelope, tc.result},
				{"value", valueEnvelope, value},
				{"nil pointer", `{"type":"*` + bootDurablePackage + `.` + tc.name + `","value":null}`, reflect.Zero(typ).Interface()},
				{"nested", `{"type":"map[string]interface {}","value":{"results":{"type":"[]interface {}","value":[` + pointerEnvelope + `,` + valueEnvelope + `]}}}`, map[string]any{"results": []any{tc.result, value}}},
			} {
				t.Run(form.name, func(t *testing.T) {
					t.Run("old reads new", func(t *testing.T) {
						got, err := json.Marshal(&scriptrt.DurableValue{Value: form.value})
						if err != nil || string(got) != form.envelope {
							t.Fatalf("durable output = %s, %v; want old envelope %s", got, err, form.envelope)
						}
					})
					t.Run("new reads old", func(t *testing.T) {
						var got scriptrt.DurableValue
						if err := json.Unmarshal([]byte(form.envelope), &got); err != nil {
							t.Fatal(err)
						}
						if !reflect.DeepEqual(got.Value, form.value) {
							t.Fatalf("decoded (%T) %#v; want (%T) %#v", got.Value, got.Value, form.value, form.value)
						}
					})
				})
			}
			t.Run("messaging", func(t *testing.T) {
				stored := `{"headers":{"result":` + valueEnvelope + `},"content":{"result":` + pointerEnvelope + `}}`
				var revision messaging.Revision
				if err := json.Unmarshal([]byte(stored), &revision); err != nil {
					t.Fatal(err)
				}
				got, err := json.Marshal(&revision)
				if err != nil || string(got) != stored {
					t.Fatalf("revision = %s, %v; want %s", got, err, stored)
				}
			})
			t.Run("pattern metadata", func(t *testing.T) {
				stored := `[{"key":` + valueEnvelope + `,"value":` + pointerEnvelope + `}]`
				var metadata patterns.Metadata
				if err := json.Unmarshal([]byte(stored), &metadata); err != nil {
					t.Fatal(err)
				}
				if got := metadata.Value(value); !reflect.DeepEqual(got, tc.result) {
					t.Fatalf("metadata = %#v; want %#v", got, tc.result)
				}
				got, err := json.Marshal(&metadata)
				if err != nil || string(got) != stored {
					t.Fatalf("metadata = %s, %v; want %s", got, err, stored)
				}
			})
			t.Run("Starlark", func(t *testing.T) {
				name := "runbooks." + tc.name
				if _, err := rt.GetStarType(name); err != nil {
					t.Error(err)
				}
				star, err := scriptrt.ToStarValue(rt, scriptrt.MakeStarValue("", tc.result), "result")
				if err != nil {
					t.Fatal(err)
				}
				if star.Type() != name || star.String() != name {
					t.Errorf("type/string = %q/%q; want %q", star.Type(), star.String(), name)
				}
				result := scriptrt.WithExtraBuiltin("result", func(starvalue.Tuple, []starvalue.Tuple) (any, error) { return tc.result, nil })
				for _, expr := range []string{"type(result())", "str(result())", "repr(result())"} {
					v, _, evalErr := scriptrt.NewREPLSession(rt, nil).Execute(nil, expr, result)
					if evalErr != nil || v != starvalue.String(name) {
						t.Errorf("%s = %v, %v", expr, v, evalErr)
					}
				}
				attrs := star.(starvalue.HasAttrs)
				if len(attrs.AttrNames()) != len(tc.attrs) {
					t.Fatalf("attributes = %v; want %v", attrs.AttrNames(), tc.attrs)
				}
				for name, want := range tc.attrs {
					got, attrErr := attrs.Attr(name)
					if attrErr != nil || !reflect.DeepEqual(got, want) {
						t.Errorf("attribute %s = %v, %v; want %v", name, got, attrErr, want)
					}
				}
				returns, err := scriptrt.ReturnTypes(rt, bindings[tc.binding].(scriptrt.StarFn))
				if err != nil {
					t.Fatal(err)
				}
				if len(returns) != 1 || returns[0].Type != name {
					t.Errorf("documented return = %+v; want %s", returns, name)
				}
			})
		})
	}
}

// Workflow results need stable type names and JSON payloads for replay.
func TestHostBootRecoveryInternalIdentity(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, payload string
		result        any
	}{
		{"WaitForLoginResult", `{"LoginAvailable":true,"Attempts":2}`, &WaitForLoginResult{LoginAvailable: true, Attempts: 2}},
		{"WaitForLoginResult", `{"LoginAvailable":false,"Attempts":0}`, &WaitForLoginResult{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			typ := reflect.TypeOf(tc.result).Elem()
			if typ.PkgPath() != "github.com/dsx-ai-factory/remediation-orchestrator/modules/runbooks" || typ.Name() != tc.name {
				t.Errorf("type = %s.%s; want runbooks.%s", typ.PkgPath(), typ.Name(), tc.name)
			}
			got, err := json.Marshal(tc.result)
			if err != nil || string(got) != tc.payload {
				t.Fatalf("JSON = %s, %v; want %s", got, err, tc.payload)
			}
			for _, value := range []any{tc.result, reflect.New(typ).Interface(), reflect.Zero(reflect.PointerTo(typ)).Interface()} {
				encoded, err := json.Marshal(value)
				if err != nil {
					t.Fatal(err)
				}
				decoded := reflect.New(reflect.PointerTo(typ))
				if err := json.Unmarshal(encoded, decoded.Interface()); err != nil || !reflect.DeepEqual(value, decoded.Elem().Interface()) {
					t.Fatalf("roundtrip %s: %v", encoded, err)
				}
			}
			for _, registered := range (&Module{}).StarTypes() {
				if registered.ReflectType() == typ {
					t.Errorf("internal type %s must not acquire a Starlark registration", tc.name)
				}
			}
		})
	}
}

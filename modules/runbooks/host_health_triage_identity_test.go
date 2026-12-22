// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

const healthDurablePackage = "maestro/modules/runbooks"

func TestHostHealthTriageIdentity(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, payload string
		value         any
		registered    bool
	}{
		{"HealthCheckResult", `{"Results":null}`, &HealthCheckResult{}, false},
		{"ResultsReport", `{"Result":"PASS","Category":"HEALTH","Message":"prior error","ExitCode":0,"Retryable":false,"TestOutput":null}`, &ResultsReport{Result: "PASS", Category: "HEALTH", Message: "prior error"}, true},
		{"TestOutput", `{"ResultType":"health_check","Result":{"unknown":[1,true]}}`, &TestOutput{ResultType: HealthCheck, Result: json.RawMessage(`{"unknown":[1,true]}`)}, true},
		{"TestOutputType", `"health_check"`, newHealthOutputType(), true},
		{"TriageAttemptHealthcheckResult", `{"Success":false,"TestOutputs":null}`, &TriageAttemptHealthcheckResult{}, false},
		{"TriageAttemptPowerCycleResult", `{"Success":true}`, &TriageAttemptPowerCycleResult{Success: true}, false},
		{"TriageBmcResetResult", `{"Success":true}`, &TriageBmcResetResult{Success: true}, false},
		{"TriageDefaultResult", `{"Success":true}`, &TriageDefaultResult{Success: true}, false},
		{"TriageGpuTempHistoryResult", `{"Success":true}`, &TriageGpuTempHistoryResult{Success: true}, false},
		{"TestSuiteHealthValidationResult", `{"Healthy":true,"TestOutputs":[]}`, &TestSuiteHealthValidationResult{Healthy: true, TestOutputs: []*TestOutput{}}, false},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			typ := reflect.TypeOf(tc.value).Elem()
			if typ.Name() != tc.name || typ.PkgPath() != "github.com/dsx-ai-factory/remediation-orchestrator/modules/runbooks" {
				t.Fatalf("identity=%v", typ)
			}
			registered := false
			for _, star := range (&Module{}).StarTypes() {
				if star.ReflectType() == typ {
					registered = true
				}
			}
			if registered != tc.registered {
				t.Fatalf("registered=%v want=%v", registered, tc.registered)
			}
			got, marshalErr := json.Marshal(tc.value)
			if marshalErr != nil || string(got) != tc.payload {
				t.Fatalf("payload=%s err=%v want=%s", got, marshalErr, tc.payload)
			}
			for _, v := range []any{tc.value, reflect.New(typ).Interface(), reflect.Zero(reflect.PointerTo(typ)).Interface()} {
				encoded, err := json.Marshal(v)
				if err != nil {
					t.Fatal(err)
				}
				decoded := reflect.New(reflect.PointerTo(typ))
				wantDecoded := v
				if output, ok := v.(*TestOutput); ok && output != nil && output.Result == nil {
					wantDecoded = &TestOutput{ResultType: output.ResultType, Result: json.RawMessage("null")}
				}
				if decodeErr := json.Unmarshal(encoded, decoded.Interface()); decodeErr != nil || !reflect.DeepEqual(wantDecoded, decoded.Elem().Interface()) {
					t.Fatalf("roundtrip=%s err=%v", encoded, decodeErr)
				}
			}
			if !tc.registered {
				return
			}
			rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("runbooks", scriptrt.ModuleFunc("", (&Module{}).ToStarDict, (&Module{}).StarTypes()...))))
			for _, form := range []struct {
				value any
				wire  string
			}{
				{tc.value, `{"type":"*` + healthDurablePackage + `.` + tc.name + `","value":` + tc.payload + `}`},
				{reflect.ValueOf(tc.value).Elem().Interface(), `{"type":"` + healthDurablePackage + `.` + tc.name + `","value":` + tc.payload + `}`},
				{reflect.Zero(reflect.PointerTo(typ)).Interface(), `{"type":"*` + healthDurablePackage + `.` + tc.name + `","value":null}`},
			} {
				encoded, err := json.Marshal(&scriptrt.DurableValue{Value: form.value})
				if err != nil || string(encoded) != form.wire {
					t.Fatalf("durable=%s err=%v want=%s", encoded, err, form.wire)
				}
				var decoded scriptrt.DurableValue
				if decodeErr := json.Unmarshal([]byte(form.wire), &decoded); decodeErr != nil || !reflect.DeepEqual(decoded.Value, form.value) {
					t.Fatalf("decoded=%#v err=%v", decoded.Value, decodeErr)
				}
			}
			star, err := scriptrt.MakeStarValue("", tc.value).ToStarValue(rt, "result")
			if err != nil {
				t.Fatal(err)
			}
			if star.Type() != "runbooks."+tc.name {
				t.Fatalf("star type=%s", star.Type())
			}
			attrs := star.(starlark.HasAttrs)
			wantAttrs := map[string][]string{"ResultsReport": {"category", "exit_code", "message", "result", "retryable", "test_output"}, "TestOutput": {"result", "result_type", "unknown"}, "TestOutputType": {"value"}}
			names := attrs.AttrNames()
			if !reflect.DeepEqual(names, wantAttrs[tc.name]) {
				t.Errorf("attrs=%v want=%v", names, wantAttrs[tc.name])
			}
		})
	}
}

func newHealthOutputType() *TestOutputType { v := HealthCheck; return &v }

func TestHostHealthTriageRawReportSerialization(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		raw     json.RawMessage
		wire    string
		invalid bool
	}{
		{"nil", nil, `{"ResultType":"health_check","Result":null}`, false},
		{"empty", json.RawMessage{}, "", true},
		{"opaque", json.RawMessage("opaque \n"), "", true},
		{"trailing", json.RawMessage(`{"x":1} junk`), "", true},
		{"whitespace", json.RawMessage(" {\"x\":1} \n"), `{"ResultType":"health_check","Result":{"x":1}}`, false},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			output := &TestOutput{ResultType: HealthCheck, Result: tc.raw}
			encoded, err := json.Marshal(output)
			if (err != nil) != tc.invalid || (!tc.invalid && string(encoded) != tc.wire) {
				t.Fatalf("wire=%s err=%v", encoded, err)
			}
			if tc.name == "opaque" || tc.name == "trailing" {
				if output.GetResultData() != string(tc.raw) {
					t.Fatalf("parsed opaque=%#v", output.GetResultData())
				}
			}
			if tc.name == "nil" || tc.name == "empty" {
				if output.GetResultData() != nil {
					t.Fatalf("parsed empty=%#v", output.GetResultData())
				}
			}
		})
	}
}

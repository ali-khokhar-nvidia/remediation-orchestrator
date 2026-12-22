// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package touchless

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"

	v1 "github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/results/parser/v1"
	v2 "github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/results/parser/v2"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	v3 "github.com/dsx-ai-factory/remediation-orchestrator/validation/schemas/3.0.0"
)

// A pipeline spec is the durable root; schema fields below it use ordinary JSON.
// Moving their Go package must not add type envelopes or change that payload.
func TestSchemaFieldsInDurablePipelineSpec(t *testing.T) {
	if _, err := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("touchless", &Module{}))); err != nil {
		t.Fatal(err)
	}
	invocation := specInvocation{
		TestEntryPoint: v3.TestEntryPoint{Reference: "diagnostic:check", TestType: "SNST"},
		Criteria:       []v3.Criterion{{CriterionID: "throughput", MetricName: "rate", Operation: "GE", Limit: float64(42)}},
	}
	want := &pipelineSpec{Name: "example", Phases: []phaseSpec{{Suite: suite{Invocations: []specInvocation{invocation}}}}}
	encoded, err := json.Marshal(&scriptrt.DurableValue{Value: want})
	if err != nil {
		t.Fatal(err)
	}
	var envelope struct {
		Type  string
		Value json.RawMessage
	}
	if err = json.Unmarshal(encoded, &envelope); err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(envelope.Type, "maestro/modules/screentest/touchless.pipelineSpec") {
		t.Fatalf("unexpected durable root: %s", envelope.Type)
	}
	if strings.Contains(string(envelope.Value), "validation/schemas") || strings.Contains(string(envelope.Value), `"type":`) {
		t.Fatalf("nested schema fields acquired type envelopes: %s", envelope.Value)
	}
	nested, err := json.Marshal(invocation)
	if err != nil {
		t.Fatal(err)
	}
	const wantNested = `{"TestEntryPoint":{"reference":"diagnostic:check","test_type":"SNST"},"Criteria":[{"criterion_id":"throughput","metric_name":"rate","operation":"GE","limit":42}]}`
	if string(nested) != wantNested {
		t.Fatalf("nested payload = %s, want %s", nested, wantNested)
	}
	var restored scriptrt.DurableValue
	if err = json.Unmarshal(encoded, &restored); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(restored.Value, want) {
		t.Fatalf("restored payload = %#v, want %#v", restored.Value, want)
	}
}

// Parser aliases and schema fields have no Starlark attributes or durable
// registration. They cannot be persisted independently by the runtime.
func TestSchemaAliasesAreNotDurableRoots(t *testing.T) {
	if _, err := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("touchless", &Module{}))); err != nil {
		t.Fatal(err)
	}
	for _, value := range []any{&v1.RawResult{}, &v2.RawResult{}, &v3.TestEntryPoint{}, &v3.Criterion{}} {
		if _, ok := value.(scriptrt.HasAttrs); ok {
			t.Fatalf("%T is exposed to Starlark", value)
		}
		encoded, err := json.Marshal(&scriptrt.DurableValue{Value: value})
		if err != nil {
			t.Fatal(err)
		}
		var restored scriptrt.DurableValue
		if err = json.Unmarshal(encoded, &restored); err == nil || !strings.Contains(err.Error(), "unregistered type") {
			t.Fatalf("%T unexpectedly decodes as a durable root: %v", value, err)
		}
	}
}

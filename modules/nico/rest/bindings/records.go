// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package bindings

import (
	"encoding/json"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico/rest/gen"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/starvalue"
)

// Record aliases the generated contract so the runtime and generated objects
// share one representation without a dependency from gen back to bindings.
type Record = gen.Record

type record struct {
	catalog *Catalog
	name    string
	values  map[string]any
}

type recordField struct {
	scriptrt.StarValue
	catalog *Catalog
	schema  *Schema
	value   any
}

func (r record) RESTType() string { return r.name }

func (r record) RESTFields() map[string]any { return r.values }

func (r record) MarshalJSON() ([]byte, error) { return json.Marshal(r.values) }

func (r record) Attrs() scriptrt.StarDict {
	fields := r.catalog.fields(r.catalog.Schemas[r.name])
	attrs := make(scriptrt.StarDict, len(fields))
	for _, name := range workflow.DeterministicKeys(fields) {
		attrs[name] = &recordField{
			StarValue: scriptrt.MakeStarValue(fields[name].Description, nil),
			catalog:   r.catalog,
			schema:    fields[name],
			value:     r.values[name],
		}
	}

	return attrs
}

func (f *recordField) StarType(_ *scriptrt.Runtime) (string, error) {
	return f.catalog.typeName(f.schema), nil
}

func (f *recordField) ToStarValue(rt *scriptrt.Runtime, name string) (starvalue.Value, error) {
	return f.catalog.starValue(rt, name, f.schema, f.value)
}

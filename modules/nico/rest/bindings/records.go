// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package bindings

import (
	"encoding/json"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico/rest/gen"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// Record aliases the generated contract so the runtime and generated objects
// share one representation without a dependency from gen back to bindings.
type Record = gen.Record

type record struct {
	catalog *Catalog
	name    string
	values  map[string]any
}

func (r record) RESTType() string { return r.name }

func (r record) RESTFields() map[string]any { return r.values }

func (r record) MarshalJSON() ([]byte, error) { return json.Marshal(r.values) }

func (r record) Attrs() scriptrt.StarDict {
	fields := r.catalog.fields(r.catalog.Schemas[r.name])
	attrs := make(scriptrt.StarDict, len(fields))
	for _, name := range workflow.DeterministicKeys(fields) {
		attrs[name] = scriptrt.MakeComputedStarValue(fields[name].Description, r.catalog.typeName(fields[name]), func() (any, error) {
			return r.catalog.fieldValue(fields[name], r.values[name])
		})
	}

	return attrs
}

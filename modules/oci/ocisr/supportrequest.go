// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package ocisr

import (
	"errors"
	"fmt"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

// supportRequest represents an OCI support request/incident in Starlark
type supportRequest struct {
	key             *string
	closeIncidentFn temporalutil.ExecuteActivityFunc[closeIncidentArgs, closeIncidentResult]
}

func (r *supportRequest) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"key": scriptrt.MakeStarValue("The incident key.", r.key),
		"close": scriptrt.MakeStarFn(
			"Close the incident.",
			[]scriptrt.Param{
				{Name: "comment", Doc: "A comment to add to the incident.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, comment string) error {
				if r.key == nil {
					return errors.New("incident key is missing")
				}
				if _, err := r.closeIncidentFn(ctx, closeIncidentArgs{IncidentKey: *r.key, Comment: comment}).Get(ctx); err != nil {
					return fmt.Errorf("failed to close OCI incident: %w", err)
				}
				return nil
			},
		),
	}
}

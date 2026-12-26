// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptworkflow

import (
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func incidentHistoryGuard(ctx workflow.Context, _ string, _ starlark.Tuple, _ []starlark.Tuple, _ string) error {
	if err := temporalutil.IncidentEscalation(ctx); err != nil {
		return err
	}
	if temporalutil.HistoryBudgetReached(ctx) {
		return temporalutil.HistoryBudgetError()
	}
	return nil
}

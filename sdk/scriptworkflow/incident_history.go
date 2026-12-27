// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptworkflow

import (
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/starvalue"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

func incidentHistoryGuard(ctx workflow.Context, _ string, _ starvalue.Tuple, _ []starvalue.Tuple, _ string) error {
	if err := temporalutil.IncidentEscalation(ctx); err != nil {
		return err
	}
	if temporalutil.HistoryBudgetReached(ctx) {
		return temporalutil.HistoryBudgetError()
	}
	return nil
}

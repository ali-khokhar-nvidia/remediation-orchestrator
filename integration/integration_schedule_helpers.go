// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"testing"

	"go.temporal.io/sdk/client"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

func assertScheduleIDExists(t *testing.T, env *TestEnvironment, scheduleID string) client.Schedule {
	t.Helper()

	desc, err := env.TemporalService.GetClient().ScheduleClient().GetHandle(t.Context(), scheduleID).Describe(t.Context())
	if err != nil {
		t.Fatalf("couldn't get schedule description for %s: %v", scheduleID, err)
	}

	return desc.Schedule
}

func assertScheduleIDDoesNotExist(t *testing.T, env *TestEnvironment, scheduleID string) {
	t.Helper()

	_, err := env.TemporalService.GetClient().ScheduleClient().GetHandle(t.Context(), scheduleID).Describe(t.Context())
	if err == nil {
		t.Fatalf("expected schedule %s to not exist", scheduleID)
	}
	if !temporalutil.IsScheduleNotFound(err) {
		t.Fatalf("expected schedule %s to not exist, got error: %v", scheduleID, err)
	}
}

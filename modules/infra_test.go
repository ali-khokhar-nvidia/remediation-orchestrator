// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package modules

import (
	"errors"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
)

// LoadAll skips a module on ErrDependencyNotConfigured, and the tenant skip
// report counts ErrSingleTenantOnly as a skip by design, so RequireCore's
// error must match both.
func TestRequireCoreReportsSingleTenantOnlyWithoutCore(t *testing.T) {
	t.Parallel()
	err := Infra{}.RequireCore("example")
	if !errors.Is(err, ErrSingleTenantOnly) || !errors.Is(err, ErrDependencyNotConfigured) || !strings.Contains(err.Error(), `"example"`) {
		t.Fatalf("RequireCore without Core = %v, want ErrSingleTenantOnly naming example", err)
	}
	if err := (Infra{Core: &core.Maestro{}}).RequireCore("example"); err != nil {
		t.Fatalf("RequireCore with Core = %v, want nil", err)
	}
}

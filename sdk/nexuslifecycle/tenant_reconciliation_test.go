// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nexuslifecycle

import (
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantstore"
	"github.com/google/uuid"
	"go.temporal.io/api/enums/v1"
)

func TestReconciliationCannotInspectOrTerminateAnotherTenant(t *testing.T) {
	s := newStore(t)
	c := initialCatalog()
	apply(t, s, c)
	acquire(t, s, tenantA, svc, "a")
	acquire(t, s, tenantB, svc, "b")
	c.Revision++
	c.Services = nil
	apply(t, s, c)
	f := &fakeTemporal{states: map[string]enums.WorkflowExecutionStatus{"a": enums.WORKFLOW_EXECUTION_STATUS_RUNNING, "b": enums.WORKFLOW_EXECUTION_STATUS_RUNNING}, terminated: map[string]string{}}
	if n, err := Reconcile(t.Context(), s, f, "test", ""); n != 0 || err == nil || len(f.described) != 0 {
		t.Fatalf("anonymous reconciliation: settled=%d err=%v described=%v", n, err, f.described)
	}
	for i, selected := range []string{tenantA, tenantB} {
		if n, err := Reconcile(t.Context(), s, f, "test", selected); n != 1 || err != nil || len(f.described) != i+1 || len(f.terminated) != i+1 {
			t.Fatalf("tenant %s: settled=%d err=%v described=%v terminated=%v", selected, n, err, f.described, f.terminated)
		}
		if i == 0 && f.described[0].WorkflowID != "a" {
			t.Fatalf("tenant A inspected another tenant: %+v", f.described)
		}
	}
}

func TestRetirementWaitTracksCurrentModulePresenceWithoutSettlingOptedOutRecords(t *testing.T) {
	s := newStore(t)
	c := initialCatalog()
	apply(t, s, c)
	acquire(t, s, tenantA, svc, "a")
	acquire(t, s, tenantB, svc, "b")
	c.Revision++
	c.Services = nil
	apply(t, s, c)
	setConfig := func(id, config string) {
		t.Helper()
		if err := tenantstore.NewPgxTenantStore(s.Pool).UpsertDefaultTenant(t.Context(), uuid.MustParse(id), "tenant-"+id[:8], config); err != nil {
			t.Fatal(err)
		}
	}
	check := func(want int64) {
		t.Helper()
		if n, err := s.Outstanding(t.Context(), 2); n != want || err != nil {
			t.Fatalf("outstanding=%d, want %d; err=%v", n, want, err)
		}
		pending, err := retiredDependencies(t, s)
		if err != nil || len(pending) != 2 {
			t.Fatalf("status query settled or lost dependencies: %+v %v", pending, err)
		}
	}
	check(2)
	// An old enabled revision must not keep an opted-out tenant in the wait.
	setConfig(tenantA, "[modules.http]\n")
	check(1)
	setConfig(tenantB, "[modules.http]\n")
	check(0)
	// Empty Nexus configuration opts back in, even without allowed services.
	setConfig(tenantA, "[modules.nexus]\n")
	check(1)
	// Module presence inspection must not resolve unrelated placeholders.
	setConfig(tenantB, "unrelated=\"{file:/missing-retirement-fixture}\"\n[modules.nexus]\nservices=[]\n")
	check(2)
	// Invalid current configuration cannot produce a false successful wait.
	setConfig(tenantA, "[invalid")
	if _, err := s.Outstanding(t.Context(), 2); err == nil {
		t.Fatal("invalid current configuration was silently excluded")
	}
}

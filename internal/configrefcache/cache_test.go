// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package configrefcache

import (
	"errors"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

func TestCache(t *testing.T) {
	c := New[*int]()
	builds := 0
	get := func(tenantID string, ref tenant.ConfigRef) (*int, bool) {
		t.Helper()
		value, built, err := c.Get(tenantID, ref, func() (*int, error) {
			builds++
			n := builds
			return &n, nil
		})
		if err != nil {
			t.Fatalf("Get(%q, %+v) error = %v", tenantID, ref, err)
		}
		return value, built
	}
	refA := tenant.ConfigRef{ConfigID: 1, ConfigSHA: "a"}
	refB := tenant.ConfigRef{ConfigID: 2, ConfigSHA: "b"}

	first, built := get("tenant-a", refA)
	if !built {
		t.Error("the first Get did not report its build")
	}
	if again, rebuilt := get("tenant-a", refA); again != first || rebuilt {
		t.Error("the same tenant and ref built a second value")
	}
	if other, _ := get("tenant-b", refA); other == first {
		t.Error("another tenant with the same ref got the first tenant's value")
	}
	if changed, _ := get("tenant-a", refB); changed == first {
		t.Error("a new ref got the old ref's value")
	}
	// Only the latest ref of a tenant is kept, so going back rebuilds.
	if back, rebuilt := get("tenant-a", refA); back == first || !rebuilt {
		t.Error("the tenant's previous ref was still cached")
	}
	// A zero ref has no identity, so each call builds and nothing is stored.
	zero, built := get("tenant-a", tenant.ConfigRef{})
	if !built {
		t.Error("a zero ref Get did not report its build")
	}
	if again, _ := get("tenant-a", tenant.ConfigRef{}); again == zero {
		t.Error("a zero ref reused a value")
	}
	if kept, rebuilt := get("tenant-a", refA); rebuilt || kept == zero {
		t.Error("a zero ref replaced the tenant's cached value")
	}
	if builds != 7 {
		t.Errorf("builds = %d, want 7", builds)
	}

	failure := errors.New("build failed")
	if _, _, err := c.Get("tenant-c", refA, func() (*int, error) { return nil, failure }); !errors.Is(err, failure) {
		t.Errorf("failed build error = %v, want %v", err, failure)
	}
	if _, built := get("tenant-c", refA); !built {
		t.Error("a failed build was cached")
	}
}

func TestCacheReuse(t *testing.T) {
	c := New[*int]()
	builds := 0
	build := func() (*int, error) {
		builds++
		n := builds
		return &n, nil
	}
	refA := tenant.ConfigRef{ConfigID: 1, ConfigSHA: "a"}
	refB := tenant.ConfigRef{ConfigID: 2, ConfigSHA: "b"}

	cached, _, err := c.Get("tenant-a", refA, build)
	if err != nil {
		t.Fatal(err)
	}
	if reused, reuseErr := c.Reuse("tenant-a", refA, build); reuseErr != nil || reused != cached {
		t.Errorf("Reuse of the cached ref = %v, %v; want the cached value", reused, reuseErr)
	}
	older, err := c.Reuse("tenant-a", refB, build)
	if err != nil || older == cached {
		t.Errorf("Reuse of another ref = %v, %v; want a new value", older, err)
	}
	if again, againErr := c.Reuse("tenant-a", refB, build); againErr != nil || again == older {
		t.Error("Reuse stored the value it built")
	}
	if kept, rebuilt, getErr := c.Get("tenant-a", refA, build); getErr != nil || rebuilt || kept != cached {
		t.Error("Reuse of another ref evicted the tenant's cached value")
	}
	if _, err = c.Reuse("tenant-a", tenant.ConfigRef{}, build); err != nil {
		t.Fatal(err)
	}
	if builds != 4 {
		t.Errorf("builds = %d, want 4", builds)
	}

	failure := errors.New("build failed")
	if _, err = c.Reuse("tenant-a", refB, func() (*int, error) { return nil, failure }); !errors.Is(err, failure) {
		t.Errorf("failed build error = %v, want %v", err, failure)
	}
}

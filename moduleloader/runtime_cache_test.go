// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package moduleloader

import (
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

func countingModuleSpec(name string, loads *atomic.Int64) ModuleSpecConstructor {
	return func(_ *ParsedTOMLConfig, _ ModuleInfra) modules.ModuleSpec {
		return modules.ModuleSpec{
			Name: name,
			Load: func(_ *modules.Loader) (modules.ModuleFeatures, error) {
				loads.Add(1)
				return modules.ModuleFeatures{
					Name: name,
					Module: scriptrt.ModuleFunc("counting test module", func(_ *scriptrt.Session, _ *slog.Logger) scriptrt.StarDict {
						return scriptrt.StarDict{}
					}),
				}, nil
			},
		}
	}
}

func TestRuntimeCacheHitAndDistinctConfigs(t *testing.T) {
	t.Parallel()

	logger := slogt.New(t)
	executor := workflowexec.NewTenantExecutor(workflowexec.ModeMulti)

	t.Run("internal cache invokes build once per distinct (tenantID, config)", func(t *testing.T) {
		var builds atomic.Int64
		cache := newRuntimeCache(defaultRuntimeCacheMaxEntries, func(cfg string) (*scriptrt.Runtime, error) {
			builds.Add(1)
			return scriptrt.NewRuntime(logger), nil
		})

		rt1, err := cache.get("tenant-1", `datacenter = "dc-a"`)
		if err != nil {
			t.Fatalf("first get dc-a: %v", err)
		}
		rt1Again, err := cache.get("tenant-1", `datacenter = "dc-a"`)
		if err != nil {
			t.Fatalf("second get dc-a: %v", err)
		}
		if rt1Again != rt1 {
			t.Fatalf("repeated get returned %p, want %p", rt1Again, rt1)
		}
		if got := builds.Load(); got != 1 {
			t.Fatalf("builds after cache hit = %d, want 1", got)
		}

		// Distinct tenant with byte-identical TOML must not share a runtime.
		rtOtherTenant, err := cache.get("tenant-2", `datacenter = "dc-a"`)
		if err != nil {
			t.Fatalf("get tenant-2 dc-a: %v", err)
		}
		if rtOtherTenant == rt1 {
			t.Fatalf("distinct tenant with identical TOML returned same runtime %p", rtOtherTenant)
		}
		if got := builds.Load(); got != 2 {
			t.Fatalf("builds after second tenant = %d, want 2", got)
		}

		rt2, err := cache.get("tenant-1", `datacenter = "dc-b"`)
		if err != nil {
			t.Fatalf("get dc-b: %v", err)
		}
		if rt2 == rt1 || rt2 == rtOtherTenant {
			t.Fatalf("distinct config returned same runtime pointer %p", rt2)
		}
		if got := builds.Load(); got != 3 {
			t.Fatalf("builds after distinct config = %d, want 3", got)
		}
	})

	t.Run("NewCachedRuntimeBuilder reuses the wired runtime on a hit", func(t *testing.T) {
		var loads atomic.Int64
		builder := NewCachedRuntimeBuilder(logger, executor, WithAdditionalModuleSpec(countingModuleSpec("cache_probe", &loads)))

		rtA1, err := builder("tenant-a", `datacenter = "dc-alpha"`)
		if err != nil {
			t.Fatalf("first build tenant-a dc-alpha: %v", err)
		}
		rtA2, err := builder("tenant-a", `datacenter = "dc-alpha"`)
		if err != nil {
			t.Fatalf("second build tenant-a dc-alpha: %v", err)
		}
		if rtA1 != rtA2 {
			t.Fatalf("expected shared wired runtime on cache hit, got %p vs %p", rtA1, rtA2)
		}
		if got := loads.Load(); got != 1 {
			t.Fatalf("module loads after identical (tenant, TOML) hit = %d, want 1", got)
		}
	})

	t.Run("empty tenantID bypasses cache", func(t *testing.T) {
		var bypassLoads atomic.Int64
		bypassBuilder := NewCachedRuntimeBuilder(logger, executor, WithAdditionalModuleSpec(countingModuleSpec("empty_tenant_probe", &bypassLoads)))
		rt1, err := bypassBuilder("", `datacenter = "dc-empty-tenant"`)
		if err != nil {
			t.Fatalf("empty tenant build 1: %v", err)
		}
		rt2, err := bypassBuilder("", `datacenter = "dc-empty-tenant"`)
		if err != nil {
			t.Fatalf("empty tenant build 2: %v", err)
		}
		if rt1 == rt2 {
			t.Fatalf("empty tenantID reused runtime %p", rt1)
		}
		if got := bypassLoads.Load(); got != 2 {
			t.Fatalf("empty tenantID loads = %d, want 2", got)
		}
	})
}

func TestRuntimeCacheLRUEvictionAndErrorsNotCached(t *testing.T) {
	t.Parallel()

	logger := slogt.New(t)

	t.Run("LRU promotes hits and evicts oldest entry", func(t *testing.T) {
		var builds atomic.Int64
		cache := newRuntimeCache(2, func(cfg string) (*scriptrt.Runtime, error) {
			builds.Add(1)
			return scriptrt.NewRuntime(logger), nil
		})

		rtA, err := cache.get("t1", "cfg-a")
		if err != nil {
			t.Fatalf("get cfg-a: %v", err)
		}
		rtB, err := cache.get("t1", "cfg-b")
		if err != nil {
			t.Fatalf("get cfg-b: %v", err)
		}
		// Touch cfg-a so cfg-b becomes least recently used.
		rtAHit, err := cache.get("t1", "cfg-a")
		if err != nil {
			t.Fatalf("hit cfg-a: %v", err)
		}
		if rtAHit != rtA {
			t.Fatalf("hit cfg-a returned %p, want %p", rtAHit, rtA)
		}

		// Inserting cfg-c must evict cfg-b while retaining cfg-a.
		rtC, err := cache.get("t1", "cfg-c")
		if err != nil {
			t.Fatalf("get cfg-c: %v", err)
		}
		if rtC == rtA || rtC == rtB {
			t.Fatalf("cfg-c reused unexpected runtime pointer %p", rtC)
		}

		rtAStill, err := cache.get("t1", "cfg-a")
		if err != nil {
			t.Fatalf("cfg-a after eviction: %v", err)
		}
		if rtAStill != rtA {
			t.Fatalf("promoted cfg-a was evicted: got %p, want %p", rtAStill, rtA)
		}

		rtBRebuilt, err := cache.get("t1", "cfg-b")
		if err != nil {
			t.Fatalf("cfg-b after eviction: %v", err)
		}
		if rtBRebuilt == rtB {
			t.Fatalf("cfg-b was not evicted: still %p", rtBRebuilt)
		}
		if got := builds.Load(); got != 4 {
			t.Fatalf("total builds = %d, want 4", got)
		}
	})

	t.Run("errors are never cached", func(t *testing.T) {
		var attempt atomic.Int64
		sentinel := errors.New("transient build error")
		cache := newRuntimeCache(4, func(cfg string) (*scriptrt.Runtime, error) {
			if attempt.Add(1) == 1 {
				return nil, sentinel
			}
			return scriptrt.NewRuntime(logger), nil
		})

		if _, err := cache.get("t1", "flaky-cfg"); !errors.Is(err, sentinel) {
			t.Fatalf("first get err = %v, want %v", err, sentinel)
		}
		rt, err := cache.get("t1", "flaky-cfg")
		if err != nil {
			t.Fatalf("retry after error failed: %v", err)
		}
		if rt == nil {
			t.Fatal("retry returned nil runtime")
		}
		rtAgain, err := cache.get("t1", "flaky-cfg")
		if err != nil {
			t.Fatalf("cached get after recovery: %v", err)
		}
		if rtAgain != rt {
			t.Fatalf("post-recovery hit returned %p, want %p", rtAgain, rt)
		}
		if got := attempt.Load(); got != 2 {
			t.Fatalf("attempts = %d, want 2", got)
		}
	})
}

func TestRuntimeCacheConcurrentMissDedup(t *testing.T) {
	t.Parallel()

	const waiters = 8
	logger := slogt.New(t)
	allEntered := make(chan struct{})
	release := make(chan struct{})
	var slowEntered atomic.Int64

	cache := newRuntimeCache(16, func(cfg string) (*scriptrt.Runtime, error) {
		if cfg == "slow-cfg" {
			if slowEntered.Add(1) == waiters {
				close(allEntered)
			}
			<-release
		}
		return scriptrt.NewRuntime(logger), nil
	})

	// Launch concurrent slow builds for the same key so every waiter enters
	// build before release, deterministically exercising store-time winner
	// deduplication while verifying another config builds without blocking on mu.
	results := make([]*scriptrt.Runtime, waiters)
	errs := make([]error, waiters)
	var wg sync.WaitGroup
	for i := range waiters {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = cache.get("t1", "slow-cfg")
		}(i)
	}

	select {
	case <-allEntered:
	case <-time.After(2 * time.Second):
		close(release)
		wg.Wait()
		t.Fatalf("only %d/%d concurrent misses entered build (cache mutex likely held during build)", slowEntered.Load(), waiters)
	}

	type fastResult struct {
		rt  *scriptrt.Runtime
		err error
	}
	fastCh := make(chan fastResult, 1)
	go func() {
		rt, err := cache.get("t1", "fast-cfg")
		fastCh <- fastResult{rt: rt, err: err}
	}()

	select {
	case res := <-fastCh:
		if res.err != nil {
			close(release)
			wg.Wait()
			t.Fatalf("fast-cfg errored while slow-cfg building: %v", res.err)
		}
		if res.rt == nil {
			close(release)
			wg.Wait()
			t.Fatal("fast-cfg returned nil runtime")
		}
	case <-time.After(2 * time.Second):
		close(release)
		wg.Wait()
		t.Fatal("fast-cfg blocked on cache mutex while slow-cfg was building")
	}

	close(release)
	wg.Wait()

	if got := slowEntered.Load(); got != waiters {
		t.Fatalf("concurrent slow builds entered = %d, want %d", got, waiters)
	}

	for i := range waiters {
		if errs[i] != nil {
			t.Fatalf("waiter %d failed: %v", i, errs[i])
		}
		if results[i] == nil {
			t.Fatalf("waiter %d got nil runtime", i)
		}
		if results[i] != results[0] {
			t.Fatalf("waiter %d got %p, want deduplicated winner %p", i, results[i], results[0])
		}
	}

	cached, err := cache.get("t1", "slow-cfg")
	if err != nil {
		t.Fatalf("post-race get slow-cfg: %v", err)
	}
	if cached != results[0] {
		t.Fatalf("post-race cached runtime = %p, want %p", cached, results[0])
	}
}

func TestTypeConflictDoesNotPoisonTenantCaches(t *testing.T) {
	logger := slogt.New(t)
	const config = `datacenter = "test"`
	conflict := true
	spec := WithAdditionalModuleSpec(func(_ *ParsedTOMLConfig, _ ModuleInfra) modules.ModuleSpec {
		return modules.ModuleSpec{
			Name: "extra",
			Load: func(_ *modules.Loader) (modules.ModuleFeatures, error) {
				module := scriptrt.ModuleFunc("Extra.", func(*scriptrt.Session, *slog.Logger) scriptrt.StarDict {
					return scriptrt.StarDict{}
				}, scriptrt.MakeStarTypeWithName("Extra workflow.", &scriptrt.File{}, "extra.Workflow"))
				return modules.ModuleFeatures{Name: "extra", Module: module, IsBuiltin: conflict}, nil
			},
		}
	})
	runtime := NewCachedRuntimeBuilder(logger, workflowexec.NewTenantExecutor(workflowexec.ModeMulti), spec)
	getter := &heldConfigReader{}
	getter.current.Store(&tenant.ConfigSnapshot{ConfigRef: tenant.ConfigRef{ConfigID: 1}, ConfigTOML: config})
	mux, _ := NewCachedDynamicHTTPMuxBuilder(logger, getter, NoopModuleInfra(), spec)
	if rt, err := runtime("tenant", config); rt != nil || err == nil || !strings.Contains(err.Error(), "extra.Workflow") {
		t.Errorf("conflicting runtime = %p, %v", rt, err)
	}
	if m, err := mux(t.Context(), "tenant"); m != nil || err == nil || !strings.Contains(err.Error(), "extra.Workflow") {
		t.Errorf("conflicting mux = %p, %v", m, err)
	}
	conflict = false
	if rt, err := runtime("tenant", config); rt == nil || err != nil {
		t.Errorf("runtime retry = %p, %v", rt, err)
	}
	if m, err := mux(t.Context(), "tenant"); m == nil || err != nil {
		t.Errorf("mux retry = %p, %v", m, err)
	}
}

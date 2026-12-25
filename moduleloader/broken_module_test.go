// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package moduleloader

import (
	"strings"
	"testing"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// brokenModule has a function with a parameter type that scripts cannot use.
type brokenModule struct{}

func (*brokenModule) Doc() string { return "A module whose functions cannot be built." }

func (*brokenModule) Bindings() scriptrt.StarDict {
	return scriptrt.StarDict{
		"check": scriptrt.MakeStarFn("Check.", []scriptrt.Param{{Name: "value", Doc: "Value."}}, nil, func(*brokenModule) error { return nil }),
	}
}

func TestTenantWithBrokenModuleGetsError(t *testing.T) {
	const config = "[modules.broken]\n"
	spec := NewModuleSpecNoConfig("broken", func(*ParsedTOMLConfig, ModuleInfra, *modules.Loader, worker.Worker) (scriptrt.Module, error) {
		return &brokenModule{}, nil
	})
	infra := NoopModuleInfra()
	infra.Logger = slogt.New(t)

	for name, build := range map[string]func() error{
		"HTTP pages": func() error {
			_, err := BuildHTTPMuxFromTOML(infra.Logger, config, infra, WithAdditionalModuleSpec(spec))
			return err
		},
		"activities": func() error {
			_, err := buildDynamicActivity("tenant", config, infra, spec)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			if err := build(); err == nil || !strings.Contains(err.Error(), "failed to load module broken: error in check") {
				t.Errorf("building a tenant with a broken module returned %v", err)
			}
		})
	}
}

func TestNilTestModuleGetsError(t *testing.T) {
	var options moduleLoadOptions
	WithModuleForTest("fake", func(worker.Worker) scriptrt.Module { return nil })(&options)
	infra := NoopModuleInfra()
	infra.Logger = slogt.New(t)

	_, err := buildDynamicActivity("tenant", "", infra, options.additionalSpecs...)
	if err == nil || !strings.Contains(err.Error(), `test module "fake" is nil`) {
		t.Errorf("loading a nil test module returned %v", err)
	}
}

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"fmt"
	"log/slog"
	"sync/atomic"
	"testing"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/moduleloader"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

type dynamicWorkflowTestModuleBase struct{}

func (dynamicWorkflowTestModuleBase) Doc() string { return "dynamic workflow test module" }

func (dynamicWorkflowTestModuleBase) ToStarDict(*scriptrt.Session, *slog.Logger) scriptrt.StarDict {
	return nil
}

type dynamicWorkflowDepConfig struct {
	Prefix string `toml:"prefix"`
}

func (c dynamicWorkflowDepConfig) Validate() error {
	if c.Prefix == "" {
		return fmt.Errorf("prefix is required")
	}
	return nil
}

type dynamicWorkflowRootConfig struct {
	Suffix string `toml:"suffix"`
}

func (c dynamicWorkflowRootConfig) Validate() error {
	if c.Suffix == "" {
		return fmt.Errorf("suffix is required")
	}
	return nil
}

type dynamicWorkflowDepModule struct {
	dynamicWorkflowTestModuleBase
	prefix string
}

func (m *dynamicWorkflowDepModule) Format(name string) string {
	return m.prefix + ":" + name
}

type dynamicWorkflowRootModule struct {
	dynamicWorkflowTestModuleBase
}

type dynamicWorkflowNoInputConfig struct{}

func (dynamicWorkflowNoInputConfig) Validate() error { return nil }

type dynamicWorkflowNoInputModule struct {
	dynamicWorkflowTestModuleBase
}

type dynamicWorkflowNoInputOutput struct {
	Message string
}

type dynamicWorkflowInput struct {
	Name string
}

type dynamicWorkflowOutput struct {
	Message              string
	RegisterWorkflowType string
	RuntimeWorkflowType  string
}

func dynamicWorkflowDepSpec() moduleloader.ModuleSpecConstructor {
	return moduleloader.NewModuleSpec("dep", func(cfg *dynamicWorkflowDepConfig, parsed *moduleloader.ParsedTOMLConfig, infra moduleloader.ModuleInfra, l *modules.Loader, w worker.Worker) (scriptrt.Module, error) {
		return &dynamicWorkflowDepModule{prefix: cfg.Prefix}, nil
	})
}

func dynamicWorkflowRootSpec() moduleloader.ModuleSpecConstructor {
	return moduleloader.NewModuleSpec("root", func(cfg *dynamicWorkflowRootConfig, parsed *moduleloader.ParsedTOMLConfig, infra moduleloader.ModuleInfra, l *modules.Loader, w worker.Worker) (scriptrt.Module, error) {
		dep, err := modules.LoadDependency[*dynamicWorkflowDepModule](l, "dep")
		if err != nil {
			return nil, err
		}

		w.RegisterWorkflow("root/run", func(wctx workflow.Context, input dynamicWorkflowInput) (*dynamicWorkflowOutput, error) {
			return &dynamicWorkflowOutput{
				Message:              dep.Format(input.Name) + cfg.Suffix,
				RegisterWorkflowType: workflow.GetInfo(wctx).WorkflowType.Name,
				RuntimeWorkflowType:  workflow.GetInfo(wctx).WorkflowType.Name,
			}, nil
		})

		return &dynamicWorkflowRootModule{}, nil
	})
}

func dynamicWorkflowNoInputSpec(calls *atomic.Int32) moduleloader.ModuleSpecConstructor {
	return moduleloader.NewModuleSpec("root", func(cfg *dynamicWorkflowNoInputConfig, parsed *moduleloader.ParsedTOMLConfig, infra moduleloader.ModuleInfra, l *modules.Loader, w worker.Worker) (scriptrt.Module, error) {
		w.RegisterWorkflow("root/no_input", func(wctx workflow.Context) error {
			calls.Add(1)
			return nil
		})
		w.RegisterWorkflow("root/no_input_result", func(wctx workflow.Context) (*dynamicWorkflowNoInputOutput, error) {
			calls.Add(1)
			return &dynamicWorkflowNoInputOutput{Message: workflow.GetInfo(wctx).WorkflowType.Name}, nil
		})
		return &dynamicWorkflowNoInputModule{}, nil
	})
}

func TestDynamicWorkflow_RegisterNoInputWorkflow(t *testing.T) {
	t.Parallel()

	var calls atomic.Int32
	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithAdditionalDynamicModuleSpec(dynamicWorkflowNoInputSpec(&calls)),
	)
	env.UpdateDynamicConfig(`
[modules.root]
`)

	workflowRun := env.RunDefaultTenantNativeWorkflow("root/no_input")

	if err := workflowRun.Get(env.Context(), nil); err != nil {
		t.Fatalf("no-input workflow run failed: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("no-input workflow calls = %d, want 1", calls.Load())
	}
}

func TestDynamicWorkflow_RegisterNoInputWorkflowWithResult(t *testing.T) {
	t.Parallel()

	var calls atomic.Int32
	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithAdditionalDynamicModuleSpec(dynamicWorkflowNoInputSpec(&calls)),
	)
	env.UpdateDynamicConfig(`
[modules.root]
`)

	workflowRun := env.RunDefaultTenantNativeWorkflow("root/no_input_result")

	var result dynamicWorkflowNoInputOutput
	if err := workflowRun.Get(env.Context(), &result); err != nil {
		t.Fatalf("no-input result workflow run failed: %v", err)
	}
	if result.Message != "root/no_input_result" {
		t.Fatalf("result message = %q, want root/no_input_result", result.Message)
	}
	if calls.Load() != 1 {
		t.Fatalf("no-input result workflow calls = %d, want 1", calls.Load())
	}
}

func TestDynamicWorkflow_RegisterWorkflowsDependencyAndContext(t *testing.T) {
	t.Parallel()

	config1 := `
[modules.root]
suffix = "!"

[modules.dep]
prefix = "tenant-a"
`
	config2 := `
[modules.root]
suffix = "!"

[modules.dep]
prefix = "tenant-b"
`

	env := NewTestEnvironment(t,
		WithDynamicModuleLoading(),
		WithAdditionalDynamicModuleSpec(dynamicWorkflowRootSpec()),
		WithAdditionalDynamicModuleSpec(dynamicWorkflowDepSpec()),
	)

	env.UpdateDynamicConfig(config1)

	run1 := env.RunDefaultTenantNativeWorkflow("root/run", dynamicWorkflowInput{Name: "alice"})
	var out1 dynamicWorkflowOutput
	if err := run1.Get(t.Context(), &out1); err != nil {
		t.Fatalf("first workflow run failed: %v", err)
	}

	if out1.Message != "tenant-a:alice!" {
		t.Fatalf("unexpected first output message: got %q, want %q", out1.Message, "tenant-a:alice!")
	}
	if out1.RegisterWorkflowType != "root/run" {
		t.Fatalf("unexpected register workflow context type: got %q, want %q", out1.RegisterWorkflowType, "root/run")
	}
	if out1.RuntimeWorkflowType != "root/run" {
		t.Fatalf("unexpected runtime workflow context type: got %q, want %q", out1.RuntimeWorkflowType, "root/run")
	}

	env.UpdateDynamicConfig(config2)

	run2 := env.RunDefaultTenantNativeWorkflow("root/run", dynamicWorkflowInput{Name: "alice"})
	var out2 dynamicWorkflowOutput
	if err := run2.Get(t.Context(), &out2); err != nil {
		t.Fatalf("second workflow run failed: %v", err)
	}
	if out2.Message != "tenant-b:alice!" {
		t.Fatalf("unexpected second output message: got %q, want %q", out2.Message, "tenant-b:alice!")
	}
}

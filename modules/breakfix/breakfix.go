// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package breakfix

import (
	"context"
	"fmt"
	"maps"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/orchestration"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// ModuleName is the namespace for repair admission bindings and workflows.
const ModuleName = "breakfix"

const repairArgumentType = "dict[string:any]"

// ModuleConfig sets the polling and admission time limits. Zero uses the shared
// controller defaults; enabling the module requires an explicit configuration table.
type ModuleConfig struct {
	orchestration.ControllerConfig
}

// Module owns physical-asset admission. The shared controller owns registration,
// polling and Temporal launch; admission updates the shared orchestration run.
type Module struct {
	*orchestration.Controller
}

var (
	_ orchestration.Module          = (*Module)(nil)
	_ orchestration.LaunchLifecycle = (*Module)(nil)
)

// NewModule builds execution bindings, or metadata-only bindings when runtime is
// nil. Metadata workers capture handlers without executing database operations.
func NewModule(config *ModuleConfig, w worker.Worker, runtime *orchestration.ControllerRuntime) (*Module, error) {
	if config == nil {
		return nil, fmt.Errorf("breakfix config is required")
	}
	if err := config.Validate(); err != nil {
		return nil, err
	}
	m := &Module{}
	controller, err := orchestration.NewController(ModuleName, m, w, config.ControllerConfig, runtime)
	if err != nil {
		return nil, err
	}
	m.Controller = controller
	return m, nil
}

func (m *Module) Doc() string { return "Admit physical-asset facts to repair workflows." }

func (m *Module) StarTypes() []scriptrt.StarType {
	return nil
}

func (m *Module) Bindings() scriptrt.StarDict {
	bindings := maps.Clone(m.Controller.Bindings())
	bindings["accept"] = scriptrt.MakeStarFn(
		"Accept this repair admission.",
		[]scriptrt.Param{{Name: "repair", Doc: "Provider observation dictionary supplied to this workflow."}, {Name: "reason", Doc: "Why this asset is eligible for repair.", Optional: true, Default: "accepted by workflow"}},
		[]scriptrt.Return{{Name: "repair", Doc: "Original repair dictionary after acceptance commits."}},
		func(ctx workflow.Context, repair map[string]any, reason string) (map[string]any, error) {
			return m.decide(ctx, repair, orchestration.Accepted, reason)
		},
	)
	bindings["skip"] = scriptrt.MakeStarFn(
		"Skip this repair admission.",
		[]scriptrt.Param{{Name: "repair", Doc: "Provider observation dictionary supplied to this workflow."}, {Name: "reason", Doc: "Why this asset will not enter repair."}},
		[]scriptrt.Return{{Name: "repair", Doc: "Original repair dictionary after skipping commits."}},
		func(ctx workflow.Context, repair map[string]any, reason string) (map[string]any, error) {
			return m.decide(ctx, repair, orchestration.Skipped, reason)
		},
	)
	return bindings
}

// ValidateRegistration catches incompatible inputs before a fact can claim a run.
// Break-Fix supplies only repair, as the first positional argument, so repair must
// be the first positional parameter, documented exactly once under Args as
// dict[string:any]. Additional parameters must have defaults.
func (*Module) ValidateRegistration(wf *scriptrt.Workflow) error {
	fn := wf.MainFn
	count := fn.NumParams()
	if fn.HasVarargs() {
		count--
	}
	if fn.HasKwargs() {
		count--
	}
	// The executor skips omitted optional positional arguments, so any parameter
	// before repair would receive the repair dictionary instead.
	first := ""
	if count-fn.NumKwonlyParams() > 0 {
		first, _ = fn.Param(0)
	}
	if first != "repair" {
		return fmt.Errorf("workflow %q must declare %q as its first positional parameter", fn.Name(), "repair")
	}
	for i := 1; i < count; i++ {
		if name, _ := fn.Param(i); fn.ParamDefault(i) == nil {
			return fmt.Errorf("workflow %q requires parameter %q, but Break-Fix supplies only repair", fn.Name(), name)
		}
	}
	argTypes, err := wf.ArgTypes()
	if err != nil {
		return fmt.Errorf("workflow %q cannot accept the repair dictionary: %w", fn.Name(), err)
	}
	repairType := argTypes.Args["repair"]
	if len(argTypes.PositionalArgsOrder) != 1 || argTypes.PositionalArgsOrder[0] != "repair" || !repairType.Positional || repairType.Type != repairArgumentType {
		return fmt.Errorf("workflow %q cannot accept the repair dictionary: document repair exactly once under Args as %s", fn.Name(), repairArgumentType)
	}
	return nil
}

func (m *Module) decide(ctx workflow.Context, repair map[string]any, state orchestration.IngestionState, reason string) (map[string]any, error) {
	if len(repair) == 0 {
		return nil, fmt.Errorf("repair dictionary must contain a provider observation")
	}
	if _, err := m.SetIngestionDecision(ctx, state, reason); err != nil {
		return nil, err
	}
	return repair, nil
}

// PrepareFactLaunch snapshots provider data so workflow input needs no run metadata
// or database lookup. Ingestion decisions use the current Temporal execution.
func (*Module) PrepareFactLaunch(_ context.Context, _ *scriptrt.Entrypoint, _ orchestration.Trigger, fact *knowledge.Fact, _ string) (*orchestration.PreparedLaunch, error) {
	properties := make(map[string][]string)
	for _, property := range fact.Properties {
		properties[property.Type] = append(properties[property.Type], property.Value)
	}
	repair := map[string]any{
		"source":      fact.System,
		"system_key":  fact.SystemKey,
		"observed_at": fact.ValidFrom.UTC().Format(time.RFC3339Nano),
		"properties":  properties,
	}
	return &orchestration.PreparedLaunch{Args: map[string]any{"repair": repair}}, nil
}

// FactLaunchSucceeded needs no module bookkeeping: the controller records the
// Temporal execution and the workflow records admission on the shared run.
func (*Module) FactLaunchSucceeded(context.Context, *orchestration.PreparedLaunch, client.WorkflowRun) error {
	return nil
}

// FactLaunchFailed needs no module cleanup because preparation only builds workflow arguments.
func (*Module) FactLaunchFailed(context.Context, *orchestration.PreparedLaunch, error) error {
	return nil
}

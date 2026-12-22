// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nebius

import (
	"context"
	"testing"

	common "github.com/nebius/gosdk/proto/nebius/common/v1"
	compute "github.com/nebius/gosdk/proto/nebius/compute/v1"
	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

func TestMaintenanceFiltersUseRegisteredFunctions(t *testing.T) {
	m := &module{listInstancesFn: temporalutil.NewExecuteActivityFunc[listInstancesArgs, listInstancesResult]("test", "list", nil, temporalutil.DefaultFastTimeout)}
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule("nebius", m),
	))
	session, err := rt.LoadScript(&scriptrt.Script{Name: "repair.star", Contents: `
def repair(instance):
    pass

def include(instance):
    """Select a maintenance candidate.

    Args:
        instance: nebius.MnInstance, A compute instance.
    """
    return instance.name != "ignored"

def exclude(instance):
    """Exclude a protected instance.

    Args:
        instance: nebius.MnInstance, A compute instance.
    """
    return instance.name == "protected"

wf = register_workflow(repair)
nebius.on_maintenance_event("all", wf, instance_filter_fn=None)
nebius.on_maintenance_event("selected", wf, instance_filter_fn=include, exclude_instance_fn=exclude)
`})
	if err != nil {
		t.Fatal(err)
	}
	all, err := session.GetEntrypoint(EntrypointTypeOnMaintenanceEvent, "all")
	if err != nil {
		t.Fatal(err)
	}
	selected, err := session.GetEntrypoint(EntrypointTypeOnMaintenanceEvent, "selected")
	if err != nil {
		t.Fatal(err)
	}

	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(func(context.Context, listInstancesArgs) (*listInstancesResult, error) {
		var instances []*compute.Instance
		for _, name := range []string{"ignored", "protected", "target"} {
			instances = append(instances, &compute.Instance{
				Metadata: &common.ResourceMetadata{Id: name, Name: name},
				Status:   &compute.InstanceStatus{MaintenanceEventId: "event"},
			})
		}
		return &listInstancesResult{Instances: WrapInstances(instances)}, nil
	}, activity.RegisterOptions{Name: "test/list"})
	var result *core.EntrypointFilterResult
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		var filterErr error
		result, filterErr = m.onMaintenanceEventEntrypointFilter(ctx, core.EntrypointFilterArgs{
			Entrypoints: []*scriptrt.Entrypoint{all, selected},
		})
		return filterErr
	})
	if err = env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if len(result.Filtered) != 4 || result.Filtered[3].Entrypoint != selected || result.Filtered[3].Hostname != "target" {
		t.Fatalf("expected all three instances and one selected target, got %+v", result.Filtered)
	}
}

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"testing"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

func TestTriggerFromHelperBelongsToCallingScript(t *testing.T) {
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule("slurm", &Module{}),
	))
	helper := &scriptrt.Script{Name: "shared.star", Contents: `
def watch(wf):
    slurm.on_drain_node("drained", wf, "0s")
    slurm.on_reserve_node("reserved", wf, "repair")
`}
	s, err := rt.LoadScript(&scriptrt.Script{Name: "repair.star", Contents: `
load("shared.star", "watch")

def repair():
    """Repair a node."""

watch(register_workflow(repair))
`}, scriptrt.WithDependencyScripts(map[string]*scriptrt.Script{helper.Name: helper}))
	if err != nil {
		t.Fatal(err)
	}
	entrypoints, err := s.GetEntrypoints()
	if err != nil {
		t.Fatal(err)
	}
	owners := map[scriptrt.EntrypointType]string{}
	for _, e := range entrypoints {
		owners[e.Type()] = e.ScriptName()
	}
	for _, trigger := range []scriptrt.EntrypointType{scriptrt.EntrypointTypeOnDrainNode, scriptrt.EntrypointTypeOnReserveNode} {
		if got := owners[trigger]; got != "repair.star" {
			t.Errorf("trigger %s belongs to %q, want repair.star", trigger, got)
		}
	}
}

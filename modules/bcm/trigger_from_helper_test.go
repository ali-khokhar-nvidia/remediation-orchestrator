// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package bcm

import (
	"testing"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

func TestTriggerFromHelperBelongsToCallingScript(t *testing.T) {
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule("bcm", &Module{}),
	))
	helper := &scriptrt.Script{Name: "shared.star", Contents: `
def watch(wf):
    bcm.on_available_oci_node("available", wf)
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
	if got := owners[OnAvailableOciNode]; got != "repair.star" {
		t.Errorf("the trigger belongs to %q, want repair.star", got)
	}
}

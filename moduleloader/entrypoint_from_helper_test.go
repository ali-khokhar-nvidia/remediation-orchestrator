// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package moduleloader

import (
	"testing"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/bcm"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/gcp"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/oci/ocicompute"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

func TestEntrypointFromHelperBelongsToCallingScript(t *testing.T) {
	for _, test := range []struct {
		module     scriptrt.Module
		call       string
		entrypoint scriptrt.EntrypointType
	}{
		{&slurm.Module{}, `on_drain_node("node", wf, "0s")`, scriptrt.EntrypointTypeOnDrainNode},
		{&slurm.Module{}, `on_reserve_node("node", wf, "repair")`, scriptrt.EntrypointTypeOnReserveNode},
		{&gcp.Module{}, `on_maintenance_event("node", wf, "")`, scriptrt.EntrypointTypeOnGCPMaintenance},
		{&gcp.Module{}, `on_domain_maintenance_event("node", wf)`, scriptrt.EntrypointTypeOnGCPDomainMaintenance},
		{&bcm.Module{}, `on_available_oci_node("node", wf)`, bcm.OnAvailableOciNode},
		{&ocicompute.Module{}, `on_maintenance("node", wf)`, scriptrt.EntrypointTypeOnOCIMaintenance},
	} {
		t.Run(string(test.entrypoint), func(t *testing.T) {
			rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
				scriptrt.WithBuiltin(workflows.NewModule(nil)), scriptrt.WithModule("module", test.module)))
			helper := &scriptrt.Script{Name: "shared.star", Contents: "def watch(wf):\n    module." + test.call + "\n"}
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
			for _, e := range entrypoints {
				if e.Type() == test.entrypoint && e.ScriptName() == "repair.star" {
					return
				}
			}
			t.Error("repair.star does not have the entrypoint")
		})
	}
}

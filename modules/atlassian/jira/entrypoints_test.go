// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"context"
	"testing"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/messaging"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// Two scripts share connections opened in a helper file. Each entrypoint
// belongs to the script that declares it.
func TestEntrypointsBelongToTheScriptThatDeclaresThem(t *testing.T) {
	files := map[string]string{
		"helper.star": "conn = jira.open('test')\nold = jira.sm.legacy.open('test', 1, 2)\n",
	}
	for _, name := range []string{"one", "two"} {
		files[name+".star"] = "load('helper.star', 'conn', 'old')\ndef fix(item):\n    \"\"\"Fix it.\n\n    Args:\n        item: any, The work item.\n    \"\"\"\n    pass\nwf = register_workflow(fix)\n" +
			"conn.start_workflow_when('" + name + "-new', wf, 'a = b')\nold.start_workflow_when('" + name + "-old', wf, 'a = b')\n"
	}
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)), scriptrt.WithModule("jira", &Module{}), scriptrt.WithModule("messaging", &messaging.Module{})))
	src := func(_ context.Context, n string) (*scriptrt.Script, error) {
		return &scriptrt.Script{Name: n, Contents: files[n]}, nil
	}
	for _, name := range []string{"one", "two"} {
		s, err := rt.LoadScript(&scriptrt.Script{Name: name + ".star", Contents: files[name+".star"]}, scriptrt.WithScriptSource(src))
		if err != nil {
			t.Fatal(err)
		}
		for _, entrypoint := range []string{name + "-new", name + "-old"} {
			if _, err := s.GetEntrypoint(scriptrt.EntrypointTypeOnJiraRequestQuery, entrypoint); err != nil {
				t.Errorf("%s: %v", entrypoint, err)
			}
		}
	}
}
